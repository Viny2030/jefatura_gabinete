"""
api_server.py
=============
API REST para el portal anticorrupción JGM.
Sirve los datos generados por pipeline.py como endpoints JSON.
También sirve las páginas HTML del portal.

Endpoints:
  GET /                     → index.html (portal principal)
  GET /jgm.html             → ficha JGM
  GET /sgp.html             → ficha SGP
  GET /presidencia.html     → ficha Presidencia
  GET /dashboard.html       → redirige a / (página retirada)
  GET /alertas.html         → alertas
  GET /grafos_nodos.html    → grafo de nodos
  GET /manual_usuario.html  → manual
  GET /documentacion.html   → documentación técnica
  GET /api/health           → health check JSON
  GET /api/inteligencia     → datos completos (alertas + grafo)
  GET /api/alertas          → solo alertas (filtros: nivel, tipo)
  GET /api/grafo            → solo grafo de nodos
  GET /api/contratos        → contratos/licitaciones JGM
  GET /api/bora             → publicaciones BORA relevantes
  GET /api/resumen          → KPIs ejecutivos
  GET /api/db-status        → estado de conexión PostgreSQL
  POST /api/refresh         → dispara pipeline (requiere X-Refresh-Token)
  POST /api/v1/chat/{area}  → agente IA de solo lectura (area: jgm|sgp|presidencia)

Variables de entorno:
  DATABASE_URL          → URL de PostgreSQL (Railway la inyecta automáticamente)
  REFRESH_TOKEN         → token secreto. Si no está definido, /api/refresh y /api/init-db
                          rechazan todo pedido (antes el default era "dev", adivinable).
  PORT                  → puerto (default: 8000)
  ANTHROPIC_API_KEY     → clave de la API de Claude (si falta, /api/v1/chat/* devuelve 503)
  ANTHROPIC_MODEL       → modelo a usar (default: "claude-sonnet-5")
  CHAT_RATE_LIMIT_DIARIO → mensajes por IP por día en el chat (default: 30)
"""

import json
import os
import subprocess
import sys
import time
from collections import defaultdict
from datetime import datetime
from pathlib import Path

import httpx
from fastapi import FastAPI, HTTPException, Header, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

DATA_DIR = Path(__file__).parent.parent / "data"
FRONTEND_DIR = Path(__file__).parent.parent / "frontend"
# Los JSON que publica el portal (contratos_*, personal_*, cruces, meta) viven en
# src/frontend/data. DATA_DIR (src/data) queda como primera opción por si el
# pipeline vuelve a escribir ahí; si el archivo no está, se busca en frontend/data.
DATA_DIRS = [DATA_DIR, FRONTEND_DIR / "data"]
REFRESH_TOKEN = os.getenv("REFRESH_TOKEN", "")
PORT = int(os.getenv("PORT", 8000))
DATABASE_URL = os.getenv("DATABASE_URL", "")

# ── Agente IA (chat) ──────────────────────────────────────────────────────────
ANTHROPIC_API_KEY   = os.getenv("ANTHROPIC_API_KEY", "")
ANTHROPIC_MODEL     = os.getenv("ANTHROPIC_MODEL", "claude-sonnet-5")
CHAT_RATE_LIMIT_DIA = int(os.getenv("CHAT_RATE_LIMIT_DIARIO", "30"))  # mensajes por IP por día

app = FastAPI(
    title="Monitor Anticorrupción JGM — API",
    description="Datos de alertas por coincidencia de CUIL, conflictos societarios y desvíos de flujo de fondos",
    version="1.0.0"
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET", "POST"],
    allow_headers=["*"]
)


@app.middleware("http")
async def _sin_cache_vieja(request: Request, call_next):
    """Los JSON de /data y las páginas cambian a diario.

    Sin Cache-Control el navegador aplica caché heurística (≈10% de la edad del
    Last-Modified) y puede mostrar datos de ayer después de un deploy (pasó con
    meta.json el 4/11/2026: el portal seguía en 0 autoridades). no-cache obliga
    a revalidar; con ETag la respuesta es un 304 sin cuerpo si no cambió.
    """
    response = await call_next(request)
    path = request.url.path
    if path.startswith("/data/") or path == "/" or path.endswith(".html"):
        response.headers["Cache-Control"] = "no-cache"
    return response

# Servir los JSON estáticos que consumen jgm.html, sgp.html y presidencia.html
# (fetch('data/contratos_jgm.json'), etc.). Sin este mount devuelven 404.
_FRONTEND_DATA = FRONTEND_DIR / "data"
if _FRONTEND_DATA.exists():
    app.mount("/data", StaticFiles(directory=str(_FRONTEND_DATA)), name="frontend-data")


# ─── helpers ───────────────────────────────────────────────────────────────────

def _load(nombre: str) -> dict:
    """Carga un JSON de src/data o src/frontend/data. Si no existe, intenta desde PostgreSQL."""
    for base in DATA_DIRS:
        path = base / nombre
        if path.exists():
            with open(path, "r", encoding="utf-8") as f:
                return json.load(f)
    # Fallback: intentar desde PostgreSQL
    if DATABASE_URL and nombre == "inteligencia.json":
        desde_db = _load_from_db()
        # Una foto vieja con coincidencias de apellido se descarta entera
        if desde_db and not any(_solo_apellido(a) for a in desde_db.get("alertas", [])):
            return desde_db
    # Los archivos del pipeline viejo ya no se generan: se arman con los datos publicados
    if nombre == "inteligencia.json":
        return _inteligencia_publicada()
    if nombre == "comprar_raw.json":
        return _contratos_publicados()
    return {}


def _inteligencia_publicada() -> dict:
    """Alertas, grafo y totales a partir de cruces.json."""
    cruces = _load("cruces.json")
    lista = _cruces_lista()
    if not cruces and not lista:
        return {}
    alertas = [{**_alerta_v1(c), "nivel": "ALTA" if str(c.get("nivel", "")).upper() == "ALTO" else
                ("MEDIA" if str(c.get("nivel", "")).upper() == "MEDIO" else "BAJA"),
                "tipo_alerta": c.get("tipo") or "Cruce", "funcionario": c.get("funcionario"),
                "empresa": c.get("empresa"), "cuit": c.get("cuit"), "area": c.get("area")}
               for c in lista]
    v1 = get_grafo_v1()
    return {
        "meta": {"ultima_actualizacion": cruces.get("generado_en"), "total_alertas": len(alertas),
                 "alertas_alta": sum(a["nivel"] == "ALTA" for a in alertas),
                 "alertas_media": sum(a["nivel"] == "MEDIA" for a in alertas)},
        "alertas": alertas,
        "grafo": {"nodos": v1["nodes"], "aristas": v1["edges"]},
    }


def _contratos_publicados() -> dict:
    """Contratos de JGM, SGP y Presidencia tal como los muestra el portal."""
    contratos = []
    for area in ("jgm", "sgp", "presidencia"):
        datos = _load(f"contratos_{area}.json")
        contratos += [{**c, "area": area} for c in (datos if isinstance(datos, list) else [])]
    if not contratos:
        return {}
    meta = _load("meta.json")
    return {"contratos": contratos, "meta": {"generado": meta.get("generado")}}


def _monto_pesos(c: dict) -> float:
    """Monto en ARS de un contrato; 0 si está en otra moneda o no se conoce."""
    if c.get("moneda") not in (None, "", "ARS"):
        return 0
    return c.get("monto_estimado") or c.get("monto_adjudicado") or 0


def _load_from_db() -> dict | None:
    """Carga el último snapshot de inteligencia.json desde PostgreSQL."""
    try:
        import psycopg2
        conn = psycopg2.connect(DATABASE_URL)
        cur = conn.cursor()
        cur.execute(
            "SELECT payload FROM pipeline_snapshots ORDER BY created_at DESC LIMIT 1"
        )
        row = cur.fetchone()
        cur.close()
        conn.close()
        if row:
            return json.loads(row[0])
    except Exception as e:
        print(f"[DB] Error leyendo desde PostgreSQL: {e}")
    return None


def _serve_html(filename: str) -> HTMLResponse:
    """Sirve un archivo HTML del directorio frontend."""
    path = FRONTEND_DIR / filename
    if not path.exists():
        raise HTTPException(status_code=404, detail=f"{filename} no encontrado")
    return HTMLResponse(content=path.read_text(encoding="utf-8"))


def _token_ok(token: str | None) -> bool:
    """Sin REFRESH_TOKEN configurado no se acepta ningún token."""
    return bool(REFRESH_TOKEN) and token == REFRESH_TOKEN


# ─── rutas frontend ────────────────────────────────────────────────────────────

@app.get("/", response_class=HTMLResponse, include_in_schema=False)
def root():
    """Página principal — sirve index.html."""
    return _serve_html("index.html")


@app.get("/index.html", response_class=HTMLResponse, include_in_schema=False)
def index_html():
    return _serve_html("index.html")


@app.get("/jgm.html", response_class=HTMLResponse, include_in_schema=False)
def jgm_html():
    return _serve_html("jgm.html")


@app.get("/sgp.html", response_class=HTMLResponse, include_in_schema=False)
def sgp_html():
    return _serve_html("sgp.html")


@app.get("/presidencia.html", response_class=HTMLResponse, include_in_schema=False)
def presidencia_html():
    return _serve_html("presidencia.html")


@app.get("/alertas.html", response_class=HTMLResponse, include_in_schema=False)
def alertas_html():
    return _serve_html("alertas.html")


@app.get("/grafos_nodos.html", response_class=HTMLResponse, include_in_schema=False)
def grafos_nodos_html():
    return _serve_html("grafos_nodos.html")


@app.get("/manual_usuario.html", response_class=HTMLResponse, include_in_schema=False)
def manual_usuario_html():
    return _serve_html("manual_usuario.html")


@app.get("/documentacion.html", response_class=HTMLResponse, include_in_schema=False)
def documentacion_html():
    return _serve_html("documentacion.html")


@app.get("/dashboard.html", include_in_schema=False)
def dashboard_html():
    """El prototipo con datos de demostración se retiró del repositorio. La ruta
    queda para que los enlaces viejos lleven a la portada en lugar de dar 404."""
    return RedirectResponse(url="/", status_code=307)


# ─── API endpoints ─────────────────────────────────────────────────────────────

@app.get("/api/health")
def health():
    """Health check — estado del servicio y último pipeline."""
    intel = _load("inteligencia.json")
    meta = intel.get("meta", {})
    meta_portal = _load("meta.json")
    cruces = _load("cruces.json")
    db_ok = False
    if DATABASE_URL:
        try:
            import psycopg2
            conn = psycopg2.connect(DATABASE_URL)
            conn.close()
            db_ok = True
        except Exception:
            db_ok = False
    return {
        "status": "ok",
        "servicio": "Monitor Anticorrupción JGM",
        "ultima_actualizacion": meta.get("ultima_actualizacion") or meta_portal.get("generado"),
        "total_alertas": meta.get("total_alertas", cruces.get("total", 0) if isinstance(cruces, dict) else 0),
        "alertas_alta": meta.get("alertas_alta", cruces.get("altos", 0) if isinstance(cruces, dict) else 0),
        "db_conectada": db_ok,
        "timestamp": datetime.now().isoformat()
    }


@app.get("/api/frescura")
def frescura():
    """Ficha de frescura (formato común del ecosistema, ver frescura.py): de
    dónde sale cada dato, qué período cubre, cuándo se cargó y si está atrasado."""
    from frescura import evaluar, fecha_es

    meta = _load("meta.json") or {}
    datos_al = meta.get("datos_al") or {}
    nomina = _load("nomina_estado.json") or {}
    cruces = _load("cruces.json") or {}
    presu = _load("presupuesto_jgm.json") or {}
    sigen = _load("sigen_auditorias.json") or {}
    corte_presu = fecha_es((presu.get("fecha_actualizacion_fuente") or "").split(":")[-1])  # "...ejercicio 2026: 30 Octubre 2026."
    return evaluar("jefatura", [
        {"id": "contratos", "dato": "Contratos de JGM, SGP y Presidencia", "fuente": "COMPR.AR",
         "periodo": f"hasta {datos_al['contratos']}" if datos_al.get("contratos") else "sin dato",
         "periodo_fin": datos_al.get("contratos"), "ultima_carga": meta.get("generado"),
         "frecuencia": "días hábiles", "max_dias_carga": 5, "max_dias_periodo": 10},
        {"id": "nomina", "dato": "Nómina de autoridades", "fuente": "Mapa del Estado (carga manual)",
         "periodo": f"descargada el {nomina['descargada']}" if nomina.get("descargada") else "sin dato",
         "periodo_fin": nomina.get("descargada"), "ultima_carga": None,
         "frecuencia": "manual, mensual", "max_dias_periodo": 45, "nota": nomina.get("fuente")},
        {"id": "cruces", "dato": "Coincidencias entre nómina y proveedores", "fuente": "Cálculo propio (contratos y nómina)",
         "periodo": f"{cruces.get('total', 0)} coincidencias", "ultima_carga": cruces.get("generado_en"),
         "frecuencia": "diaria", "max_dias_carga": 3},
        {"id": "presupuesto", "dato": f"Presupuesto de la JGM {presu.get('ejercicio') or ''}".strip(),
         "fuente": "Presupuesto Abierto", "fuente_url": presu.get("fuente_url"),
         "periodo": f"al {corte_presu.isoformat()}" if corte_presu else "sin dato", "periodo_fin": corte_presu,
         "ultima_carga": presu.get("generado"), "frecuencia": "semanal", "max_dias_carga": 10, "max_dias_periodo": 45},
        {"id": "sigen", "dato": "Informes de auditoría interna de la SIGEN", "fuente": "SIGEN (Archivo Web)",
         "fuente_url": sigen.get("fuente_url"),
         "periodo": f"{sigen.get('anio_desde')}-{sigen.get('anio_hasta')}" if sigen.get("anio_hasta") else "sin dato",
         "ultima_carga": sigen.get("generado"), "frecuencia": "semanal (puede requerir carga manual)", "max_dias_carga": 30},
    ])


@app.get("/api/db-status")
def db_status():
    """Estado de la conexión a PostgreSQL."""
    if not DATABASE_URL:
        return {"conectada": False, "motivo": "DATABASE_URL no configurada"}
    try:
        import psycopg2
        conn = psycopg2.connect(DATABASE_URL)
        cur = conn.cursor()
        cur.execute("SELECT COUNT(*) FROM pipeline_snapshots")
        total = cur.fetchone()[0]
        cur.execute("SELECT created_at FROM pipeline_snapshots ORDER BY created_at DESC LIMIT 1")
        ultimo = cur.fetchone()
        cur.close()
        conn.close()
        return {
            "conectada": True,
            "snapshots_guardados": total,
            "ultimo_snapshot": ultimo[0].isoformat() if ultimo else None
        }
    except psycopg2.errors.UndefinedTable:
        return {"conectada": True, "motivo": "Tabla pipeline_snapshots no creada aún — correr /api/init-db"}
    except Exception as e:
        return {"conectada": False, "motivo": str(e)}


@app.post("/api/init-db")
def init_db(x_refresh_token: str = Header(None)):
    """Crea las tablas en PostgreSQL si no existen."""
    if not _token_ok(x_refresh_token):
        raise HTTPException(status_code=401, detail="Token inválido")
    if not DATABASE_URL:
        raise HTTPException(status_code=503, detail="DATABASE_URL no configurada")
    try:
        import psycopg2
        conn = psycopg2.connect(DATABASE_URL)
        cur = conn.cursor()
        cur.execute("""
            CREATE TABLE IF NOT EXISTS pipeline_snapshots (
                id SERIAL PRIMARY KEY,
                payload JSONB NOT NULL,
                total_alertas INTEGER DEFAULT 0,
                alertas_alta INTEGER DEFAULT 0,
                created_at TIMESTAMPTZ DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS idx_snapshots_created ON pipeline_snapshots (created_at DESC);
        """)
        conn.commit()
        cur.close()
        conn.close()
        return {"status": "ok", "mensaje": "Tablas creadas correctamente"}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/inteligencia")
def get_inteligencia():
    """Datos completos: alertas + grafo + meta."""
    data = _load("inteligencia.json")
    if not data:
        raise HTTPException(status_code=503, detail="Datos no disponibles. Correr pipeline.py primero.")
    return data


@app.get("/api/alertas")
def get_alertas(
    nivel: str = Query(None, description="ALTA o MEDIA"),
    tipo: str = Query(None, description="NEPOTISMO, CONFLICTO_SOCIETARIO, DESVIO_IAP_GLOBAL, etc.")
):
    """Lista de alertas con filtros opcionales."""
    data = _load("inteligencia.json")
    alertas = data.get("alertas", [])
    if nivel:
        alertas = [a for a in alertas if a.get("nivel", "").upper() == nivel.upper()]
    if tipo:
        alertas = [a for a in alertas if tipo.upper() in (a.get("tipo_alerta", "")).upper()]
    return {
        "total": len(alertas),
        "alertas": alertas,
        "meta": data.get("meta", {})
    }


@app.get("/api/grafo")
def get_grafo():
    """Grafo de nodos para visualización (funcionarios, empresas, vínculos)."""
    data = _load("inteligencia.json")
    grafo = data.get("grafo", {})
    if not grafo:
        raise HTTPException(status_code=404, detail="Grafo no disponible todavía")
    return grafo


@app.get("/api/contratos")
def get_contratos(
    tipo: str = Query(None, description="adjudicacion o convocatoria"),
    monto_min: float = Query(None, description="Monto mínimo en ARS"),
    limit: int = Query(100, description="Máximo de resultados")
):
    """Contratos y licitaciones de JGM."""
    data = _load("comprar_raw.json")
    contratos = data.get("contratos", [])
    if tipo:
        contratos = [c for c in contratos if c.get("tipo") == tipo]
    if monto_min:
        contratos = [c for c in contratos if _monto_pesos(c) >= monto_min]
    contratos = sorted(contratos, key=_monto_pesos, reverse=True)
    return {
        "total": len(contratos),
        "contratos": contratos[:limit],
        "meta": data.get("meta", {})
    }


@app.get("/api/bora")
def get_bora(relevante_jgm: bool = Query(True)):
    """Publicaciones del BORA relevantes para JGM."""
    data = _load("bora_raw.json")
    publicaciones = data if isinstance(data, list) else []
    if relevante_jgm:
        publicaciones = [p for p in publicaciones if p.get("relevante_jgm")]
    return {"total": len(publicaciones), "publicaciones": publicaciones[:200]}


@app.get("/api/resumen")
def get_resumen():
    """KPIs ejecutivos para el header del dashboard."""
    data = _load("resumen.json")
    if not data:
        intel = _load("inteligencia.json")
        if not intel:
            raise HTTPException(status_code=503, detail="Sin datos disponibles")
        meta = intel.get("meta", {})
        return {
            "kpis": {
                "total_alertas": meta.get("total_alertas", 0),
                "alertas_alta": meta.get("alertas_alta", 0),
                "alertas_media": meta.get("alertas_media", 0),
            },
            "ultima_actualizacion": meta.get("ultima_actualizacion")
        }
    return data



# ─── /api/v1 — alertas y grafo a partir de cruces.json ─────────────────────────
# alertas.html y grafos_nodos.html consumen estas rutas. Se arman con el cruce
# real que genera scripts/generar_cruces_pen.py (src/frontend/data/cruces.json).

_NIVEL_V1 = {"ALTO": "alta", "MEDIO": "media", "BAJO": "baja"}


def _solo_apellido(c: dict) -> bool:
    """Coincidencia solo de apellido: no se muestra (ver armar_resultado)."""
    return "APELLIDO" in str(c.get("tipo") or c.get("tipo_alerta") or "").upper()


def _cruces_lista() -> list[dict]:
    data = _load("cruces.json")
    if isinstance(data, dict):
        data = data.get("cruces")
    return [c for c in data if not _solo_apellido(c)] if isinstance(data, list) else []


def _tipo_v1(tipo: str) -> str:
    t = (tipo or "").upper()
    if "APELLIDO" in t:
        return "apellido"
    if "MULTI-ORGANISMO" in t:
        return "concentracion"
    return "societario"


def _alerta_v1(c: dict) -> dict:
    func = c.get("funcionario") or "—"
    emp = c.get("empresa") or "—"
    desc = (
        f"{func} ({c.get('cargo') or '—'}) · Proveedor: {emp} (CUIT {c.get('cuit') or '—'}) · "
        f"Organismo: {c.get('organismo') or '—'} · Contratos: {c.get('contratos', 0)}. "
        "Indicador algorítmico de riesgo, no una acusación."
    )
    return {
        "nivel": _NIVEL_V1.get(str(c.get("nivel", "")).upper(), "baja"),
        "tipo": _tipo_v1(c.get("tipo")),
        "titulo": c.get("tipo") or "Cruce",
        "descripcion": desc,
        "fecha_creacion": c.get("fecha"),
        "monto_involucrado": c.get("monto") or None,
        "link": c.get("link"),
    }


@app.get("/api/v1/alertas")
def get_alertas_v1(
    nivel: str = Query(None, description="alta | media | baja"),
    tipo: str = Query(None, description="apellido | societario | concentracion"),
    limit: int = Query(200, ge=1, le=1000),
):
    """Alertas de cruce para alertas.html (lista plana)."""
    alertas = [_alerta_v1(c) for c in _cruces_lista()]
    if nivel:
        alertas = [a for a in alertas if a["nivel"] == nivel.lower()]
    if tipo:
        alertas = [a for a in alertas if a["tipo"] == tipo.lower()]
    return alertas[:limit]


@app.get("/api/v1/grafo/nodos")
def get_grafo_v1():
    """Nodos (funcionarios / proveedores) y aristas para grafos_nodos.html."""
    nodes, edges, vistos = [], [], set()
    for c in _cruces_lista():
        prov_id = c.get("cuit") or c.get("empresa")
        if not prov_id:
            continue
        if prov_id not in vistos:
            vistos.add(prov_id)
            nodes.append({"id": prov_id, "label": c.get("empresa") or prov_id, "grupo": "proveedor",
                          "title": c.get("organismo") or ""})
        func = c.get("funcionario")
        if not func or func == "—":
            continue
        func_id = "F:" + func
        if func_id not in vistos:
            vistos.add(func_id)
            nodes.append({"id": func_id, "label": func, "grupo": "funcionario",
                          "title": c.get("cargo") or ""})
        tipo = _tipo_v1(c.get("tipo"))
        edges.append({
            "from": func_id, "to": prov_id,
            "type": {"apellido": "apellido", "concentracion": "fondos"}.get(tipo, "societario"),
            "nivel": _NIVEL_V1.get(str(c.get("nivel", "")).upper(), "baja"),
        })
    return {"nodes": nodes, "edges": edges}


# ─── Agente IA — chat de solo lectura por área ────────────────────────────────
#
# Endpoint público POST /api/v1/chat/{area} (area = jgm | sgp | presidencia).
# El agente SOLO puede leer datos ya publicados en el portal (contratos,
# personal, cruces) a través de "tools" — nunca escribe en la base ni ejecuta
# código arbitrario. Cada respuesta debe basarse en los datos que devuelven
# las tools; si no encuentra nada, tiene que decirlo en vez de inventar.
#
# Requiere la variable de entorno ANTHROPIC_API_KEY. Si no está configurada,
# el endpoint devuelve 503 en vez de romper el resto de la API.

AREAS_VALIDAS = {"jgm", "sgp", "presidencia"}
_rate_limit_chat: dict[str, tuple[str, int]] = defaultdict(lambda: ("", 0))


def _chat_rate_limit_ok(ip: str) -> bool:
    """Límite simple por IP/día en memoria. No sobrevive a un restart ni se
    comparte entre instancias — suficiente para desalentar abuso en un único
    servicio de Railway; si se escala a más de una instancia, mover a Redis."""
    hoy = datetime.now().strftime("%Y-%m-%d")
    dia, cnt = _rate_limit_chat[ip]
    if dia != hoy:
        _rate_limit_chat[ip] = (hoy, 1)
        return True
    if cnt >= CHAT_RATE_LIMIT_DIA:
        return False
    _rate_limit_chat[ip] = (hoy, cnt + 1)
    return True


def _tool_buscar_contratos(area: str, proveedor: str = None, organismo: str = None,
                            monto_min: float = None, limit: int = 15) -> list[dict]:
    data = _load(f"contratos_{area}.json")
    if not isinstance(data, list):
        return []
    out = data
    if proveedor:
        p = proveedor.lower()
        out = [c for c in out if p in str(c.get("proveedor", "")).lower()]
    if organismo:
        o = organismo.lower()
        out = [c for c in out if o in str(c.get("organismo", "")).lower()]
    if monto_min:
        out = [c for c in out if (c.get("monto_adjudicado") or 0) >= monto_min]
    out = sorted(out, key=lambda c: c.get("monto_adjudicado") or 0, reverse=True)
    return out[:limit]


def _tool_buscar_personal(area: str, apellido: str = None, cargo: str = None,
                           limit: int = 15) -> list[dict]:
    data = _load(f"personal_{area}.json")
    if not isinstance(data, list):
        return []
    out = data
    if apellido:
        a = apellido.lower()
        out = [p for p in out if a in str(p.get("apellido", "")).lower()]
    if cargo:
        c = cargo.lower()
        out = [p for p in out if c in str(p.get("cargo", "")).lower()]
    return out[:limit]


def _tool_buscar_cruces(apellido: str = None, limit: int = 10) -> list[dict]:
    """Busca en cruces.json (generado por scripts/generar_cruces_pen.py).
    Es un cruce a nivel de todo el monitor, no solo del área actual —
    el agente debe aclararlo si el organismo del resultado no coincide."""
    out = _cruces_lista()
    if apellido:
        a = apellido.lower()
        out = [c for c in out if a in str(c.get("funcionario", c.get("apellido", ""))).lower()]
    return out[:limit]


TOOLS_SCHEMA = [
    {
        "name": "buscar_contratos",
        "description": "Busca contratos/adjudicaciones del área actual por proveedor, organismo o monto mínimo.",
        "input_schema": {
            "type": "object",
            "properties": {
                "proveedor": {"type": "string", "description": "Nombre o parte del nombre del proveedor"},
                "organismo": {"type": "string", "description": "Nombre o parte del nombre del organismo"},
                "monto_min": {"type": "number", "description": "Monto adjudicado mínimo en ARS"},
            },
        },
    },
    {
        "name": "buscar_personal",
        "description": "Busca funcionarios/autoridades del área actual por apellido o cargo.",
        "input_schema": {
            "type": "object",
            "properties": {
                "apellido": {"type": "string"},
                "cargo": {"type": "string"},
            },
        },
    },
    {
        "name": "buscar_cruces",
        "description": "Busca alertas de cruce (funcionario que también es proveedor, o proveedor multi-organismo) en todo el monitor, filtrando opcionalmente por apellido.",
        "input_schema": {
            "type": "object",
            "properties": {
                "apellido": {"type": "string"},
            },
        },
    },
]

SYSTEM_PROMPT_TMPL = """Sos el asistente del Monitor de Transparencia del Poder Ejecutivo Nacional argentino, sección {area_label}.

Reglas estrictas:
- Respondé siempre en español, de forma breve y concreta.
- SOLO podés afirmar datos que hayan sido devueltos por las tools (buscar_contratos, buscar_personal, buscar_cruces). Nunca inventes montos, nombres, CUITs ni fechas.
- Si una búsqueda no devuelve resultados, decilo explícitamente ("no encontré coincidencias") en vez de sugerir que sí hay algo.
- Cuando menciones una alerta de cruce, aclará que es un indicador algorítmico de riesgo (coincidencia de CUIL o proveedor multi-organismo), no una acusación ni una determinación de responsabilidad.
- Si te preguntan algo fuera de contratos/personal/cruces de este portal, decí que no es tu función y sugerí de qué se puede hablar.
- No des consejos legales ni políticos; ceñite a describir los datos públicos."""

AREA_LABELS = {
    "jgm": "Jefatura de Gabinete de Ministros",
    "sgp": "Secretaría General de la Presidencia",
    "presidencia": "Presidencia de la Nación",
}


async def _ejecutar_tool(nombre: str, area: str, entrada: dict):
    if nombre == "buscar_contratos":
        return _tool_buscar_contratos(area, **entrada)
    if nombre == "buscar_personal":
        return _tool_buscar_personal(area, **entrada)
    if nombre == "buscar_cruces":
        return _tool_buscar_cruces(**entrada)
    return {"error": f"tool desconocida: {nombre}"}


async def _llamar_claude(client: httpx.AsyncClient, messages: list, system: str) -> dict:
    r = await client.post(
        "https://api.anthropic.com/v1/messages",
        headers={
            "x-api-key": ANTHROPIC_API_KEY,
            "anthropic-version": "2023-06-01",
            "content-type": "application/json",
        },
        json={
            "model": ANTHROPIC_MODEL,
            "max_tokens": 700,
            "system": system,
            "tools": TOOLS_SCHEMA,
            "messages": messages,
        },
        timeout=30,
    )
    r.raise_for_status()
    return r.json()


class ChatIn(BaseModel):
    mensaje: str
    historial: list[dict] = []  # [{"role": "user"|"assistant", "texto": "..."}]


@app.post("/api/v1/chat/{area}", tags=["Agente IA"])
async def chat_agente(area: str, body: ChatIn, request: Request):
    if area not in AREAS_VALIDAS:
        raise HTTPException(status_code=404, detail=f"Área inválida: {area}")
    if not ANTHROPIC_API_KEY:
        raise HTTPException(status_code=503, detail="Agente no configurado (falta ANTHROPIC_API_KEY)")
    if not body.mensaje or not body.mensaje.strip():
        raise HTTPException(status_code=400, detail="Mensaje vacío")
    if len(body.mensaje) > 800:
        raise HTTPException(status_code=400, detail="Mensaje demasiado largo (máx. 800 caracteres)")

    ip = request.client.host if request.client else "desconocida"
    if not _chat_rate_limit_ok(ip):
        raise HTTPException(
            status_code=429,
            detail=f"Límite de {CHAT_RATE_LIMIT_DIA} mensajes por día alcanzado. Volvé a intentar mañana.",
        )

    system = SYSTEM_PROMPT_TMPL.format(area_label=AREA_LABELS[area])

    # Historial acotado: últimos 6 turnos, para no disparar el costo por request
    messages = []
    for turno in body.historial[-6:]:
        rol = "assistant" if turno.get("role") == "assistant" else "user"
        texto = str(turno.get("texto", ""))[:800]
        if texto:
            messages.append({"role": rol, "content": texto})
    messages.append({"role": "user", "content": body.mensaje.strip()})

    try:
        async with httpx.AsyncClient() as client:
            for _ in range(4):  # máximo 4 idas y vueltas de tool-use por mensaje
                resp = await _llamar_claude(client, messages, system)
                stop = resp.get("stop_reason")
                bloques = resp.get("content", [])

                if stop != "tool_use":
                    texto = "".join(b.get("text", "") for b in bloques if b.get("type") == "text")
                    return {"respuesta": texto.strip() or "No tengo una respuesta para eso.", "area": area}

                messages.append({"role": "assistant", "content": bloques})
                tool_results = []
                for b in bloques:
                    if b.get("type") != "tool_use":
                        continue
                    resultado = await _ejecutar_tool(b["name"], area, b.get("input", {}) or {})
                    tool_results.append({
                        "type": "tool_result",
                        "tool_use_id": b["id"],
                        "content": json.dumps(resultado, ensure_ascii=False, default=str)[:4000],
                    })
                messages.append({"role": "user", "content": tool_results})

            return {"respuesta": "No pude completar la búsqueda, probá con una consulta más simple.", "area": area}

    except httpx.HTTPStatusError as e:
        raise HTTPException(status_code=502, detail=f"Error del proveedor de IA: {e.response.status_code}")
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error inesperado del agente: {e}")


@app.post("/api/refresh")
def refresh(x_refresh_token: str = Header(None)):
    """Dispara el pipeline de scraping y análisis."""
    if not _token_ok(x_refresh_token):
        raise HTTPException(status_code=401, detail="Token inválido")
    try:
        pipeline_path = Path(__file__).parent.parent / "pipeline.py"  # src/pipeline.py
        result = subprocess.run(
            [sys.executable, str(pipeline_path)],
            capture_output=True, text=True, timeout=600,
            cwd=str(pipeline_path.parent)
        )
        # Si hay DATABASE_URL, guardar snapshot en PostgreSQL
        if result.returncode == 0 and DATABASE_URL:
            _save_snapshot_to_db()
        return {
            "status": "ok" if result.returncode == 0 else "error",
            "stdout": result.stdout[-3000:],
            "stderr": result.stderr[-1000:],
            "timestamp": datetime.now().isoformat()
        }
    except subprocess.TimeoutExpired:
        raise HTTPException(status_code=504, detail="Pipeline timeout (>10min)")
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


def _save_snapshot_to_db():
    """Guarda el último inteligencia.json como snapshot en PostgreSQL."""
    try:
        import psycopg2
        intel = _load("inteligencia.json")
        if not intel:
            return
        meta = intel.get("meta", {})
        conn = psycopg2.connect(DATABASE_URL)
        cur = conn.cursor()
        cur.execute(
            """
            INSERT INTO pipeline_snapshots (payload, total_alertas, alertas_alta)
            VALUES (%s, %s, %s)
            """,
            (
                json.dumps(intel, ensure_ascii=False),
                meta.get("total_alertas", 0),
                meta.get("alertas_alta", 0),
            )
        )
        conn.commit()
        cur.close()
        conn.close()
        print("[DB] Snapshot guardado en PostgreSQL")
    except Exception as e:
        print(f"[DB] Error guardando snapshot: {e}")


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("api_server:app", host="0.0.0.0", port=PORT, reload=False)


# -- MEACI: CUITs sancionados internacionalmente ------------------------------
# Antes MEACI_CUITS era un set() vacío "a poblar": el cruce nunca marcaba nada.
# Ahora se consulta en vivo la API del MEACI (empresas sancionadas en casos
# multijurisdiccionales de la OCDE con filial en Argentina), con caché de 6 h.
MEACI_API_URL = os.getenv("MEACI_API_URL", "https://meaci.ecosistematransparencia.com.ar").rstrip("/")
_MEACI_CACHE: dict[str, tuple[float, dict | None]] = {}
_MEACI_TTL = 6 * 3600


def _cuit_digitos(c: str) -> str:
    d = "".join(ch for ch in str(c) if ch.isdigit())
    return d if len(d) == 11 else ""


@app.get("/api/cruce-cuits-bulk")
def cruce_cuits_bulk(cuits: str = Query(..., description="CUITs separados por coma (máx. 200)")):
    """Verifica CUITs contra el MEACI. Devuelve {cuit_11_digitos: {empresa, pais}}."""
    lista = list(dict.fromkeys(c for c in (_cuit_digitos(x) for x in cuits.split(",")) if c))[:200]
    ahora = time.time()
    pendientes = [c for c in lista if c not in _MEACI_CACHE or ahora - _MEACI_CACHE[c][0] > _MEACI_TTL]
    error = None
    for i in range(0, len(pendientes), 50):
        lote = pendientes[i:i + 50]
        try:
            r = httpx.get(f"{MEACI_API_URL}/api/cruce-cuits-bulk", params={"cuits": ",".join(lote)}, timeout=8)
            r.raise_for_status()
            alertas = r.json().get("alertas", {}) or {}
            for c in lote:
                a = alertas.get(c)
                _MEACI_CACHE[c] = (ahora, {"empresa": a.get("empresa"), "pais": a.get("pais")} if a else None)
        except Exception as e:  # MEACI caído: no se cachea, se reintenta en la próxima consulta
            error = f"MEACI no disponible: {type(e).__name__}"
            break
    alertas = {c: _MEACI_CACHE[c][1] for c in lista if c in _MEACI_CACHE and _MEACI_CACHE[c][1]}
    return {"alertas": alertas, "total": len(alertas), "consultados": len(lista),
            "fuente": "MEACI-OCDE", "error": error}


# -- MEACI: CUITs sancionados internacionalmente ------------------------------
