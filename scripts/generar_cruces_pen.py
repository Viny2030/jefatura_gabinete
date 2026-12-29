#!/usr/bin/env python3
"""
generar_cruces_pen.py
=====================
Cruza funcionarios JGM con proveedores del PEN (monitor_contratos + gob_bo_comprar_tgn).

NIVELES:
  Nivel 1 — CUIL funcionario == CUIT proveedor              → ALTO
  Nivel 2 — Apellido funcionario en razón social proveedor  → solo se cuenta
             (un homónimo quedaría señalado: no se publican nombres)
  Nivel 3 — Proveedor cobra en JGM y en otro organismo PEN  → MEDIO

OUTPUT: src/frontend/data/cruces.json
"""

import os
import re
import json
import glob
import unicodedata
import logging
from datetime import datetime

import pandas as pd

logging.basicConfig(level=logging.INFO, format="%(asctime)s  %(message)s", datefmt="%H:%M:%S")
log = logging.getLogger(__name__)

# ── Rutas ─────────────────────────────────────────────────────────────────────
BASE_DIR     = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PERSONAL_JGM = os.path.join(BASE_DIR, "src", "frontend", "data", "personal_jgm.json")
# Nómina de las tres áreas del portal (antes sólo se cruzaba JGM)
PERSONAL_AREAS = {
    "jgm":         PERSONAL_JGM,
    "sgp":         os.path.join(BASE_DIR, "src", "frontend", "data", "personal_sgp.json"),
    "presidencia": os.path.join(BASE_DIR, "src", "frontend", "data", "personal_presidencia.json"),
}
OUTPUT_JSON  = os.path.join(BASE_DIR, "src", "frontend", "data", "cruces.json")

DATA_PATHS = [
    os.path.join(BASE_DIR, "..", "monitor", "data"),
    os.path.join(BASE_DIR, "..", "tgn", "data"),
    r"C:\Users\ASUS\PycharmProjects\monitor_contratos\data",
    r"C:\Users\ASUS\PycharmProjects\gob_bo_comprar_tgn\data",
]

JGM_SAF = "305"


# ── Helpers ───────────────────────────────────────────────────────────────────
def normalizar(texto):
    if not texto:
        return ""
    texto = str(texto).upper().strip()
    texto = unicodedata.normalize("NFD", texto)
    texto = "".join(c for c in texto if unicodedata.category(c) != "Mn")
    texto = re.sub(r"[^A-Z\s]", "", texto)
    return texto.strip()


def cuil_a_str(cuil):
    if not cuil or (isinstance(cuil, float) and pd.isna(cuil)):
        return ""
    return re.sub(r"\D", "", str(int(round(float(cuil)))))


def cuit_a_str(cuit):
    if not cuit or (isinstance(cuit, float) and pd.isna(cuit)):
        return ""
    return re.sub(r"\D", "", str(cuit))


def parse_monto(val):
    """Convierte montos en cualquier formato a float. Ej: '$1.163.068.90' -> 1163068.90"""
    if val is None:
        return 0
    if isinstance(val, (int, float)):
        if pd.isna(val):
            return 0
        return float(val)
    try:
        limpio = str(val).replace("$", "").replace(" ", "").strip()
        if "," in limpio and "." in limpio:
            limpio = limpio.replace(".", "").replace(",", ".")
        elif "," in limpio:
            limpio = limpio.replace(",", ".")
        elif limpio.count(".") > 1:
            limpio = limpio.replace(".", "")
        return float(limpio) if limpio else 0
    except Exception:
        return 0


def fmt_monto(n):
    if not n:
        return "—"
    try:
        n = float(n)
    except Exception:
        return "—"
    # "B" se lee como "billones" en español: usamos "mil M" (miles de millones)
    if n >= 1e9:
        return f"${n/1e9:.1f} mil M".replace(".", ",")
    if n >= 1e6:
        return f"${n/1e6:.1f} M".replace(".", ",")
    return f"${n:,.0f}"


# ── Carga de personal JGM ─────────────────────────────────────────────────────
def cargar_personal():
    personal = []
    for area, ruta in PERSONAL_AREAS.items():
        if not os.path.exists(ruta):
            log.warning(f"No existe {ruta}, se omite {area}")
            continue
        with open(ruta, encoding="utf-8") as f:
            data = json.load(f)
        n = 0
        for p in data:
            NOMBRES_PILA.update(normalizar(p.get("nombre", "")).split())
            cuil = cuil_a_str(p.get("cuil", ""))
            apellido = normalizar(p.get("apellido", ""))
            if not apellido or len(apellido) < 4:
                continue
            personal.append({
                "area":      area,
                "apellido":  apellido,
                "nombre":    p.get("nombre", ""),
                "cargo":     p.get("cargo", ""),
                "jerarquia": p.get("jerarquia", ""),
                "gestion":   p.get("jgm_al_ingreso", ""),
                "cuil":      cuil,
            })
            n += 1
        log.info(f"Personal {area} cargado: {n} registros")
    return personal


# ── Carga de contratos PEN ────────────────────────────────────────────────────
def cargar_contratos_pen():
    registros = []
    rutas_usadas = []

    for base in DATA_PATHS:
        if not os.path.exists(base):
            continue
        patron = os.path.join(base, "**", "reporte_*.xlsx")
        archivos = glob.glob(patron, recursive=True)
        if not archivos:
            continue
        rutas_usadas.append(base)
        log.info(f"Leyendo {len(archivos)} archivos desde {base}")

        for archivo in archivos:
            try:
                xl = pd.ExcelFile(archivo)

                hoja = 0
                for nombre in xl.sheet_names:
                    if "Detalle" in nombre or "detalle" in nombre:
                        hoja = nombre
                        break

                df = pd.read_excel(archivo, sheet_name=hoja)

                cols_req = ["cuit_proveedor", "proveedor_adjudicado", "organismo_contratante"]
                if not all(c in df.columns for c in cols_req):
                    continue

                df = df[df["cuit_proveedor"].notna()].copy()
                if df.empty:
                    continue

                for _, row in df.iterrows():
                    cuit = cuit_a_str(row.get("cuit_proveedor", ""))
                    if not cuit:
                        continue
                    registros.append({
                        "cuit":       cuit,
                        "proveedor":  str(row.get("proveedor_adjudicado", "")).strip(),
                        "organismo":  str(row.get("organismo_contratante", "")).strip(),
                        "monto_bora": row.get("monto_adjudicado_bora"),
                        # monitor_contratos: monto_pagado_tgn y fecha_publicacion
                        "monto_tgn":  row.get("monto_cobrado_tgn", row.get("monto_pagado_tgn")),
                        "fecha":      str(row.get("fecha", row.get("fecha_publicacion", "")))[:10],
                        "link":       str(row.get("link_bora", "")),
                        "nivel_riesgo": str(row.get("nivel_riesgo_licit", "")),
                    })
            except Exception as e:
                log.debug(f"  Error leyendo {archivo}: {e}")

    # Contratos propios del portal (COMPR.AR JGM/SGP/Presidencia) con CUIT del
    # proveedor, obtenidos por scripts/scraper_detalle_contratos.py.
    detalle = os.path.join(BASE_DIR, "contratos_detalle.csv")
    if os.path.exists(detalle):
        try:
            dfd = pd.read_csv(detalle, dtype=str).fillna("")
            n0 = len(registros)
            for _, row in dfd.iterrows():
                cuit = cuit_a_str(row.get("proveedor_cuit", ""))
                if not cuit:
                    continue
                es_usd = "dolar" in row.get("moneda", "").lower()
                registros.append({
                    "cuit":       cuit,
                    "proveedor":  row.get("proveedor_razon", "").strip(),
                    "organismo":  row.get("unidad_ejecutora", "").strip() or row.get("organismo", "").strip(),
                    # en ARS; los contratos en dólares no se suman a montos en pesos
                    "monto_bora": None if es_usd else row.get("monto_adjudicado"),
                    "monto_tgn":  None,
                    "fecha":      row.get("detalle_fecha", "")[:10],
                    "link":       f"https://comprar.gob.ar/BuscarAvanzado.aspx (proceso {row.get('numero_proceso', '')})",
                    "nivel_riesgo": "",
                })
            rutas_usadas.append(detalle)
            log.info(f"  + {len(registros) - n0} contratos con CUIT desde contratos_detalle.csv (COMPR.AR)")
        except Exception as e:
            log.warning(f"No se pudo leer {detalle}: {e}")

    log.info(f"Contratos PEN cargados: {len(registros)} registros con CUIT de {len(rutas_usadas)} fuentes")
    return registros


# ── Nivel 1: CUIL == CUIT ─────────────────────────────────────────────────────
def nivel1(personal, contratos):
    cruces = []
    cuil_map = {p["cuil"]: p for p in personal if p["cuil"]}

    for c in contratos:
        if c["cuit"] in cuil_map:
            p = cuil_map[c["cuit"]]
            monto = parse_monto(c["monto_bora"])
            cruces.append({
                "nivel":       "ALTO",
                "area":        p["area"],
                "tipo":        "CUIL/CUIT exacto — Funcionario activo / Proveedor",
                "funcionario": f"{p['apellido']}, {p['nombre']}",
                "cargo":       p["cargo"],
                "gestion":     p["gestion"],
                "empresa":     c["proveedor"],
                "cuit":        c["cuit"],
                "organismo":   c["organismo"],
                "monto":       monto,
                "monto_fmt":   fmt_monto(monto),
                "fecha":       c["fecha"],
                "link":        c["link"],
                "contratos":   1,
            })

    log.info(f"Nivel 1 (CUIL==CUIT): {len(cruces)} alertas")
    return cruces


# ── Nivel 2: Apellido en razón social ─────────────────────────────────────────
# Apellidos muy frecuentes en Argentina (y apellidos que también son nombres de
# pila). Con estos, una coincidencia de apellido no aporta señal: generaba
# falsos positivos publicados con nombre y apellido de funcionarios reales.
APELLIDOS_COMUNES = {
    "GONZALEZ", "RODRIGUEZ", "GOMEZ", "FERNANDEZ", "LOPEZ", "DIAZ", "MARTINEZ",
    "PEREZ", "GARCIA", "SANCHEZ", "ROMERO", "SOSA", "ALVAREZ", "TORRES", "RUIZ",
    "RAMIREZ", "FLORES", "ACOSTA", "BENITEZ", "MEDINA", "SUAREZ", "HERRERA",
    "AGUIRRE", "PEREYRA", "PEREIRA", "GUTIERREZ", "GIMENEZ", "JIMENEZ", "MOLINA",
    "SILVA", "CASTRO", "ROJAS", "ORTIZ", "NUNEZ", "LUNA", "JUAREZ", "CABRERA",
    "RIOS", "FERREYRA", "FERREIRA", "GODOY", "MORALES", "DOMINGUEZ", "MORENO",
    "PERALTA", "VEGA", "CARRIZO", "QUIROGA", "CASTILLO", "LEDESMA", "MUNOZ",
    "OJEDA", "PONCE", "VERA", "VAZQUEZ", "VASQUEZ", "VILLALBA", "CARDOZO",
    "NAVARRO", "CORONEL", "ARIAS", "CABRAL", "BRITO", "FIGUEROA", "CORREA",
    "CACERES", "GUZMAN", "MENDEZ", "PAEZ", "BLANCO", "ROLDAN", "ALONSO",
    "AQUINO", "BARRIOS", "CEJAS", "CRUZ", "ESCOBAR", "FARIAS", "GAITAN",
    "MANSILLA", "MIRANDA", "OLIVERA", "PAZ", "RIVERO", "SALAS", "SANTOS",
    "SEGOVIA", "TOLEDO", "VARGAS", "VIDAL", "ZAPATA", "LUCERO", "MAIDANA",
    "ARCE", "BUSTOS", "CENTURION", "ROMAN", "AYALA", "IBARRA", "MENDOZA",
    "LOPEZ", "LEIVA", "ARGUELLO", "VELAZQUEZ", "AGUERO", "RAMOS", "REYES",
    # apellidos que también son nombres de pila o palabras corrientes
    "MARTIN", "DANIEL", "ROMAN", "LORENZO", "SIMON", "MATEO", "TOMAS", "ADRIAN",
    "ANDRES", "BENITO", "FABIAN", "MARCOS", "NICOLAS", "PASCUAL", "VALENTIN",
    "BLANCA", "ROSA", "PALMA", "CAMPOS", "MONTES", "PRADO", "SOLAR", "PUENTE",
    "GRANDE", "NIETO", "LEON", "LOBO", "BRAVO", "DELGADO", "FUENTES",
    "FRANCO", "GABRIEL", "BAUTISTA", "SALVADOR", "ISIDRO", "DAVID", "LUCAS",
    "MARIANO", "JULIAN", "EMILIO", "FELIPE", "MANUEL", "ANGEL", "ESTEBAN",
}

# Nombres de pila: si el apellido de un funcionario también es un nombre de pila
# ("GERMAN", "ARTURO", "GIULIANO"), aparecer en una razón social no dice nada:
# casi siempre es el nombre del proveedor ("German Gianattasio") o un homenaje
# ("Universidad Nacional Arturo Jauretche"). Se completa al cargar la nómina con
# todos los nombres de pila de los funcionarios (ver cargar_personal).
NOMBRES_PILA_BASE = {
    "AGUSTIN", "ALAN", "ALBERTO", "ALEJANDRO", "ALEJANDRA", "ALFREDO", "ALICIA", "ANA", "ANDREA",
    "ANIBAL", "ANTONIO", "ARIEL", "ARMANDO", "ARTURO", "AUGUSTO", "BEATRIZ", "BRIAN", "BRUNO",
    "CAMILA", "CARLA", "CARLOS", "CAROLINA", "CECILIA", "CESAR", "CLARA", "CLAUDIA", "CLAUDIO",
    "CRISTIAN", "CRISTINA", "DAMIAN", "DANIELA", "DARIO", "DIEGO", "EDUARDO", "ELENA", "ENRIQUE",
    "ERNESTO", "EUGENIA", "EZEQUIEL", "FACUNDO", "FEDERICO", "FERNANDO", "FLORENCIA", "FRANCISCO",
    "GASTON", "GERARDO", "GERMAN", "GIULIANO", "GONZALO", "GRACIELA", "GUILLERMO", "GUSTAVO",
    "HECTOR", "HERNAN", "HORACIO", "HUGO", "IGNACIO", "IVAN", "JAVIER", "JORGE", "JOSE", "JUAN",
    "JULIO", "JULIETA", "LAURA", "LEANDRO", "LEONARDO", "LORENA", "LUCIA", "LUCIANO", "LUIS",
    "MARCELO", "MARIA", "MARINA", "MARIO", "MATIAS", "MAURICIO", "MAXIMILIANO", "MIGUEL", "NATALIA",
    "NESTOR", "NORBERTO", "OMAR", "OSCAR", "OSVALDO", "PABLO", "PATRICIA", "PAULA", "PEDRO", "RAUL",
    "RICARDO", "ROBERTO", "RODRIGO", "ROMINA", "RUBEN", "SANTIAGO", "SEBASTIAN", "SERGIO", "SILVIA",
    "SOFIA", "SUSANA", "VALERIA", "VERONICA", "VICTOR", "WALTER",
}
NOMBRES_PILA = set(NOMBRES_PILA_BASE)

# Entidades cuyo nombre suele homenajear a una persona: el apellido que aparece
# ahí no es el de un dueño ni el de un socio.
INSTITUCIONES = {
    "UNIVERSIDAD", "HOSPITAL", "INSTITUTO", "FUNDACION", "COLEGIO", "ESCUELA", "CLUB",
    "ASOCIACION", "COOPERATIVA", "MUNICIPALIDAD", "SANATORIO", "CONSEJO", "FACULTAD",
    "BIBLIOTECA", "MUTUAL", "SINDICATO", "FEDERACION", "CONFEDERACION", "CAMARA",
    "PARROQUIA", "OBISPADO", "ARZOBISPADO", "ENTE",
}

# En una persona jurídica el apellido de un socio va seguido del fin del nombre,
# de la forma societaria, de una inicial o de un conector ("SOUZA A Y SOUZA R
# SOC DE HECHO", "PEREZ HNOS SA"). Si le sigue otra palabra suele ser una palabra
# común del nombre de fantasía ("SOCORRO MEDICO PRIVADO SA").
SIGUEN_A_APELLIDO = {
    "SA", "SRL", "SAS", "SH", "SOC", "SOCIEDAD", "SAIC", "SACI", "SACIF", "SAICF", "SCA",
    "HNOS", "HERMANOS", "E", "Y", "CIA", "HIJOS", "SUCESORES", "SUC", "UTE", "COOP",
}

# Personas humanas: CUIT con prefijo 20/23/24/27.
PREFIJOS_PERSONA = ("20", "23", "24", "27")
# Si al apellido le sigue una de estas palabras es casi siempre un topónimo o
# nombre de fantasía ("TORRES DEL PARANA SRL"), no un apellido.
CONECTORES_TOPONIMO = {"DEL", "DE", "LA", "LAS", "LOS", "EL"}


def coincide_apellido(apellido, razon, cuit):
    """Decide si `apellido` aparece en `razon` como apellido (no como nombre de
    pila ni como parte de un topónimo). Devuelve True/False."""
    if apellido in APELLIDOS_COMUNES:
        return False
    if any(t in NOMBRES_PILA for t in apellido.split()):
        return False
    tok_ap = apellido.split()
    tok_rz = razon.split()
    n = len(tok_ap)
    posiciones = [i for i in range(len(tok_rz) - n + 1) if tok_rz[i:i + n] == tok_ap]
    if not posiciones:
        return False
    if str(cuit).startswith(PREFIJOS_PERSONA):
        # Persona humana: el apellido va al principio ("PEREZ JUAN") o al final
        # ("JUAN PEREZ"); en el medio suele ser un segundo nombre.
        return any(i == 0 or i + n == len(tok_rz) for i in posiciones)
    # Persona jurídica: descartar homenajes, topónimos y nombres de fantasía.
    if any(t in INSTITUCIONES for t in tok_rz):
        return False
    for i in posiciones:
        siguiente = tok_rz[i + n] if i + n < len(tok_rz) else ""
        if siguiente == "" or siguiente in SIGUEN_A_APELLIDO or len(siguiente) == 1:
            return True
    return False


def nivel2(personal, contratos):
    agrupados = {}

    for p in personal:
        apellido = p["apellido"]
        if len(apellido) < 4:
            continue

        for c in contratos:
            razon = normalizar(c["proveedor"])
            if not razon:
                continue
            if coincide_apellido(apellido, razon, c["cuit"]):
                key = f"{p['area']}|{apellido}|{p['nombre']}|{c['proveedor']}"
                if key not in agrupados:
                    agrupados[key] = {
                        "nivel":       "MEDIO",
                        "area":        p["area"],
                        "tipo":        "Apellido en razón social — posible vínculo",
                        "funcionario": f"{p['apellido']}, {p['nombre']}",
                        "cargo":       p["cargo"],
                        "gestion":     p["gestion"],
                        "empresa":     c["proveedor"],
                        "cuit":        c["cuit"],
                        "organismo":   c["organismo"],
                        "monto":       0,
                        "monto_fmt":   "—",
                        "fecha":       c["fecha"],
                        "link":        c["link"],
                        "contratos":   0,
                    }
                agrupados[key]["monto"]     += parse_monto(c["monto_bora"])
                agrupados[key]["contratos"] += 1

    resultado = list(agrupados.values())
    for r in resultado:
        r["monto_fmt"] = fmt_monto(r["monto"]) if r["monto"] else "—"

    log.info(f"Nivel 2 (apellido): {len(resultado)} alertas")
    return resultado


# ── Nivel 3: Proveedor cobra en JGM y en otro organismo ──────────────────────
def nivel3(contratos):
    cruces = []
    por_cuit = {}

    for c in contratos:
        cuit = c["cuit"]
        if not cuit:
            continue
        if cuit not in por_cuit:
            por_cuit[cuit] = {"proveedor": c["proveedor"], "organismos": set(), "contratos": []}
        por_cuit[cuit]["organismos"].add(c["organismo"])
        por_cuit[cuit]["contratos"].append(c)

    for cuit, data in por_cuit.items():
        organismos = data["organismos"]
        es_jgm = any(
            "JEFATURA" in o.upper() or "GABINETE" in o.upper()
            for o in organismos
        )
        if not es_jgm or len(organismos) < 2:
            continue

        otros = [o for o in organismos if "JEFATURA" not in o.upper() and "GABINETE" not in o.upper()]
        monto_total = sum(parse_monto(c["monto_bora"]) for c in data["contratos"])

        cruces.append({
            "nivel":       "MEDIO",
            "area":        "jgm",
            "tipo":        f"Proveedor multi-organismo — JGM + {len(otros)} organismo(s) mas",
            "funcionario": "—",
            "cargo":       "—",
            "gestion":     "—",
            "empresa":     data["proveedor"],
            "cuit":        cuit,
            "organismo":   " | ".join(list(organismos)[:3]),
            "monto":       monto_total,
            "monto_fmt":   fmt_monto(monto_total),
            "fecha":       data["contratos"][0]["fecha"],
            "link":        data["contratos"][0]["link"],
            "contratos":   len(data["contratos"]),
        })

    log.info(f"Nivel 3 (multi-organismo): {len(cruces)} alertas")
    return cruces


# ── Resultado publicable ──────────────────────────────────────────────────────
def armar_resultado(cruces_n1, cruces_n2, cruces_n3):
    """Arma cruces.json. De las coincidencias solo de apellido (nivel 2) se
    publica la cantidad y ningún dato que identifique a nadie."""
    todos = cruces_n1 + cruces_n3
    todos.sort(key=lambda x: (0 if x["nivel"] == "ALTO" else 1, -x["monto"]))
    return {
        "generado_en": datetime.now().isoformat(),
        "total":       len(todos),
        "altos":       sum(1 for c in todos if c["nivel"] == "ALTO"),
        "medios":      sum(1 for c in todos if c["nivel"] == "MEDIO"),
        "monto_total": sum(c["monto"] for c in todos),
        "apellido_sin_publicar": len(cruces_n2),
        "por_area":    {a: {"total": sum(1 for c in todos if c.get("area") == a),
                            "altos": sum(1 for c in todos if c.get("area") == a and c["nivel"] == "ALTO")}
                        for a in PERSONAL_AREAS},
        "cruces":      todos[:100],
    }


# ── Main ──────────────────────────────────────────────────────────────────────
def main():
    log.info("=" * 60)
    log.info("GENERADOR DE CRUCES PEN")
    log.info(f"  {datetime.now().strftime('%d/%m/%Y %H:%M')}")
    log.info("=" * 60)

    personal  = cargar_personal()
    if not personal:
        # Nómina vacía (p. ej. un CSV con formato nuevo dejó los personal_*.json
        # en []): no pisar el cruces.json publicado con una lista vacía.
        log.error("personal_*.json vacíos → no se regenera cruces.json")
        raise SystemExit(1)
    contratos = cargar_contratos_pen()

    if not contratos:
        log.warning("No se encontraron contratos con CUIT. Verificar rutas de datos.")
        resultado = armar_resultado([], [], [])
    else:
        resultado = armar_resultado(nivel1(personal, contratos),
                                    nivel2(personal, contratos),
                                    nivel3(contratos))

    os.makedirs(os.path.dirname(OUTPUT_JSON), exist_ok=True)
    with open(OUTPUT_JSON, "w", encoding="utf-8") as f:
        json.dump(resultado, f, ensure_ascii=False, indent=2, default=str)

    log.info(f"cruces.json exportado → {OUTPUT_JSON}")
    log.info(f"  Total: {resultado['total']} | ALTO: {resultado['altos']} | MEDIO: {resultado['medios']}")
    log.info("=" * 60)


if __name__ == "__main__":
    main()