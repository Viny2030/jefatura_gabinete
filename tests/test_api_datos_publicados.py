"""La API tiene que responder con los datos que el portal publica hoy.

No simula _load: usa los JSON de src/frontend/data. Las rutas viejas leían inteligencia.json,
resumen.json y comprar_raw.json, que ya no se generan, y daban 503, 404 o listas vacías.
"""
import json
import os
import sys
from pathlib import Path

os.environ["DATABASE_URL"] = ""
RAIZ = Path(__file__).parent.parent
sys.path.insert(0, str(RAIZ / "src" / "api"))

from fastapi.testclient import TestClient
from api_server import app

client = TestClient(app, raise_server_exceptions=False)
DATOS = RAIZ / "src" / "frontend" / "data"


def publicado(nombre):
    return json.loads((DATOS / nombre).read_text(encoding="utf-8"))


def contratos_publicados():
    return [c for area in ("jgm", "sgp", "presidencia") for c in publicado(f"contratos_{area}.json")]


def test_resumen_da_los_totales_de_los_cruces():
    r = client.get("/api/resumen")
    assert r.status_code == 200
    cruces = publicado("cruces.json")
    assert r.json()["kpis"] == {"total_alertas": cruces["total"], "alertas_alta": cruces["altos"],
                                "alertas_media": cruces["medios"]}
    assert r.json()["ultima_actualizacion"] == cruces["generado_en"]


def test_alertas_e_inteligencia_traen_cada_cruce():
    total = publicado("cruces.json")["total"]
    assert client.get("/api/alertas").json()["total"] == total
    r = client.get("/api/inteligencia")
    assert r.status_code == 200 and len(r.json()["alertas"]) == total


def test_grafo_trae_los_nodos_y_vinculos():
    r = client.get("/api/grafo")
    assert r.status_code == 200
    v1 = client.get("/api/v1/grafo/nodos").json()
    assert r.json() == {"nodos": v1["nodes"], "aristas": v1["edges"]}


def test_contratos_trae_los_publicados():
    r = client.get("/api/contratos?limit=5")
    assert r.json()["total"] == len(contratos_publicados())
    montos = [c["monto_adjudicado"] or 0 for c in r.json()["contratos"]]
    assert montos == sorted(montos, reverse=True)


def test_contratos_monto_min_es_en_pesos():
    esperado = [c for c in contratos_publicados() if c["moneda"] == "ARS" and (c["monto_adjudicado"] or 0) >= 1e8]
    r = client.get("/api/contratos?monto_min=100000000&limit=10000").json()
    assert r["total"] == len(esperado) > 0
