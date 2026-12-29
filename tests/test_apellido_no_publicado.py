"""Una coincidencia solo de apellido no se publica con nombres: un homónimo quedaría señalado."""
import json
import sys
from pathlib import Path

RAIZ = Path(__file__).parent.parent
sys.path.insert(0, str(RAIZ / "scripts"))
sys.path.insert(0, str(RAIZ / "src" / "api"))

import generar_cruces_pen as g  # noqa: E402

import api_server  # noqa: E402
import chat_v2  # noqa: E402

APELLIDO = {"nivel": "MEDIO", "area": "jgm", "tipo": "Apellido en razón social — posible vínculo",
            "funcionario": "PONTORIERO, Hugo", "cargo": "Director", "empresa": "PABLO PONTORIERO",
            "cuit": "20174539724", "organismo": "JGM", "monto": 10, "contratos": 1}
EXACTO = {**APELLIDO, "nivel": "ALTO", "tipo": "CUIL/CUIT exacto — Funcionario activo / Proveedor",
          "funcionario": "PRUEBA, Ana", "empresa": "ANA PRUEBA", "cuit": "27000000001", "monto": 5}


def test_el_generador_cuenta_las_coincidencias_de_apellido_sin_nombrarlas():
    r = g.armar_resultado([EXACTO], [APELLIDO], [])
    assert r["cruces"] == [EXACTO]
    assert (r["total"], r["altos"], r["medios"], r["monto_total"]) == (1, 1, 0, 5)
    assert r["por_area"]["jgm"] == {"total": 1, "altos": 1}
    assert r["apellido_sin_publicar"] == 1
    assert "PONTORIERO" not in json.dumps(r)


def test_el_archivo_publicado_no_nombra_coincidencias_de_apellido():
    d = json.loads((RAIZ / "src/frontend/data/cruces.json").read_text(encoding="utf-8"))
    assert [c for c in d["cruces"] if "Apellido" in c["tipo"]] == []
    assert d["total"] == len(d["cruces"])
    assert "apellido_sin_publicar" in d


def test_la_api_no_muestra_un_archivo_viejo_con_apellidos(monkeypatch):
    viejo = {"generado_en": "2026-12-29T00:00:00", "total": 2, "cruces": [APELLIDO, EXACTO]}
    monkeypatch.setattr(api_server, "_load", lambda n: viejo if n == "cruces.json" else {})
    assert api_server._cruces_lista() == [EXACTO]
    assert api_server._tool_buscar_cruces() == [EXACTO]
    assert "PONTORIERO" not in json.dumps(api_server.get_grafo_v1())


def test_el_agente_no_devuelve_coincidencias_de_apellido(monkeypatch):
    monkeypatch.setattr(chat_v2, "cargar", lambda n: {"cruces": [APELLIDO, EXACTO]})
    assert "PONTORIERO" not in json.dumps(chat_v2.tool_buscar_cruces("jgm"), ensure_ascii=False)


def test_la_base_guardada_tampoco_devuelve_apellidos(monkeypatch):
    foto = {"meta": {"total_alertas": 2, "alertas_alta": 1, "alertas_media": 1},
            "alertas": [{"tipo_alerta": APELLIDO["tipo"], "funcionario": APELLIDO["funcionario"], "nivel": "MEDIA"},
                        {"tipo_alerta": EXACTO["tipo"], "funcionario": EXACTO["funcionario"], "nivel": "ALTA"}],
            "grafo": {"nodos": [{"id": "F:" + APELLIDO["funcionario"]}], "aristas": [{"type": "apellido"}]}}
    monkeypatch.setattr(api_server, "DATABASE_URL", "postgres://x")
    monkeypatch.setattr(api_server, "DATA_DIRS", [])
    monkeypatch.setattr(api_server, "_load_from_db", lambda: foto)
    monkeypatch.setattr(api_server, "_cruces_lista", lambda: [EXACTO])
    d = api_server._load("inteligencia.json")
    assert "PONTORIERO" not in json.dumps(d)
    assert [d["meta"][k] for k in ("total_alertas", "alertas_alta", "alertas_media")] == [1, 1, 0]


def test_las_paginas_no_cruzan_apellidos_en_el_navegador():
    for pagina in ("jgm.html", "sgp.html", "presidencia.html"):
        html = (RAIZ / "src/frontend" / pagina).read_text(encoding="utf-8")
        assert "posible vínculo" not in html, pagina
        assert "coincidencia apellido" not in html, pagina
