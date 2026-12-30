"""El desafío de Cloudflare tiene que distinguirse de una respuesta de la app."""
from types import SimpleNamespace

from tests.test_live import es_desafio_cloudflare, normalizar_url


def _resp(status, texto="", headers=None):
    return SimpleNamespace(status_code=status, text=texto, headers=headers or {})


def test_detecta_pagina_de_desafio():
    assert es_desafio_cloudflare(_resp(403, "<html><head><title>Just a moment...</title>"))


def test_detecta_cabecera_cf_mitigated():
    assert es_desafio_cloudflare(_resp(403, headers={"cf-mitigated": "challenge"}))


def test_respuestas_de_la_app_no_son_desafio():
    assert not es_desafio_cloudflare(_resp(200, '{"status": "ok"}'))
    assert not es_desafio_cloudflare(_resp(401, '{"detail": "Token invalido"}'))
    assert not es_desafio_cloudflare(_resp(503, '{"detail": "Sin datos"}'))


def test_normaliza_la_url_de_smoke():
    assert normalizar_url("app.up.railway.app") == "https://app.up.railway.app"
    assert normalizar_url(" https://app.up.railway.app/\n") == "https://app.up.railway.app"
    assert normalizar_url("http://127.0.0.1:8000") == "http://127.0.0.1:8000"
