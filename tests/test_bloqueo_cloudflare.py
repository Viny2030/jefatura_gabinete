"""El desafío de Cloudflare tiene que distinguirse de una respuesta de la app."""
from types import SimpleNamespace

from tests.test_live import es_desafio_cloudflare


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
