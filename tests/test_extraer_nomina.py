"""scripts/extraer_nomina.py (sin red)."""
import os
import sys
from datetime import date
from types import SimpleNamespace

import pytest
import requests

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scripts"))

import extraer_nomina as en  # noqa: E402

ENCABEZADO = "unidad,cargo,aut_nombre,aut_apellido\n"
BUENO = (ENCABEZADO + "JGM,Director,Ana,Pérez\n" * en.MIN_FILAS).encode("utf-8-sig")


def resp(status=200, content=BUENO, cd=""):
    return SimpleNamespace(status_code=status, content=content, headers={"Content-Disposition": cd})


def get_de(*respuestas):
    it = iter(respuestas)

    def get(url, **kw):
        r = next(it)
        if isinstance(r, Exception):
            raise r
        return r
    return get


def test_descarga_y_usa_la_fecha_del_export(tmp_path):
    get = get_de(resp(cd='attachment; filename="BIME_estructura_autoridades_APN_20261124.csv"'))
    resultado, archivo, _ = en.extraer(tmp_path, get)
    assert resultado == "descargada"
    assert archivo.name == "BIME_estructura_autoridades_APN_20261124.csv"
    assert archivo.read_bytes() == BUENO


def test_sin_nombre_usa_la_fecha_de_hoy(tmp_path):
    _, archivo, _ = en.extraer(tmp_path, get_de(resp()), date(2026, 12, 20))
    assert archivo.name.endswith("_20261220.csv")


def test_prueba_la_segunda_direccion(tmp_path):
    assert en.extraer(tmp_path, get_de(resp(403), resp()))[0] == "descargada"


def test_bloqueada_no_escribe_nada(tmp_path):
    assert en.extraer(tmp_path, get_de(resp(403), resp(403)))[0] == "bloqueada"
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize("mala", [
    resp(500),
    resp(content=b"<html>Just a moment...</html>"),
    resp(content=(ENCABEZADO + "JGM,Director,Ana,P\n").encode()),
    requests.ConnectionError(),
])
def test_respuesta_invalida_es_error_y_no_escribe(tmp_path, mala):
    assert en.extraer(tmp_path, get_de(mala, resp(403)))[0] == "error"
    assert list(tmp_path.iterdir()) == []
