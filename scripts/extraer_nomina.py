#!/usr/bin/env python3
"""
extraer_nomina.py — intenta bajar la nómina APN de las direcciones oficiales

Prueba las direcciones que publican Mapa del Estado y el catálogo de
datos.gob.ar. Si alguna entrega el CSV, lo valida y lo guarda en nomina/ con el
mismo nombre que usa el sitio (BIME_estructura_autoridades_APN_AAAAMMDD.csv).

Hoy el sitio responde 403 (desafío de Cloudflare) a cualquier programa. Este
script se identifica y respeta ese bloqueo: no lo esquiva. Sirve para que la
nómina se actualice sola si habilitan el acceso (pedido a dndo@jefatura.gob.ar
del 2026-11-03). Mientras tanto, el CSV se sube a mano (nomina/README.md).

Salida: resultado=descargada|bloqueada|error y archivo=<ruta> en $GITHUB_OUTPUT.
Código 0 si bajó o está bloqueada (esperado); 1 ante cualquier otra falla.
"""
import csv
import io
import os
import re
import sys
from datetime import date
from pathlib import Path

import requests

RAIZ = Path(__file__).resolve().parent.parent
URLS = [
    "https://mapadelestado.dyte.gob.ar/back/api/datos.php?db=m&id=9&fi=csv",
    "https://mapadelestado.jefatura.gob.ar/includes/estructura_csv.php?r=0",
]
HEADERS = {"User-Agent": "MonitorPEN/1.0 (+https://jefatura.ecosistematransparencia.com.ar)"}
COLUMNAS = {"unidad", "cargo", "aut_apellido", "aut_nombre"}
MIN_FILAS = 3000   # el export completo tiene ~6.300


def validar(contenido: bytes) -> str | None:
    """Devuelve el motivo por el que no sirve, o None si es la nómina completa."""
    try:
        texto = contenido.decode("utf-8-sig")
    except UnicodeDecodeError:
        return "no es texto UTF-8"
    filas = csv.reader(io.StringIO(texto))
    faltan = COLUMNAS - set(next(filas, []))
    if faltan:
        return f"faltan columnas: {', '.join(sorted(faltan))}"
    n = sum(1 for _ in filas)
    return f"solo {n} filas" if n < MIN_FILAS else None


def nombre_archivo(content_disposition: str, hoy: date) -> str:
    """Usa la fecha del export que informa el sitio; si no viene, la de hoy."""
    m = re.search(r"_(20\d{6})\.csv", content_disposition or "")
    return f"BIME_estructura_autoridades_APN_{m.group(1) if m else hoy.strftime('%Y%m%d')}.csv"


def extraer(destino: Path, get=requests.get, hoy: date | None = None) -> tuple[str, Path | None, list[str]]:
    detalle, bloqueos = [], 0
    for url in URLS:
        try:
            r = get(url, headers=HEADERS, timeout=60)
        except requests.RequestException as e:
            detalle.append(f"{url}: {type(e).__name__}")
            continue
        if r.status_code == 403:
            bloqueos += 1
            detalle.append(f"{url}: 403, exige navegador")
            continue
        motivo = f"HTTP {r.status_code}" if r.status_code != 200 else validar(r.content)
        if motivo:
            detalle.append(f"{url}: {motivo}")
            continue
        archivo = destino / nombre_archivo(r.headers.get("Content-Disposition", ""), hoy or date.today())
        archivo.write_bytes(r.content)
        return "descargada", archivo, detalle
    return ("bloqueada" if bloqueos == len(URLS) else "error"), None, detalle


def main() -> int:
    resultado, archivo, detalle = extraer(RAIZ / "nomina")
    for d in detalle:
        print(f"  {d}")
    print(f"resultado: {resultado}" + (f" → {archivo.name}" if archivo else ""))
    salida = os.getenv("GITHUB_OUTPUT")
    if salida:
        with open(salida, "a", encoding="utf-8") as f:
            f.write(f"resultado={resultado}\n")
            if archivo:
                f.write(f"archivo=nomina/{archivo.name}\n")
    return 1 if resultado == "error" else 0


if __name__ == "__main__":
    sys.exit(main())
