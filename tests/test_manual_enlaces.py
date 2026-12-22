"""El manual publicado no enlaza a direcciones que solo existen en la máquina de quien desarrolla,
y la copia vieja del manual manda a la vigente."""
import re
from pathlib import Path

FRONT = Path(__file__).parent.parent / "src" / "frontend"


def test_el_manual_no_enlaza_a_localhost():
    html = (FRONT / "manual_usuario.html").read_text(encoding="utf-8")
    assert not re.findall(r'href="https?://(?:localhost|127\.0\.0\.1)[^"]*"', html)
    assert "http://localhost:8000/" in html          # la instrucción sigue estando, como texto


def test_el_manual_viejo_redirige_al_vigente():
    html = (FRONT / "data" / "manual_del_usuario.html").read_text(encoding="utf-8")
    assert 'url=/manual_usuario.html' in html and "XAI" not in html
