"""Logs en JSON lines con enmascarado de secretos."""

import json
import logging

from rpa_core.logs import mask, register_secret, setup_logging, teardown_logging


def test_enmascara_secretos_registrados():
    register_secret("Sup3r$ecreto")
    assert mask("la clave es Sup3r$ecreto") == "la clave es ***"


def test_enmascara_la_forma_escapada_en_html():
    register_secret("a&b<c>d")
    assert mask('<input value="a&amp;b&lt;c&gt;d">') == '<input value="***">'


def test_no_registra_valores_muy_cortos():
    register_secret("ab")
    assert mask("abc") == "abc"


def test_enmascara_cookies_y_formularios():
    assert mask("JSESSIONID=ABC123; Path=/promociones") == "JSESSIONID=***; Path=/promociones"
    assert mask("uname=robot&pass=abc123&x=5") == "uname=robot&pass=***&x=5"
    assert mask("bypass=1") == "bypass=1"


def test_archivo_jsonl_sin_secretos(tmp_path):
    secret = 'Cl4ve"con-comillas'
    register_secret(secret)
    try:
        setup_logging("prueba", log_dir=tmp_path, console=False)
        logging.getLogger("prueba.modulo").warning("valor %s", secret, extra={"ctx": {"clave": secret}})
    finally:
        teardown_logging()
    line = (tmp_path / "prueba.jsonl").read_text(encoding="utf-8").strip()
    record = json.loads(line)
    assert "Cl4ve" not in line
    assert record["msg"] == "valor ***"
    assert record["level"] == "WARNING"
    assert record["ctx"] == {"clave": "***"}
