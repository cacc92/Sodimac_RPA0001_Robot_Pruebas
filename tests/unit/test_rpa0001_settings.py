"""La configuración de RPA0001 (agente 3.0.0): la línea de arranque, las variables del Control Room con los valores de
su código y las carpetas de trabajo en la carpeta del robot. Sin archivos de configuración."""

from __future__ import annotations

import io
from pathlib import Path

import pytest

from rpa0001.settings import DECLARATION, SimulationSettings, defaults, load, simulation_from
from rpa_core.bootstrap import NO_DESKTOP, BootstrapError, parse, read
from rpa_core.errors import ConfigurationError
from tests.rpa0001_support import settings_for, start_line

PROJECT = Path(__file__).resolve().parents[2]
SECRET = "clave-de-prueba-Zq7"  # inventada para las pruebas


def test_el_proyecto_no_trae_archivos_de_configuracion():
    """El repositorio no trae archivos de configuración. Un ``.local.toml`` que quedó en una máquina de antes de la
    3.0.0 no es del repositorio (git lo ignora): lo pasa y lo borra «Pasar la configuración al Control Room»."""
    folder = PROJECT / "config"
    found = folder.glob("*.toml") if folder.exists() else []
    assert [path for path in found if not path.name.endswith(".local.toml")] == []


def test_la_linea_de_arranque_trae_la_conexion_las_tareas_y_las_credenciales():
    start = parse(start_line("https://controlroom:8800/", origin="control_room:eva", tasks=["cargar"],
                             credentials={"SISTEMA_FICTICIO": {"user": "rpa.ficticio", "secret": SECRET}}))
    assert (start.url, start.origin, start.tasks) == ("https://controlroom:8800", "control_room:eva", ("cargar",))
    assert start.credentials["SISTEMA_FICTICIO"].user == "rpa.ficticio"
    assert SECRET not in repr(start) and start.token not in repr(start)


def test_sin_linea_o_con_una_que_no_sirve_lo_dice():
    with pytest.raises(BootstrapError, match="se inicia desde el agente de escritorio"):
        read(io.StringIO(""))
    assert NO_DESKTOP.startswith("Este robot se inicia desde el agente de escritorio")
    with pytest.raises(BootstrapError, match="Falta el token"):
        parse('{"control_room": {"url": "https://controlroom"}}')
    with pytest.raises(BootstrapError, match="HTTP de otra máquina"):
        parse(start_line("http://controlroom.empresa.cl"))
    assert parse(start_line("http://127.0.0.1:8800")).url == "http://127.0.0.1:8800"


def test_las_variables_del_control_room_mandan_sobre_las_del_codigo(tmp_path: Path):
    settings = settings_for(tmp_path, "https://controlroom", {"ITEMS_POR_CARGA": 7, "CARGAR_AL_EJECUTAR": False})
    assert (settings.simulacion.items_por_carga, settings.simulacion.cargar_al_ejecutar) == (7, False)
    assert settings.simulacion.max_intentos == 3  # el del código
    assert settings.paths.runtime_dir == (tmp_path / "runtime").resolve()
    assert settings.queue_db.name == "rpa0001.db" and settings.control_db.name == "control.db"
    assert defaults()["ITEMS_POR_CARGA"] == 10


def test_valida_la_simulacion_con_los_nombres_de_las_variables():
    with pytest.raises(ConfigurationError, match="no son válidas"):
        simulation_from({"SEGUNDOS_MIN": 3, "SEGUNDOS_MAX": 1})
    with pytest.raises(ValueError, match="SEGUNDOS_MAX"):
        SimulationSettings(segundos_min=3, segundos_max=1)
    with pytest.raises(ValueError, match="no pueden pasar de 100"):
        SimulationSettings(porcentaje_negocio=60, porcentaje_revision=50)


def test_una_credencial_obligatoria_que_no_llega_no_deja_partir(tmp_path: Path):
    start = parse(start_line("https://controlroom"))
    settings = load(start, lambda _control: defaults(), base=tmp_path)  # la cuenta ficticia es opcional
    assert settings.credentials == {}
    assert {item.name for item in DECLARATION.credentials} == {"SISTEMA_FICTICIO"}
