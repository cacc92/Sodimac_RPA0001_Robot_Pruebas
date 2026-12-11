"""La configuración de RPA0001: archivo del entorno, local encima y validaciones."""

from __future__ import annotations

from pathlib import Path

import pytest

from rpa0001.settings import SimulationSettings, load
from rpa_core.errors import ConfigurationError
from tests.rpa0001_support import write_config

PROJECT_CONFIG = Path(__file__).resolve().parents[2] / "config"


def test_la_configuracion_del_proyecto_carga():
    settings = load("dev", PROJECT_CONFIG)
    assert settings.simulacion.items_por_carga == 10 and settings.simulacion.porcentaje_negocio == 0
    assert settings.control_room.credential_target == "RPA0001/ControlRoom"
    assert settings.queue_db.name == "rpa0001.db" and settings.control_db.name == "control.db"


def test_lo_local_va_encima_y_las_rutas_quedan_absolutas(tmp_path: Path):
    config = write_config(tmp_path, '[control_room]\nurl = "https://controlroom.empresa.cl/"\n')
    settings = load("dev", config)
    assert settings.control_room.url == "https://controlroom.empresa.cl"
    assert settings.paths.runtime_dir == (tmp_path / "runtime").resolve()


def test_valida_la_direccion_y_la_simulacion(tmp_path: Path):
    with pytest.raises(ConfigurationError):
        load("dev", write_config(tmp_path, '[control_room]\nurl = "controlroom.empresa.cl"\n'))
    with pytest.raises(ValueError, match="segundos_max"):
        SimulationSettings(segundos_min=3, segundos_max=1)
    with pytest.raises(ValueError, match="no pueden pasar de 100"):
        SimulationSettings(porcentaje_negocio=60, porcentaje_revision=50)
