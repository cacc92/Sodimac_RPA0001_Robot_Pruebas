"""Configuración de RPA0001: ``config/<entorno>.toml`` y, encima, ``config/<entorno>.local.toml`` (fuera de git)."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Literal

from pydantic import Field, field_validator, model_validator

from rpa_core.config import StrictModel, config_file, load_settings, local_file, resolve_env
from rpa_core.errors import ConfigurationError


class PathsSettings(StrictModel):
    runtime_dir: Path = Path("runtime")
    """Cola (``rpa0001.db``), registro de ejecuciones (``control.db``), candado y respaldos."""
    logs_dir: Path = Path("logs")


class SimulationSettings(StrictModel):
    """La cola ficticia: cuántos ítems trae cada carga, cuánto demora cada uno y qué fallas simula."""

    items_por_carga: int = Field(10, ge=1, le=10_000)
    cargar_al_ejecutar: bool = True
    """``ejecutar`` carga una solicitud nueva antes de trabajar."""
    segundos_min: float = Field(1.0, ge=0, le=600)
    segundos_max: float = Field(3.0, ge=0, le=600)
    max_intentos: int = Field(3, ge=1, le=10)
    """Intentos ante una falla técnica (EX-S01) antes de dejar el ítem en revisión manual."""
    porcentaje_negocio: float = Field(0, ge=0, le=100)
    """EX-N01: dato inválido; el ítem queda No Completado y no se reintenta."""
    porcentaje_sistema: float = Field(0, ge=0, le=100)
    """EX-S01: falla técnica en un intento; el ítem se reintenta."""
    porcentaje_revision: float = Field(0, ge=0, le=100)
    """EX-S02: el ítem queda en revisión manual hasta que se reintente desde el Control Room."""

    @model_validator(mode="after")
    def _coherent(self) -> SimulationSettings:
        if self.segundos_max < self.segundos_min:
            raise ValueError("segundos_max no puede ser menor que segundos_min")
        if self.porcentaje_negocio + self.porcentaje_revision > 100:
            raise ValueError("porcentaje_negocio y porcentaje_revision juntos no pueden pasar de 100")
        return self


class ControlRoomSettings(StrictModel):
    """Agente del Control Room (``python -m rpa0001 agente``).

    La dirección es de cada instalación: va en ``<entorno>.local.toml`` (fuera de git). Vacía = el agente está
    desactivado. El token del robot vive en el Administrador de credenciales (``secrets set CONTROL_ROOM
    --usuario rpa0001``); la variable ``RPA0001_CONTROL_ROOM_TOKEN`` lo reemplaza en desarrollo y pruebas.
    """

    url: str = ""
    """``https://servidor`` del Control Room; ``http://`` solo si está en la misma máquina."""
    credential_target: str = "RPA0001/ControlRoom"
    intervalo_s: float = Field(15, ge=1, le=600)
    lote: int = Field(500, ge=1, le=5000)
    timeout_s: float = Field(20, ge=1, le=300)
    tls_verify: bool = True
    ca_bundle: Path | None = None
    """Archivo .pem con el certificado de la entidad de TI, si Windows no la reconoce."""

    @field_validator("url")
    @classmethod
    def _url(cls, value: str) -> str:
        value = value.strip().rstrip("/")
        if value and not value.lower().startswith(("https://", "http://")):
            raise ValueError("debe empezar con https:// (o http:// si el Control Room está en esta máquina)")
        return value

    @field_validator("credential_target")
    @classmethod
    def _target(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("no puede estar vacío")
        return value.strip()


class Settings(StrictModel):
    environment: Literal["dev", "qa", "prod"]
    paths: PathsSettings = PathsSettings()
    simulacion: SimulationSettings = SimulationSettings()
    control_room: ControlRoomSettings = ControlRoomSettings()

    @property
    def queue_db(self) -> Path:
        """La cola; el agente de escritorio la busca en ``runtime/rpa0001.db``."""
        return self.paths.runtime_dir / "rpa0001.db"

    @property
    def control_db(self) -> Path:
        """Registro de ejecuciones, pausa y diario de comandos del Control Room (aparte de la cola)."""
        return self.paths.runtime_dir / "control.db"

    @property
    def worker_lock(self) -> Path:
        """Candado del trabajo: lo comparten ``ejecutar``, ``procesar`` y los comandos del Control Room."""
        return self.paths.runtime_dir / "trabajo.lock"

    @property
    def backups_dir(self) -> Path:
        """Respaldos de la cola antes de cada comando del Control Room que la cambia."""
        return self.paths.runtime_dir / "respaldos"


_PROJECT_CONFIG = Path(__file__).resolve().parents[2] / "config"


def default_config_dir() -> Path:
    """``RPA_CONFIG_DIR`` o, si no está, la carpeta ``config`` del proyecto (no depende del directorio de trabajo)."""
    configured = os.environ.get("RPA_CONFIG_DIR")
    if configured:
        return Path(configured)
    if _PROJECT_CONFIG.is_dir():
        return _PROJECT_CONFIG
    return Path.cwd() / "config"


def load(env: str | None = None, config_dir: Path | None = None) -> Settings:
    directory = (config_dir or default_config_dir()).resolve()
    name = resolve_env(env)
    settings = load_settings(Settings, config_file(directory, name), overrides=[local_file(directory, name)])
    if settings.environment != name:
        raise ConfigurationError(f"{name}.toml declara environment = {settings.environment!r}")
    base = directory.parent
    paths = PathsSettings(runtime_dir=_absolute(base, settings.paths.runtime_dir),
                          logs_dir=_absolute(base, settings.paths.logs_dir))
    update: dict[str, object] = {"paths": paths}
    bundle = settings.control_room.ca_bundle
    if bundle is not None and not bundle.is_absolute():
        update["control_room"] = settings.control_room.model_copy(update={"ca_bundle": _absolute(base, bundle)})
    return settings.model_copy(update=update)


def _absolute(base: Path, path: Path) -> Path:
    return path if path.is_absolute() else (base / path).resolve()
