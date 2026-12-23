"""Configuración de RPA0001 (agente 3.0.0; ADR 0005 del Control Room).

El robot no lee archivos de configuración. Lo necesario para hablar con el Control Room llega del agente de escritorio
al partir (``rpa_core.bootstrap``) y sus variables viven en el Control Room (``DECLARATION``): las pide al partir y,
si el Control Room no tiene un valor, usa el de su código. Las carpetas de trabajo (``runtime`` y ``logs``) son las de
la carpeta donde lo inicia el agente de escritorio, la del robot.

Hasta la 2.x estos valores venían de ``config/<entorno>.toml`` (tabla ``[simulacion]``): cada variable dice de dónde,
para «Pasar la configuración al Control Room» del agente de escritorio.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from pydantic import Field, ValidationError, model_validator

from rpa_core.bootstrap import Bootstrap, Credential
from rpa_core.config import StrictModel
from rpa_core.errors import ConfigurationError
from rpa_core.settings import Declaration, Secret, Variable, credentials_for

CONTROL_ROOM_INTERVAL_S = 15.0
"""Cada cuánto manda el agente su latido: sin latido por 60 s, el Control Room muestra el robot «sin conexión»."""
CONTROL_ROOM_BATCH = 500
CONTROL_ROOM_TIMEOUT_S = 20.0
FICTITIOUS_ACCOUNT = "SISTEMA_FICTICIO"
"""La cuenta del sistema ficticio: el robot solo comprueba que llega (nunca se conecta a un sistema real)."""


def _origin(key: str) -> str:
    return f"toml:config/{{entorno}}.toml:simulacion.{key}"


DECLARATION = Declaration(
    variables=(
        Variable("ITEMS_POR_CARGA", "Ítems de cada solicitud ficticia", "numero", default=10,
                 origin=_origin("items_por_carga")),
        Variable("CARGAR_AL_EJECUTAR", "Si «ejecutar» carga una solicitud nueva antes de trabajar", "si_no",
                 default=True, origin=_origin("cargar_al_ejecutar")),
        Variable("SEGUNDOS_MIN", "Lo mínimo que trabaja en cada ítem, en segundos", "numero", default=1.0,
                 origin=_origin("segundos_min")),
        Variable("SEGUNDOS_MAX", "Lo máximo que trabaja en cada ítem, en segundos", "numero", default=3.0,
                 origin=_origin("segundos_max")),
        Variable("MAX_INTENTOS", "Intentos ante una falla técnica antes de dejar el ítem No Completado", "numero",
                 default=3, origin=_origin("max_intentos")),
        Variable("PORCENTAJE_NEGOCIO", "Ítems con dato inválido (EX-N01), en porcentaje", "numero", default=0,
                 origin=_origin("porcentaje_negocio")),
        Variable("PORCENTAJE_SISTEMA", "Intentos con falla técnica (EX-S01), en porcentaje", "numero", default=0,
                 origin=_origin("porcentaje_sistema")),
        Variable("PORCENTAJE_REVISION", "Ítems que quedan en revisión manual (EX-S02), en porcentaje", "numero",
                 default=0, origin=_origin("porcentaje_revision")),
    ),
    credentials=(
        Secret(FICTITIOUS_ACCOUNT, "Cuenta del sistema ficticio: el robot solo comprueba que llega", required=False),
    ),
)
"""Lo que este robot necesita de su configuración: sus variables y su cuenta ficticia, sin valores."""
SIMULATION_FIELDS = {
    "ITEMS_POR_CARGA": "items_por_carga", "CARGAR_AL_EJECUTAR": "cargar_al_ejecutar", "SEGUNDOS_MIN": "segundos_min",
    "SEGUNDOS_MAX": "segundos_max", "MAX_INTENTOS": "max_intentos", "PORCENTAJE_NEGOCIO": "porcentaje_negocio",
    "PORCENTAJE_SISTEMA": "porcentaje_sistema", "PORCENTAJE_REVISION": "porcentaje_revision",
}


class PathsSettings(StrictModel):
    runtime_dir: Path
    """El buzón de envíos, el candado y los respaldos de los comandos."""
    logs_dir: Path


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
            raise ValueError("SEGUNDOS_MAX no puede ser menor que SEGUNDOS_MIN")
        if self.porcentaje_negocio + self.porcentaje_revision > 100:
            raise ValueError("PORCENTAJE_NEGOCIO y PORCENTAJE_REVISION juntos no pueden pasar de 100")
        return self


class ControlRoomSettings(StrictModel):
    """La conexión con el Control Room: llega del agente de escritorio en la línea de arranque."""

    url: str
    token: str = Field(repr=False)
    ca_bundle: Path | None = None
    """Archivo .pem con el certificado de la entidad de TI, si la máquina lo necesita."""
    intervalo_s: float = CONTROL_ROOM_INTERVAL_S
    lote: int = CONTROL_ROOM_BATCH
    timeout_s: float = CONTROL_ROOM_TIMEOUT_S
    tls_verify: bool = True


@dataclass(frozen=True)
class Settings:
    control_room: ControlRoomSettings
    simulacion: SimulationSettings
    paths: PathsSettings
    origin: str | None = None
    """Quién pidió la ejecución (lo dice el agente de escritorio)."""
    tasks: tuple[str, ...] | None = None
    """Las tareas que eligió el Control Room (``None``: no eligió)."""
    credentials: Mapping[str, Credential] = field(default_factory=dict, repr=False)

    @property
    def queue_db(self) -> Path:
        """La cola de antes de pasar al Control Room (solo la lee el paso de la cola)."""
        return self.paths.runtime_dir / "rpa0001.db"

    @property
    def control_db(self) -> Path:
        """Registro de ejecuciones, pausa y diario de comandos de antes de pasar al Control Room."""
        return self.paths.runtime_dir / "control.db"

    @property
    def worker_lock(self) -> Path:
        """Candado del trabajo: lo comparten ``ejecutar``, ``procesar`` y los comandos del Control Room."""
        return self.paths.runtime_dir / "trabajo.lock"

    @property
    def backups_dir(self) -> Path:
        """Respaldos de la cola antes de cada comando del Control Room que la cambia."""
        return self.paths.runtime_dir / "respaldos"


def connection(start: Bootstrap) -> ControlRoomSettings:
    return ControlRoomSettings(url=start.url, token=start.token,
                               ca_bundle=Path(start.ca_bundle) if start.ca_bundle else None)


def simulation_from(values: Mapping[str, Any]) -> SimulationSettings:
    """La simulación con las variables del Control Room (las que no llegaron quedan con su valor del código)."""
    data = {field_name: values[name] for name, field_name in SIMULATION_FIELDS.items() if name in values}
    try:
        return SimulationSettings.model_validate(data)
    except ValidationError as error:
        raise ConfigurationError("Las variables de la simulación no son válidas: revíselas en «Variables» del robot",
                                 detail=str(error)) from None


def defaults() -> dict[str, Any]:
    """Los valores del código de cada variable, por si el Control Room no responde (solo el agente los usa)."""
    return {item.name: item.default for item in DECLARATION.variables if item.default is not None}


def load(start: Bootstrap, fetch: Callable[[ControlRoomSettings], Mapping[str, Any]], *,
         base: Path | None = None) -> Settings:
    """La configuración de esta ejecución: la conexión del arranque, las variables que trae ``fetch`` (las pide al
    Control Room, ``rpa_core.settings.load_variables``) y las credenciales del arranque."""
    control = connection(start)
    folder = (base or Path.cwd()).resolve()
    return Settings(control_room=control, simulacion=simulation_from(fetch(control)),
                    paths=PathsSettings(runtime_dir=folder / "runtime", logs_dir=folder / "logs"),
                    origin=start.origin, tasks=start.tasks, credentials=credentials_for(start, DECLARATION))
