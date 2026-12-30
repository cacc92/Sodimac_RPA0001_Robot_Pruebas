"""Errores de la cola en el Control Room: cada respuesta del contrato que el robot tiene que distinguir."""

from __future__ import annotations

from typing import Any

from rpa_core.agent.client import ControlRoomUnavailableError
from rpa_core.errors import EXPCLASS01, ConfigurationError, SystemException


class QueuedWriteError(ControlRoomUnavailableError):
    """El Control Room no respondió: el cambio quedó en el buzón de envíos y sale apenas responda, una sola vez. El
    robot no debe seguir trabajando como si se hubiera aplicado."""

    code = "CONTROL_ROOM_BUZON"

    def __init__(self, message: str, *, detail: str | None = None, filed: bool = True) -> None:
        super().__init__(message, detail=detail)
        self.filed = filed
        """Si quedó en el archivo del buzón. Si el archivo falló, está solo en memoria: se pierde si el equipo se apaga,
        así que no sirve de marca antes de un paso que no se puede repetir."""


class SentLaterError(QueuedWriteError):
    """No es una falla: el aviso quedó en el buzón y lo entrega otro hilo, sin que nadie espere su respuesta
    (``ControlRoomQueue.without_waiting``)."""

    code = "CONTROL_ROOM_AVISO"


class NotCentralError(ConfigurationError):
    """La cola de este robot todavía vive en su máquina: el agente tiene que pasarla al Control Room."""

    code = "COLA_EN_EL_ROBOT"


class RobotPausedError(SystemException):
    """El robot está en pausa en el Control Room: no empieza ni toma ítems hasta que lo reanuden."""

    code = "ROBOT_EN_PAUSA"
    retryable = False

    def __init__(self, message: str, *, pause: dict[str, Any] | None = None, detail: str | None = None) -> None:
        super().__init__(message, detail=detail)
        self.pause = pause or {}


class RunBusyError(SystemException):
    """El robot ya tiene otra ejecución en curso (una a la vez, en cualquiera de sus máquinas)."""

    code = "EJECUCION_EN_CURSO"
    expclass = EXPCLASS01
    retryable = False

    def __init__(self, message: str, *, run: dict[str, Any] | None = None, detail: str | None = None) -> None:
        super().__init__(message, detail=detail)
        self.run = run or {}


class RunEndedError(SystemException):
    """El Control Room ya dio por terminada esta ejecución (se detuvo o dejó de avisar): no debe seguir."""

    code = "EJECUCION_TERMINADA"
    retryable = False


class ItemTakenError(SystemException):
    """Otra ejecución tiene tomado el ítem: no se cambió nada."""

    code = "ITEM_TOMADO"
    retryable = False

    def __init__(self, message: str, *, item: dict[str, Any] | None = None, detail: str | None = None) -> None:
        super().__init__(message, detail=detail)
        self.item = item or {}
