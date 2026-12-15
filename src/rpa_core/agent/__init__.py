"""Agente del Control Room, reutilizable por cualquier proceso hecho sobre ``rpa_core``.

Un proceso lo arma con su cola (``QueueReader``), su registro de ejecuciones (``RunReader``), lo que
informa de sí mismo (``ProcessInfo``) y, si tiene revisión manual, cómo detectarla (``manual_review``).
Para atender los comandos del Control Room (pausar, reanudar y cambios a la cola) le entrega un
``CommandExecutor`` con sus manejadores de cola (``QueueHandler``). Con el ``ControlState`` del ejecutor (o
``control``), el agente aplica además los plazos de los datos personales en la cola; si el proceso guarda datos
personales fuera de ella, le entrega un gancho para limpiarlos (``on_personal_data_retention``).
El contrato con el Control Room está en ``docs/contrato-agente.md`` del repositorio del Control Room.
"""

from rpa_core.agent.client import (
    ControlRoomAuthError,
    ControlRoomClient,
    ControlRoomError,
    ControlRoomUnavailableError,
    PayloadRejectedError,
    PayloadTooLargeError,
    WatermarkConflictError,
    check_url,
)
from rpa_core.agent.commands import (
    CLOSE_ITEM,
    CLOSE_REQUEST,
    ERROR,
    NO_CHANGE,
    OK,
    PAUSE,
    REJECTED,
    RESUME,
    RETRY_ITEM,
    WAITING,
    Command,
    CommandExecutor,
    Outcome,
    QueueHandler,
)
from rpa_core.agent.payloads import ManualReview
from rpa_core.agent.service import (
    AGENT_VERSION,
    Agent,
    CycleResult,
    PersonalDataHook,
    ProcessInfo,
    backoff_delay,
)

__all__ = [
    "AGENT_VERSION",
    "CLOSE_ITEM",
    "CLOSE_REQUEST",
    "ERROR",
    "NO_CHANGE",
    "OK",
    "PAUSE",
    "REJECTED",
    "RESUME",
    "RETRY_ITEM",
    "WAITING",
    "Agent",
    "Command",
    "CommandExecutor",
    "ControlRoomAuthError",
    "ControlRoomClient",
    "ControlRoomError",
    "ControlRoomUnavailableError",
    "CycleResult",
    "ManualReview",
    "Outcome",
    "PayloadRejectedError",
    "PayloadTooLargeError",
    "PersonalDataHook",
    "ProcessInfo",
    "QueueHandler",
    "WatermarkConflictError",
    "backoff_delay",
    "check_url",
]
