"""La cola en el Control Room (ADR 0003 del Control Room): el robot carga, toma, cambia y termina sus ítems allá.

- ``ControlRoomQueue``: la cola, con las mismas funciones que ``rpa_core.queue.WorkQueue``.
- ``Outbox``: el buzón de envíos, lo único que queda en la máquina (vacío salvo cuando el Control Room no responde).
- ``CentralRuns``: las ejecuciones, con su aviso de cada minuto.
- ``ControlRoomLogHandler``: el registro técnico, también en el Control Room.
- ``Adoption``: el paso de la cola al Control Room, que hace el agente una sola vez.
- ``queue_left_here``: por qué no se puede trabajar, si después del paso quedó otra cola en la máquina.
"""

from rpa_core.central.adopt import Adoption, queue_left_here
from rpa_core.central.errors import (
    ItemTakenError,
    NotCentralError,
    QueuedWriteError,
    RobotPausedError,
    RunBusyError,
    RunEndedError,
    SentLaterError,
)
from rpa_core.central.logs import ControlRoomLogHandler
from rpa_core.central.outbox import Outbox
from rpa_core.central.queue import ControlRoomQueue
from rpa_core.central.runs import CentralRuns

__all__ = [
    "Adoption",
    "CentralRuns",
    "ControlRoomLogHandler",
    "ControlRoomQueue",
    "ItemTakenError",
    "NotCentralError",
    "Outbox",
    "QueuedWriteError",
    "RobotPausedError",
    "RunBusyError",
    "RunEndedError",
    "SentLaterError",
    "queue_left_here",
]
