"""RPA0001 en el Control Room: qué informa el proceso de sí mismo y cómo se aplican sus comandos.

El agente (``rpa_core.agent``) es genérico; aquí van las piezas de este proceso, con las mismas reglas que
RPA00166 (contrato ``docs/contrato-agente.md`` del repo del Control Room, «Comandos»):

- ``change_status`` («Cambiar estado»): es del Control Room y lo aplica el agente con sus reglas generales
  (``rpa_core.agent.status_change``). Pasar a Pendiente quita la revisión manual y deja los intentos en cero. Es un
  robot de pruebas: no agrega reglas; solo pone el Tag de cada estado.
- Los de antes, para un Control Room anterior: ``retry_item``, solo un ítem en revisión manual (EX-S02): vuelve a
  Pendiente, con los intentos en cero (un dato inválido, EX-N01, nunca se reintenta); ``close_item`` /
  ``close_request``: Pendiente o Procesando → No Completado con EX-M01.
- Sus intentos: ``simulacion.max_intentos`` (3 por omisión), los de una falla técnica antes de quedar No
  Completado; los declara en el latido.

Los manejadores corren con el candado del trabajo tomado y la cola ya respaldada (``CommandExecutor``).

Los plazos de los datos personales (el teléfono ficticio de cada ítem y, en los de la tarea «personales», también el
nombre, el RUT y el correo) los aplica el agente con el ``ControlState``
del ejecutor. Fuera de la cola, este robot solo los tiene en los respaldos de los comandos (los de más de 30 días
los borra el ejecutor al aplicar el próximo comando): no le pasa un gancho de limpieza.
"""

from __future__ import annotations

import logging
import os
from collections.abc import Callable, Mapping
from contextlib import AbstractContextManager
from importlib import metadata
from typing import Any

from rpa0001 import PROCESS_CODE, PROCESS_NAME
from rpa0001.loader import QUEUE_NAME, TAG_PENDING
from rpa0001.settings import Settings
from rpa0001.worker import (
    EX_CONTROL_ROOM,
    EX_DATA,
    EX_REVIEW,
    EX_TECHNICAL,
    MANUAL_REVIEW,
    TAG_DONE,
    TAG_EXCEPTION,
    label,
)
from rpa_core.agent import (
    CHANGE_STATUS,
    CLOSE_ITEM,
    CLOSE_REQUEST,
    NO_CHANGE,
    OK,
    REJECTED,
    RETRY_ITEM,
    Agent,
    Command,
    CommandExecutor,
    ControlRoomClient,
    Outcome,
    ProcessInfo,
    QueueHandler,
    status_change_handler,
)
from rpa_core.central import Adoption, CentralRuns, ControlRoomLogHandler, ControlRoomQueue, Outbox
from rpa_core.errors import ConfigurationError, RpaError
from rpa_core.locks import single_instance
from rpa_core.logs import register_secret
from rpa_core.queue import EXCEPTION, PENDING, WORKING, ItemRecord, QueueReader, StaleItemError, WorkQueue
from rpa_core.runs import ControlState, RunReader
from rpa_core.secrets import CredentialStore, WindowsCredentialStore

log = logging.getLogger(__name__)

PACKAGE = "rpa-pruebas"
TOKEN_ENV = "RPA0001_CONTROL_ROOM_TOKEN"  # noqa: S105 - nombre de la variable, no el token
"""Reemplaza al Administrador de credenciales (desarrollo y pruebas): el token del robot en el Control Room."""
EVENT_RETRY = "REINTENTO_CONTROL_ROOM"
EVENT_CLOSED = "CERRADO_CONTROL_ROOM"
OPEN = (PENDING, WORKING)


TASK_LOAD, TASK_WORK, TASK_PERSONAL = "cargar", "trabajar", "personales"
TASKS = {TASK_LOAD: "Cargar una solicitud ficticia", TASK_WORK: "Trabajar los ítems pendientes",
         TASK_PERSONAL: "Cargar con datos personales: mitad Completado, mitad en excepción"}
"""Las tareas que elige el Control Room en «Ejecutar ahora» y en el calendario (llegan en ``RPA_TAREAS``). Cargar y
trabajar juntas son lo de siempre. «personales» carga una solicitud con datos personales ficticios y la trabaja: la
mitad de sus ítems termina Completado y la otra No Completado (EX-N01)."""

TEXTS: dict[str, Any] = {
    "steps": {"carga": "Cargando la cola ficticia", "trabajo": "Trabajando en los ítems ficticios"},
    "review": "Es un ítem ficticio: cámbielo a Pendiente para que el robot lo vuelva a tomar, o a No Completado.",
    "retry": {
        EX_TECHNICAL: {"confirm": "Revisé el ítem: la falla técnica simulada se puede reintentar.",
                       "note": "Los intentos vuelven a cero."},
        EX_REVIEW: {"confirm": "Revisé el ítem ficticio y se puede reintentar.",
                    "note": "La simulación puede volver a dejarlo en revisión manual."},
    },
    "close_item": ["Es un ítem ficticio: cerrarlo no cambia nada fuera del robot."],
    "close_request": ["Son ítems ficticios: cerrarlos no cambia nada fuera del robot."],
    "stop": ["Es un robot de pruebas: el ítem que estaba trabajando vuelve a Pendiente al partir la próxima"
             " ejecución."],
    "request_meta": {"items": "Ítems cargados"},
    "tasks": TASKS,
}
"""Lo que solo sabe este robot y el Control Room muestra tal cual (contrato, «Textos del robot»). Respeta los largos
del contrato: si no, el Control Room ignora todos los textos."""


def process_info(max_attempts: int = 3) -> ProcessInfo:
    """Lo que declara en el latido: sus textos y sus intentos (``simulacion.max_intentos``)."""
    try:
        version = metadata.version(PACKAGE)
    except metadata.PackageNotFoundError:
        version = "desconocida"
    return ProcessInfo(code=PROCESS_CODE, name=PROCESS_NAME, queue=QUEUE_NAME, version=version, texts=TEXTS,
                       max_attempts=max_attempts)


def manual_review(item: Mapping[str, Any]) -> str | None:
    """Motivo de la revisión manual (EX-S01 o EX-S02) de un ítem Pendiente o Procesando, o ``None``."""
    if item.get("status") not in OPEN:
        return None
    reason = (item.get("progress") or {}).get(MANUAL_REVIEW)
    return str(reason) if reason else None


def control_room_token(
    settings: Settings, *, store_factory: Callable[[], CredentialStore] = WindowsCredentialStore
) -> str:
    """El token del robot: la variable ``RPA0001_CONTROL_ROOM_TOKEN`` o el Administrador de credenciales."""
    token = os.environ.get(TOKEN_ENV, "").strip()
    if token:
        register_secret(token)
        return token
    target = settings.control_room.credential_target
    try:
        token = store_factory().get(target).password
    except RpaError as error:
        raise ConfigurationError(
            "Falta el token del agente para el Control Room",
            detail=f"guárdelo con: python -m rpa0001 secrets set CONTROL_ROOM --usuario rpa0001 ({error})",
        ) from error
    if not token.strip():
        raise ConfigurationError(f"La credencial {target} no tiene token")
    register_secret(token.strip())
    return token.strip()


def _target(command: Command, key: str) -> str | None:
    value = command.target.get(key)
    return value if isinstance(value, str) and value.strip() else None


def retry_item(command: Command, queue: WorkQueue) -> Outcome:
    """Un ítem en revisión manual vuelve a Pendiente con los intentos en cero."""
    uid = _target(command, "item_uid")
    if uid is None:
        return Outcome(REJECTED, "Falta el ítem a reintentar (target.item_uid)")
    item = queue.item(uid)
    if item is None:
        return Outcome(REJECTED, f"No existe el ítem {uid} en la cola")
    if item.status not in OPEN:
        if item.status == EXCEPTION and item.exception_code == EX_DATA:
            return Outcome(REJECTED, f"La {label(item)} tiene un dato inválido ({EX_DATA}): no se reintenta")
        return Outcome(REJECTED, f"La {label(item)} ya terminó ({item.status}): solo se reintentan ítems en "
                                 "revisión manual")
    review = item.progress.get(MANUAL_REVIEW)
    if not review:
        return Outcome(REJECTED, f"La {label(item)} no está en revisión manual: el robot la toma solo en la próxima "
                                 "ejecución")
    try:
        queue.update_item(uid, event=EVENT_RETRY, actor=command.actor, status=PENDING, tag=TAG_PENDING,
                          progress={MANUAL_REVIEW: None}, reset_attempts=True, expect_progress={MANUAL_REVIEW: review},
                          detail=f"Reintento pedido desde el Control Room por {command.requested_by}: {command.reason}")
    except StaleItemError:
        return Outcome(REJECTED, f"La {label(item)} cambió mientras se aplicaba el comando; revísela de nuevo")
    return Outcome(OK, f"La {label(item)} quedó Pendiente: el robot la toma en la próxima ejecución")


def close_item(command: Command, queue: WorkQueue) -> Outcome:
    """Un ítem Pendiente o Procesando pasa a No Completado con EX-M01."""
    uid = _target(command, "item_uid")
    if uid is None:
        return Outcome(REJECTED, "Falta el ítem a cerrar (target.item_uid)")
    item = queue.item(uid)
    if item is None:
        return Outcome(REJECTED, f"No existe el ítem {uid} en la cola")
    if item.status not in OPEN:
        if item.status == EXCEPTION and item.exception_code == EX_CONTROL_ROOM:
            return Outcome(NO_CHANGE, f"La {label(item)} ya estaba cerrada ({EX_CONTROL_ROOM})")
        return Outcome(REJECTED, f"La {label(item)} ya terminó ({item.status}): solo se cierran ítems Pendiente o "
                                 "Procesando")
    if not _close(queue, command, [uid]):
        return Outcome(REJECTED, f"La {label(item)} cambió mientras se aplicaba el comando; revísela de nuevo")
    return Outcome(OK, f"La {label(item)} quedó No Completado ({EX_CONTROL_ROOM})")


def close_request(command: Command, queue: WorkQueue) -> Outcome:
    """Todos los Pendiente y Procesando de la solicitud pasan a No Completado con EX-M01, en una transacción."""
    request_id = _target(command, "request_id")
    if request_id is None:
        return Outcome(REJECTED, "Falta la solicitud a cerrar (target.request_id)")
    request = queue.request(request_id)
    if request is None:
        return Outcome(REJECTED, f"No existe la solicitud {request_id} en la cola")
    uids = [item.item_uid for item in queue.items(request_id=request_id) if item.status in OPEN]
    if not uids:
        return Outcome(NO_CHANGE, f"La solicitud {request.request_ref} no tiene ítems Pendiente ni Procesando")
    changed = _close(queue, command, uids)
    if not changed:
        return Outcome(REJECTED, f"Los ítems de {request.request_ref} cambiaron mientras se aplicaba el comando")
    return Outcome(OK, f"{len(changed)} ítem(s) de {request.request_ref} quedaron No Completado ({EX_CONTROL_ROOM})")


def _close(queue: WorkQueue, command: Command, uids: list[str]) -> list[ItemRecord]:
    reason = command.reason or "sin motivo"
    return queue.update_items(
        uids, event=EVENT_CLOSED, actor=command.actor, status=EXCEPTION, tag=TAG_EXCEPTION,
        exception_code=EX_CONTROL_ROOM, exception_detail=f"{EX_CONTROL_ROOM}: Cerrado desde el Control Room: {reason}",
        detail=f"Cerrado desde el Control Room por {command.requested_by}: {reason}", only_statuses=OPEN,
    )


def queue_handlers() -> dict[str, QueueHandler]:
    change_status = status_change_handler(  # las reglas son las del Control Room: este robot solo pone sus Tags
        manual_review=manual_review,
        tags={"Pendiente": TAG_PENDING, "Completado con observaciones": TAG_DONE, "No Completado": TAG_EXCEPTION})
    return {CHANGE_STATUS: change_status, RETRY_ITEM: retry_item, CLOSE_ITEM: close_item,
            CLOSE_REQUEST: close_request}


def build_executor(
    settings: Settings, *, lock: Callable[..., AbstractContextManager[None]] = single_instance
) -> CommandExecutor:
    """El ejecutor de comandos: pausa en control.db y cambios a la cola con candado, respaldo y una transacción. Con la
    cola en el Control Room, el agente le quita control.db (no se vuelve a crear) y le da la cola del Control Room."""
    return CommandExecutor(
        # control.db solo mientras el robot tiene su cola local (la copia); después del paso no se vuelve a crear
        ControlState(settings.control_db) if settings.control_db.is_file() or settings.queue_db.is_file() else None,
        queue_db=settings.queue_db,
        queue_name=QUEUE_NAME,
        lock_path=settings.worker_lock,
        backups_dir=settings.backups_dir,
        handlers=queue_handlers(),
        lock=lock,
    )


def client_for(settings: Settings, token: str) -> ControlRoomClient:
    control = settings.control_room
    if not control.url:
        raise ConfigurationError("Falta control_room.url: el robot no tiene a qué Control Room hablarle")
    return ControlRoomClient(control.url, token, timeout_s=control.timeout_s, tls_verify=control.tls_verify,
                             ca_bundle=control.ca_bundle)


def queue_for_commands(client: ControlRoomClient, outbox: Outbox) -> Callable[[str, str], ControlRoomQueue]:
    """La cola del Control Room para aplicar un comando, con claves fijas sacadas de su ``command_id``."""
    def make(actor: str, command_id: str) -> ControlRoomQueue:
        queue = ControlRoomQueue(client, QUEUE_NAME, outbox=outbox, actor=actor)
        queue.key_seed = command_id
        return queue
    return make


def build_agent(settings: Settings, token: str) -> Agent:
    """El agente 2.0: pasa la cola al Control Room la primera vez y desde ahí solo manda el latido y aplica los
    comandos (mientras el Control Room no conozca la cola central, manda la copia como antes)."""
    control = settings.control_room
    client = client_for(settings, token)
    agent = Agent(
        client,
        QueueReader(settings.queue_db, QUEUE_NAME),
        RunReader(settings.control_db),
        process_info(settings.simulacion.max_intentos),
        manual_review=manual_review,
        interval_s=control.intervalo_s,
        batch=control.lote,
        executor=build_executor(settings),
        central_queue=queue_for_commands(client, Outbox(settings.paths.runtime_dir / "buzon-agente.db", client)),
    )
    agent.adoption = Adoption(client=client, queue_db=settings.queue_db, queue_name=QUEUE_NAME,
                              control_db=settings.control_db, lock_path=settings.worker_lock,
                              sync=agent.copy_cycle)
    return agent


class Center:
    """Lo que necesita una ejecución con la cola en el Control Room: el cliente, el buzón, las ejecuciones y el
    registro técnico que se manda al Control Room."""

    def __init__(self, settings: Settings, token: str, component: str) -> None:
        self.client = client_for(settings, token)
        self.outbox = Outbox(settings.paths.runtime_dir / "buzon.db", self.client)
        self.runs = CentralRuns(self.outbox)
        self.log_handler = ControlRoomLogHandler(self.client, component)
        logging.getLogger().addHandler(self.log_handler)

    def queue(self, actor: str, run_id: str | None = None) -> ControlRoomQueue:
        return ControlRoomQueue(self.client, QUEUE_NAME, outbox=self.outbox, actor=actor, run_id=run_id)

    def close(self) -> None:
        logging.getLogger().removeHandler(self.log_handler)
        self.log_handler.close()
