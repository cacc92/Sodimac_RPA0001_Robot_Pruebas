"""La cola del robot en el Control Room, con las mismas funciones que ``rpa_core.queue.WorkQueue``.

El código de cada proceso usa ``ControlRoomQueue`` igual que antes usaba ``WorkQueue``: ``add_request``, ``items``,
``item``, ``update_item``, ``update_items``, ``history``, ``counts``, ``update_request``, ``add_event``… con los mismos
errores (``StaleItemError``, ``DuplicateRequestError``). Además:

- ``take_next`` toma el siguiente Pendiente con préstamo para la ejecución en curso (``run_id``): dos ejecuciones nunca
  reciben el mismo, y ``give_back`` lo devuelve sin trabajarlo.
- Los cambios que ya ocurrieron pasan por el buzón (``Outbox.write``): si el Control Room no responde, quedan guardados
  y salen después, y el robot recibe ``QueuedWriteError``. Con ``durable=False`` (la marca antes de un clic
  irreversible) no pasan por el buzón: o el Control Room responde ahora, o no hubo cambio.
- ``without_waiting`` da la misma cola para solo avisar: el robot sigue de inmediato, sin esperar al Control Room ni
  cortarse por lo que responda.
- ``key_seed`` da claves fijas a las escrituras (``<seed>:1``, ``<seed>:2``…): el agente lo usa con el ``command_id``
  de «Cambiar estado», así un comando repetido no se aplica dos veces.
- Los plazos de los datos personales los aplica el Control Room: ``apply_personal_data_retention`` no hace nada.
"""

from __future__ import annotations

import copy
import itertools
import json
import re
import uuid
from collections.abc import Callable, Collection, Mapping, Sequence
from datetime import datetime
from typing import Any, NoReturn
from urllib.parse import quote, urlencode

from rpa_core.agent.client import ControlRoomAnswerError, ControlRoomClient
from rpa_core.agent.payloads import KEY_MAX, PROGRESS_MAX, cut, fit
from rpa_core.central.errors import (
    ItemTakenError,
    NotCentralError,
    QueuedWriteError,
    RobotPausedError,
    RunBusyError,
    RunEndedError,
    SentLaterError,
)
from rpa_core.central.outbox import Outbox
from rpa_core.errors import ConfigurationError
from rpa_core.queue.work_queue import (
    STATUSES,
    ClosedItemError,
    DuplicateRequestError,
    ItemRecord,
    NewItem,
    RequestRecord,
    RetentionResult,
    StaleItemError,
)
from rpa_core.timeutil import Clock, SystemClock, to_iso

ITEMS_PAGE = 1000
CHANGES_MAX = 1000
LOAD_BYTES = 4 * 1024 * 1024
"""Una carga más grande va en partes (el Control Room acepta hasta 5 MB por pedido)."""
LOAD_ITEMS = 5000
_TEXTS = ("detail", "exception_detail", "observation_detail")
_IDENTIFIER = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,63}")
"""Un identificador como lo acepta el Control Room (hasta 64 caracteres)."""


def raise_answer(error: ControlRoomAnswerError, request: Callable[[dict[str, Any]], RequestRecord] | None = None,
                 ) -> NoReturn:
    """Traduce una respuesta del contrato a los errores de ``rpa_core``."""
    answer, detail = error.answer, error.detail
    if error.error == "item_cambiado":
        raise StaleItemError("El ítem cambió mientras se trabajaba", detail=detail) from error
    if error.error == "item_tomado":
        raise ItemTakenError("Otra ejecución tiene tomado el ítem", item=answer.get("item"), detail=detail) from error
    if error.error == "solicitud_repetida" and request is not None and isinstance(answer.get("request"), dict):
        raise DuplicateRequestError(request(answer["request"])) from error
    if error.error == "robot_en_pausa":
        raise RobotPausedError("El robot está en pausa en el Control Room", pause=answer.get("pause"),
                               detail=detail) from error
    if error.error == "ejecucion_terminada":
        raise RunEndedError("El Control Room ya dio por terminada esta ejecución", detail=detail) from error
    if error.error == "ejecucion_en_curso":
        raise RunBusyError("El robot ya tiene otra ejecución en curso", run=answer.get("run"), detail=detail) from error
    if error.error == "cola_en_el_robot":
        raise NotCentralError("La cola de este robot todavía vive en su máquina", detail=detail) from error
    raise ConfigurationError(f"El Control Room rechazó el cambio ({error.error})", detail=detail) from error


class ControlRoomQueue:
    """La cola ``queue_name`` del robot, en el Control Room."""

    def __init__(self, client: ControlRoomClient, queue_name: str, *, outbox: Outbox, clock: Clock | None = None,
                 actor: str = "LOADER", run_id: str | None = None) -> None:
        if not queue_name.strip():
            raise ConfigurationError("La cola necesita un nombre")
        self.client = client
        self.queue_name = queue_name
        self.outbox = outbox
        self.actor = actor
        self.run_id = run_id
        """La ejecución en curso: los ítems que toma o deja Procesando quedan prestados a ella."""
        self.key_seed: str | None = None
        self._keys = itertools.count(1)
        """Cuenta las claves fijas. La comparte ``without_waiting``: dos cambios nunca llevan la misma."""
        self._clock = clock or SystemClock()
        self._waits = True
        self._only_if: dict[str, Any] = {}

    def without_waiting(self) -> ControlRoomQueue:
        """Esta cola, para avisar de lo que ya ocurrió sin esperar al Control Room: cada cambio queda en el buzón, lo
        entrega otro hilo en orden y siempre levanta ``SentLaterError`` (no hay respuesta que devolver). Leer, tomar un
        ítem y ``durable=False`` siguen esperando su respuesta; leer no insiste si el Control Room se queda callado."""
        other = copy.copy(self)
        other._waits = False
        return other

    def only_if(self, progress: Mapping[str, Any]) -> ControlRoomQueue:
        """Esta cola, con una condición para todos sus cambios a ítems: valen solo mientras el avance del ítem tenga
        esos valores. Así, un aviso que sale tarde del buzón no cambia un ítem que ya es de otra máquina o que una
        persona ya resolvió: el Control Room lo rechaza (``item_cambiado``)."""
        other = copy.copy(self)
        other._only_if = {**self._only_if, **progress}
        return other

    # --- envío ---------------------------------------------------------------------------------------------------

    def _key(self) -> str | None:
        return None if self.key_seed is None else f"{self.key_seed}:{next(self._keys)}"

    def _write(self, method: str, resource: str, body: dict[str, Any] | None = None, *,
               durable: bool = True) -> dict[str, Any]:
        if durable and not self._waits:
            self.outbox.later(method, resource, body, key=self._key())
            raise SentLaterError("El aviso quedó en el buzón y sale sin que el robot lo espere")
        try:
            if durable:
                return self.outbox.write(method, resource, body, key=self._key())
            return self.outbox.send_now(method, resource, body, key=self._key(), wait=True)
        except ControlRoomAnswerError as error:
            raise_answer(error, self._request)

    def _read(self, resource: str, **query: Any) -> dict[str, Any]:
        wanted = {name: value for name, value in query.items() if value is not None}
        path = f"{resource}?{urlencode(wanted)}" if wanted else resource
        try:
            return self.outbox.send_now("GET", path, patient=self._waits)
        except ControlRoomAnswerError as error:
            if error.status == 404:
                return {}
            raise_answer(error, self._request)

    # --- solicitudes ---------------------------------------------------------------------------------------------

    def add_request(self, *, source: str, source_name: str, content_sha256: str, items: Sequence[NewItem],
                    original_path: str | None = None, status: str = "ENCOLADA", detail: str | None = None,
                    meta: Mapping[str, Any] | None = None, reject_duplicate: bool = False,
                    request_id: str | None = None) -> RequestRecord:
        """Registra la solicitud con todos sus ítems, como ``WorkQueue.add_request``. ``original_path`` se ignora: las
        carpetas de la máquina no viajan (el archivo se sube aparte, si el proceso lo necesita en el Control Room).

        ``request_id`` lo puede fijar el proceso: así sabe los ``item_uid`` (``<request_id>:<fila>``) aunque el Control
        Room no responda y la solicitud quede en el buzón (``QueuedWriteError``), y sigue anotando sus ítems. Una carga
        en partes queda entera en el buzón, en orden."""
        for item in items:
            if item.status not in STATUSES:
                raise ConfigurationError(f"Estatus de ítem inválido: {item.status!r}")
        if request_id is None:
            request_id = f"R{uuid.uuid4().hex[:16]}"
        elif not _IDENTIFIER.fullmatch(request_id):
            raise ConfigurationError(f"Identificador de solicitud inválido: {request_id!r}")
        head = {"request_id": request_id, "source": source, "source_name": source_name,
                "content_sha256": content_sha256, "received_at": to_iso(self._clock.now()), "status": status,
                "detail": detail, "meta": dict(meta or {}), "reject_duplicate": reject_duplicate,
                "actor": self.actor}
        parts = _parts([_new_item(item) for item in items], LOAD_ITEMS)
        if len(parts) <= 1:
            answer = self._write("POST", "queue/requests", {**head, "items": parts[0] if parts else []})
            return self._request(answer["request"])
        writes = _Writes(self)
        writes.send("POST", "queue/requests", {**head, "items": parts[0], "loading": True})
        for part in parts[1:]:
            writes.send("POST", f"queue/requests/{quote(request_id, safe='')}/items",
                        {"items": part, "actor": self.actor})
        answer = writes.send("POST", f"queue/requests/{quote(request_id, safe='')}/confirm", needed=True)
        if answer is None:  # si la confirmación salió, todo lo anterior ya había llegado antes que ella
            raise writes.queued or QueuedWriteError("La carga quedó en el buzón")
        return self._request(answer["request"])

    def request(self, request_id: str) -> RequestRecord | None:
        answer = self._read(f"queue/requests/{quote(request_id, safe='')}")
        return self._request(answer["request"]) if answer.get("request") else None

    def update_request(self, request_id: str, *, status: str | None = None, detail: str | None = None,
                       meta: Mapping[str, Any] | None = None) -> RequestRecord:
        """Cambia estado, detalle o metadatos (se combinan con los que tenía) de una solicitud."""
        answer = self._write("PATCH", f"queue/requests/{quote(request_id, safe='')}",
                             {"status": status, "detail": detail, "meta": dict(meta) if meta is not None else None})
        return self._request(answer["request"])

    def request_by_ref(self, request_ref: str) -> RequestRecord | None:
        found = self._read("queue/requests", ref=request_ref, limit=1).get("requests") or []
        return self._request(found[0]) if found else None

    def find_requests_by_hash(self, content_sha256: str) -> list[RequestRecord]:
        found = self._read("queue/requests", sha256=content_sha256, limit=1000).get("requests") or []
        return [self._request(row) for row in found]

    def requests(self, limit: int = 20) -> list[RequestRecord]:
        found = self._read("queue/requests", limit=max(1, min(limit, 1000))).get("requests") or []
        return [self._request(row) for row in found]

    # --- ítems ---------------------------------------------------------------------------------------------------

    def items(self, *, request_id: str | None = None, status: str | None = None,
              key: str | None = None) -> list[ItemRecord]:
        """Los ítems en el orden en que entraron (todas las páginas)."""
        key = key[:KEY_MAX] if key else key  # como quedó guardada
        found: list[ItemRecord] = []
        after = 0
        while True:
            page = self._read("queue/items", request_id=request_id, status=status, key=key, after_id=after,
                              limit=ITEMS_PAGE)
            found.extend(self._item(row) for row in page.get("items") or [])
            after = page.get("next_after_id") or 0
            if not after:
                return found

    def item(self, item_uid: str) -> ItemRecord | None:
        answer = self._read(f"queue/items/{quote(item_uid, safe='')}")
        return self._item(answer["item"]) if answer.get("item") else None

    def take_next(self, *, request_id: str | None = None, item_uids: Sequence[str] | None = None,
                  skip_manual_review: bool = True, event: str | None = None, detail: str | None = None,
                  actor: str | None = None) -> ItemRecord | None:
        """Toma el siguiente Pendiente (de toda la cola, de la solicitud ``request_id`` o solo entre ``item_uids``, los
        que eligió el proceso) con préstamo para la ejecución en curso (``run_id``), o ``None`` si no queda. Con
        ``skip_manual_review=False`` también entrega los que esperan revisión manual (una fila que pidió una persona).
        Con el robot en pausa, ``RobotPausedError``; si la ejecución ya terminó para el Control Room,
        ``RunEndedError``. Si el Control Room no responde, lo espera un par de minutos antes de
        ``ControlRoomUnavailableError``, que detiene la ejecución."""
        if not self.run_id:
            raise ConfigurationError("Para tomar ítems hace falta una ejecución en curso")
        body: dict[str, Any] = {"run_id": self.run_id, "request_id": request_id, "event": event, "detail": detail,
                                "actor": actor or self.actor, "skip_manual_review": skip_manual_review}
        if item_uids is not None:
            body["item_uids"] = list(item_uids)
        answer = self._write("POST", "queue/items/take", body, durable=False)
        return self._item(answer["item"]) if answer.get("item") else None

    def give_back(self, item_uid: str, *, detail: str | None = None, actor: str | None = None) -> ItemRecord:
        """Devuelve sin trabajarlo un ítem que tomó esta ejecución (vuelve a Pendiente, sin el intento)."""
        answer = self._write("POST", "queue/items/give-back", {"run_id": self.run_id, "item_uid": item_uid,
                                                               "detail": detail, "actor": actor or self.actor})
        return self._item(answer["item"])

    def add_event(self, item_uid: str, event: str, detail: str | None = None, *, actor: str | None = None) -> None:
        self._write("POST", "queue/items/event", {"item_uid": item_uid, "event": event, "detail": detail,
                                                  "actor": actor or self.actor})

    def update_item(self, item_uid: str, *, event: str, detail: str | None = None, status: str | None = None,
                    tag: str | None = None, progress: Mapping[str, Any] | None = None,
                    exception_code: str | None = None, exception_detail: str | None = None,
                    actor: str | None = None, expect_progress: Mapping[str, Any] | None = None,
                    add_attempt: bool = False, reset_attempts: bool = False, observation_code: str | None = None,
                    observation_detail: str | None = None, clear_codes: bool = False,
                    personal: Mapping[str, str] | None = None, full_data: Mapping[str, Any] | None = None,
                    only_statuses: Collection[str] | None = None, durable: bool = True) -> ItemRecord:
        """Como ``WorkQueue.update_item``. Con ``durable=False`` no pasa por el buzón (una marca antes de un clic
        irreversible: si el Control Room no responde en un par de minutos, no cambió nada y
        ``ControlRoomUnavailableError``)."""
        change = _change(item_uid, event=event, detail=detail, status=status, tag=tag, progress=progress,
                         exception_code=exception_code, exception_detail=exception_detail,
                         actor=actor or self.actor, expect_progress=self._expected(expect_progress),
                         add_attempt=add_attempt, reset_attempts=reset_attempts, observation_code=observation_code,
                         observation_detail=observation_detail, clear_codes=clear_codes, personal=personal,
                         full_data=full_data, only_statuses=only_statuses)
        answer = self._write("POST", "queue/items/change", {"run_id": self.run_id, "changes": [change]},
                             durable=durable)
        changed = answer.get("items") or []
        if changed:
            return self._item(changed[0])
        if only_statuses is not None:  # el Control Room lo deja igual y no lo devuelve
            raise ClosedItemError(f"El ítem {item_uid} ya no está {' ni '.join(only_statuses)}")
        current = self.item(item_uid)
        if current is None:  # pragma: no cover - el Control Room acaba de responder por él
            raise ConfigurationError(f"No existe el ítem {item_uid} en la cola {self.queue_name}")
        return current

    def update_items(self, item_uids: Sequence[str], *, event: str,
                     detail: str | Callable[[str], str | None] | None = None,
                     status: str | None = None, tag: str | None = None,
                     progress: Mapping[str, Any] | Callable[[str], Mapping[str, Any] | None] | None = None,
                     exception_code: str | None = None, exception_detail: str | None = None,
                     actor: str | None = None, only_statuses: Collection[str] | None = None,
                     expect_progress: Mapping[str, Any] | None = None,
                     reset_attempts: bool = False, observation_code: str | None = None,
                     observation_detail: str | None = None, clear_codes: bool = False,
                     personal: Mapping[str, str] | Callable[[str], Mapping[str, str] | None] | None = None,
                     full_data: Mapping[str, Any] | Callable[[str], Mapping[str, Any] | None] | None = None,
                     ) -> list[ItemRecord]:
        """Como ``WorkQueue.update_items``: el mismo cambio a varios ítems, todos o ninguno (de a 1.000 o 4 MB).
        ``detail``, ``progress``, ``personal`` y ``full_data`` pueden ser una función del ``item_uid`` (lo propio de
        cada ítem). ``expect_progress``, como en ``update_item``: si uno de los ítems que se cambian no lo cumple, no
        cambia ninguno (los que no están en ``only_statuses`` se saltan antes). Si una parte queda en el buzón, las que
        siguen van detrás de ella y al final ``QueuedWriteError``."""
        def each(value: Any, uid: str) -> Any:
            return value(uid) if callable(value) else value

        changes = [
            _change(uid, event=event, detail=each(detail, uid), status=status, tag=tag, progress=each(progress, uid),
                    exception_code=exception_code, exception_detail=exception_detail, actor=actor or self.actor,
                    reset_attempts=reset_attempts, observation_code=observation_code,
                    observation_detail=observation_detail, clear_codes=clear_codes, only_statuses=only_statuses,
                    expect_progress=self._expected(expect_progress), personal=each(personal, uid),
                    full_data=each(full_data, uid))
            for uid in dict.fromkeys(item_uids)]
        changed: list[ItemRecord] = []
        writes = _Writes(self)
        for part in _parts(changes, CHANGES_MAX):
            answer = writes.send("POST", "queue/items/change", {"run_id": self.run_id, "changes": part})
            changed.extend(self._item(row) for row in (answer or {}).get("items") or [])
        if writes.queued is not None:
            raise writes.queued
        return changed

    def _expected(self, progress: Mapping[str, Any] | None) -> dict[str, Any] | None:
        return {**self._only_if, **(progress or {})} or None

    def history(self, item_uid: str) -> list[dict[str, Any]]:
        return list(self._read(f"queue/items/{quote(item_uid, safe='')}/history").get("history") or [])

    def counts(self, *, request_id: str | None = None) -> dict[str, int]:
        found = self._read("queue/counts", request_id=request_id).get("counts") or {}
        return {status: int(found.get(status, 0)) for status in STATUSES}

    def apply_personal_data_retention(self, now: datetime, anonymize_after_days: int,
                                      delete_after_days: int) -> RetentionResult:
        """Con la cola en el Control Room, los plazos los aplica el Control Room."""
        return RetentionResult()

    # --- conversión ----------------------------------------------------------------------------------------------

    def _request(self, data: Mapping[str, Any]) -> RequestRecord:
        return RequestRecord(request_id=data["request_id"], request_ref=data.get("request_ref") or "",
                             queue=self.queue_name, source=data.get("source") or "",
                             source_name=data.get("source_name") or "",
                             content_sha256=data.get("content_sha256") or "", received_at=data.get("received_at") or "",
                             original_path=None, status=data.get("status") or "", detail=data.get("detail"),
                             meta=dict(data.get("meta") or {}))

    @staticmethod
    def _item(data: Mapping[str, Any]) -> ItemRecord:
        return ItemRecord(item_id=int(data.get("item_id") or 0), item_uid=data["item_uid"],
                          request_id=data["request_id"], row_number=int(data.get("row_number") or 0),
                          key=data.get("key") or "", status=data["status"], tag=data.get("tag"),
                          action=data.get("action"), exception_code=data.get("exception_code"),
                          exception_detail=data.get("exception_detail"), payload=dict(data.get("payload") or {}),
                          attempts=int(data.get("attempts") or 0), created_at=data.get("created_at") or "",
                          finished_at=data.get("finished_at"), progress=dict(data.get("progress") or {}),
                          personal=data.get("personal"), personal_cleared_at=data.get("personal_cleared_at"),
                          observation_code=data.get("observation_code"),
                          observation_detail=data.get("observation_detail"), lease=data.get("lease"))


class _Writes:
    """Varias escrituras seguidas de un mismo cambio: si una queda en el buzón, las siguientes igual se anotan (detrás
    de ella, en orden) y ``queued`` guarda el aviso para el final (las respuestas de lo que salió del buzón no se
    conocen). Las que van detrás de una no se esperan, salvo la que trae la respuesta de todas (``needed``)."""

    def __init__(self, queue: ControlRoomQueue) -> None:
        self._queue = queue
        self.queued: QueuedWriteError | None = None

    def send(self, method: str, resource: str, body: dict[str, Any] | None = None, *,
             needed: bool = False) -> dict[str, Any] | None:
        queue = self._queue if self.queued is None or needed else self._queue.without_waiting()
        try:
            return queue._write(method, resource, body)
        except QueuedWriteError as error:
            self.queued = self.queued or error
            return None


def _new_item(item: NewItem) -> dict[str, Any]:
    """El ítem como lo recibe el Control Room. Sus datos van tal cual: si no caben (``payloads.PAYLOAD_MAX``), qué se
    acorta lo decide el proceso, que es quien los va a trabajar."""
    return {"row_number": item.row_number, "key": item.key[:KEY_MAX], "payload": dict(item.payload),
            "action": item.action, "status": item.status, "tag": item.tag, "exception_code": item.exception_code,
            "exception_detail": cut(item.exception_detail) or None,
            "personal": dict(item.personal) if item.personal else None,
            "full_data": dict(item.full_data) if item.full_data else None}


def _change(item_uid: str, **fields: Any) -> dict[str, Any]:
    change: dict[str, Any] = {"item_uid": item_uid}
    for name, value in fields.items():
        if value is None or value is False:
            continue
        if name == "only_statuses":
            value = list(value)
        elif name in _TEXTS:
            value = cut(str(value))
        elif name == "progress":
            value = fit(value, PROGRESS_MAX)
        elif isinstance(value, Mapping):
            value = dict(value)
        change[name] = value
    return change


def _parts(rows: list[dict[str, Any]], most: int) -> list[list[dict[str, Any]]]:
    """Los ítems o los cambios en partes de hasta ``most`` y ``LOAD_BYTES`` (una sola si caben): el Control Room acepta
    hasta 5 MB por pedido."""
    parts: list[list[dict[str, Any]]] = []
    current: list[dict[str, Any]] = []
    size = 0
    for item in rows:
        weight = len(json.dumps(item, ensure_ascii=False, default=str).encode())
        if current and (len(current) >= most or size + weight > LOAD_BYTES):
            parts.append(current)
            current, size = [], 0
        current.append(item)
        size += weight
    if current:
        parts.append(current)
    return parts
