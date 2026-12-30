"""Agente del Control Room (≈ Runtime Resource de Blue Prism): latido, cola y ejecuciones.

Cada ``interval_s`` hace un ciclo (contrato ``docs/contrato-agente.md`` del Control Room):

1. ``POST /heartbeat`` con el estado del robot; la respuesta trae las marcas de agua del Control Room y los
   plazos de los datos personales. El latido dice hasta qué ``hist_id`` llega la base de la cola y cuál es: si
   la base se creó de nuevo o se restauró, el Control Room vacía su copia y responde la marca en 0 (se envía
   todo otra vez). Si pasó una hora desde la última vez, el agente aplica los plazos en la cola (abajo).
2. ``POST /queue`` con la bitácora nueva desde ``queue_hist_id``, en lotes de ``batch`` filas, con la
   fila completa de cada ítem tocado, las solicitudes nuevas o cambiadas y, una vez por ciclo, la lista
   completa de solicitudes (para que el Control Room borre las que ya no existen).
3. ``POST /runs`` con las ejecuciones cuyo ``updated_at`` es igual o posterior a ``runs_updated_at`` y
   que el Control Room todavía no confirmó.
4. Hasta el próximo ciclo, en vez de dormir, ``GET /commands?wait=N`` (espera larga): cada comando que
   llega lo aplica ``CommandExecutor`` y el resultado se informa con ``POST /commands/{id}/result``.

Las marcas de agua las guarda el Control Room, no el agente: un agente reinstalado o un Control Room
restaurado se ponen al día solos. Para sincronizar, el agente solo lee la cola y el registro de
ejecuciones; los únicos cambios que hace son los comandos que pide una persona desde el Control Room
(``rpa_core.agent.commands``, con la regla 6 del robot) y los plazos de los datos personales. Ante fallas,
espera según la tabla del contrato (``run_forever``).

Datos personales (contrato, «Datos personales»): con un ``ControlState`` (``control`` o el del ``executor``), el
agente guarda en ``control.db`` los últimos plazos válidos del latido (``personal_data``; si nunca llegaron, 90 y
365 días) y, como máximo una vez por hora, los aplica con ``WorkQueue.apply_personal_data_retention``: anonimiza
los ítems terminados hace más de X días y borra las solicitudes terminadas hace más de Y. Después llama al gancho
del proceso (``on_personal_data_retention``) para que limpie lo suyo. Una falla se anota en el log (solo
cantidades, nunca datos) y el ciclo sigue. Sin ``ControlState``, el agente no aplica plazos y nunca escribe.
"""

from __future__ import annotations

import logging
import os
import socket
import sqlite3
import threading
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any

from rpa_core.agent.client import (
    MAX_WAIT_S,
    ControlRoomAuthError,
    ControlRoomClient,
    ControlRoomError,
    PayloadRejectedError,
    PayloadTooLargeError,
    WatermarkConflictError,
)
from rpa_core.agent.commands import CommandExecutor
from rpa_core.agent.payloads import ManualReview, digest, hide_user_dirs, history_payload, item_payload, request_payload
from rpa_core.agent.status_change import CHANGE_STATUS, status_change_handler
from rpa_core.locks import AlreadyRunningError
from rpa_core.logs import mask
from rpa_core.queue.reader import QueueNotFoundError, QueueReader
from rpa_core.queue.work_queue import RetentionResult, WorkQueue
from rpa_core.runs import ControlState, RunReader
from rpa_core.settings import Declaration
from rpa_core.timeutil import Clock, SystemClock, from_iso, to_iso

if TYPE_CHECKING:  # el paso de la cola usa el cliente del agente: importarlo aquí sería circular
    from rpa_core.central.adopt import Adoption

log = logging.getLogger(__name__)

AGENT_VERSION = "3.1.0"
AUTH_RETRY_S = 300
"""Con 401/403 el agente reintenta cada 5 min: alguien debe corregir la credencial o reactivar el robot."""
MAX_BACKOFF_S = 300
MAX_CONFLICTS = 3
"""Conflictos de marca de agua seguidos en un ciclo antes de rendirse hasta el próximo."""
COMMANDS_RETRY_S = 1800
"""Si el Control Room no atiende ``GET /commands`` (es anterior a la fase 2), se vuelve a probar a los 30 min."""
ANONYMIZE_AFTER_DAYS, DELETE_AFTER_DAYS = 90, 365
"""Plazos de los datos personales mientras el Control Room no entregue otros (contrato, «Datos personales»)."""
MAX_DAYS = 36_500
"""Un plazo de más de 100 años no tiene sentido (y desbordaría las fechas): se ignora."""
RETENTION_EVERY = timedelta(hours=1)
"""Los plazos se aplican en la cola como máximo una vez por hora (contrato, «Ciclo del agente»)."""

PersonalDataHook = Callable[[datetime, datetime, list[str]], None]
"""Gancho del proceso, para limpiar lo suyo (por ejemplo, copias de archivos) después de aplicar los plazos en la
cola: recibe el instante antes del cual se anonimiza, el instante antes del cual se borra y las solicitudes que
se borraron (``request_id``)."""


@dataclass(frozen=True)
class ProcessInfo:
    """Lo que el proceso informa de sí mismo en el latido.

    ``texts`` es lo que solo sabe el proceso (nombres de sus pasos, qué confirmar antes de reintentar cada código
    de revisión manual, qué pasa al pausar o cerrar...): el Control Room no tiene escrito nada de un proceso y lo
    muestra tal cual (contrato, «Textos del robot»).
    """

    code: str
    name: str
    queue: str
    version: str
    texts: Mapping[str, Any] | None = None
    max_attempts: int | None = None
    """Cuántas veces intenta el proceso un ítem con un error del proceso antes de dejarlo No Completado."""
    config: Declaration | None = None
    """Desde la 3.0.0: lo que el proceso declara de su configuración, que vive en el Control Room (sin valores). El
    latido lleva su huella; la declaración completa, en el primero y cuando el Control Room la pide."""


@dataclass
class CycleResult:
    """Qué se envió en un ciclo (para el log y las pruebas)."""

    queue_ok: bool = True
    queue_batches: int = 0
    history_sent: int = 0
    items_sent: int = 0
    requests_sent: int = 0
    runs_sent: int = 0
    queue_hist_id: int = 0
    runs_updated_at: str = ""
    retention: RetentionResult | None = None
    """Lo que hicieron los plazos de los datos personales en la cola (``None`` si en este ciclo no se aplicaron)."""
    central: bool = False
    """La cola vive en el Control Room: el ciclo es solo el latido."""

    def summary(self) -> str:
        if self.central:
            return "latido enviado; la cola vive en el Control Room"
        if not self.queue_ok:
            return f"latido enviado; la cola no se pudo leer; {self.runs_sent} ejecución(es)"
        return (f"latido enviado; cola: {self.queue_batches} lote(s), {self.history_sent} fila(s) de bitácora, "
                f"{self.items_sent} ítem(s), {self.requests_sent} solicitud(es); "
                f"{self.runs_sent} ejecución(es); marca de la cola {self.queue_hist_id}")


def backoff_delay(failures: int, interval_s: float) -> float:
    """Espera tras ``failures`` fallas pasajeras seguidas: 15 s, 30 s, 1 min… hasta 5 min."""
    if failures <= 0:
        return interval_s
    return min(interval_s * (2 ** (failures - 1)), MAX_BACKOFF_S)


def personal_data_deadlines(value: Any) -> tuple[int, int] | None:
    """Los plazos de ``personal_data`` del latido (días para anonimizar, días para borrar), o ``None`` si faltan o no
    cumplen: enteros, anonimizar desde 1 día y borrar después de anonimizar, hasta ``MAX_DAYS``."""
    if not isinstance(value, Mapping):
        return None
    anonymize, delete = value.get("anonymize_after_days"), value.get("delete_after_days")
    for days in (anonymize, delete):
        if not isinstance(days, int) or isinstance(days, bool):
            return None
    if not 1 <= anonymize < delete <= MAX_DAYS:
        return None
    return anonymize, delete


class Agent:
    """Une la cola y el registro de ejecuciones de un robot con el Control Room."""

    def __init__(
        self,
        client: ControlRoomClient,
        queue: QueueReader,
        runs: RunReader,
        process: ProcessInfo,
        *,
        manual_review: ManualReview | None = None,
        interval_s: float = 15,
        batch: int = 500,
        clock: Clock | None = None,
        sleep: Callable[[float], bool] | None = None,
        host: str | None = None,
        pid: int | None = None,
        version: str = AGENT_VERSION,
        executor: CommandExecutor | None = None,
        monotonic: Callable[[], float] | None = None,
        control: ControlState | None = None,
        on_personal_data_retention: PersonalDataHook | None = None,
        adoption: Adoption | None = None,
        central_queue: Callable[[str, str], Any] | None = None,
    ) -> None:
        if batch < 1:
            raise ValueError("El lote debe ser de al menos 1 fila")
        self.client = client
        self.queue = queue
        self.runs = runs
        self.process = process
        self.manual_review = manual_review
        self.interval_s = interval_s
        self.batch = batch
        self.version = version
        self.host = host or socket.gethostname()
        self.pid = os.getpid() if pid is None else pid
        self._clock = clock or SystemClock()
        self._started_at = to_iso(self._clock.now())
        self._stop = threading.Event()
        self._sleep = sleep or self._stop.wait
        self._digests: dict[str, str] = {}
        """Huella de cada solicitud ya confirmada por el Control Room."""
        self._acked_runs: dict[str, str] = {}
        """``updated_at`` de cada ejecución ya confirmada (solo las de la marca actual en adelante)."""
        self.executor = executor
        if executor is not None and CHANGE_STATUS not in executor.handlers:
            # «Cambiar estado» es del Control Room: el agente lo aplica para cualquier proceso, con sus reglas generales
            executor.handlers[CHANGE_STATUS] = status_change_handler(manual_review=manual_review)
        self._monotonic = monotonic or time.monotonic
        self._commands_retry_at = 0.0
        """Hasta cuándo no se piden comandos (el Control Room respondió que no los atiende)."""
        self.control = control if control is not None else (executor.control if executor is not None else None)
        """Dónde se guardan los plazos de los datos personales (``control.db``). Sin él, el agente no los aplica."""
        self.on_personal_data_retention = on_personal_data_retention
        self._deadlines: tuple[int, int] | None = None
        """Los últimos plazos válidos del Control Room (``None``: nunca llegaron)."""
        self._deadlines_loaded = False
        self._retention_at: datetime | None = None
        """La última vez que se aplicaron (o se intentaron aplicar) los plazos en la cola."""
        self._bad_deadlines_logged = False
        self.adoption = adoption
        """El paso de la cola al Control Room (agente 2.0): mientras no ocurre, el agente manda la copia como antes."""
        self.central_queue = central_queue
        """La cola en el Control Room para aplicar un comando (``actor``, ``command_id``)."""
        self.central = False
        """Si la cola ya vive en el Control Room: entonces el ciclo es solo el latido, sin copia ni plazos."""
        self._stays = False
        """Si la cola se queda en la máquina, porque el Control Room es anterior y no la recibe. Mientras espera pasar,
        su base no se toca ni para los plazos de los datos personales: la cambiarían a un formato que la versión
        anterior del robot, que puede estar trabajando con ella, no abre."""
        self._send_config = True
        """Si el próximo latido lleva la declaración completa de la configuración (el primero, o si el Control Room la
        pidió con ``send_config``)."""

    # --- ciclo ---------------------------------------------------------------------------------------

    def cycle(self) -> CycleResult:
        """Un ciclo completo. Las fallas del Control Room salen como ``ControlRoomError``.

        Con un paso pendiente (``adoption``), primero intenta pasar la cola al Control Room; si ya vive allá, el ciclo
        es solo el latido. Si no, manda la copia como siempre (``copy_cycle``). Mientras quede otra cola en la máquina
        (``stranded``) la mira de nuevo cada vez: apenas alguien la saca, el aviso se va solo."""
        if self.adoption is not None and (not self.central or self.adoption.stranded):
            self._adopt()
        if self.central:
            stranded = self.adoption.stranded if self.adoption is not None else None
            state = {"paused": False, "queue_ok": stranded is None, **({"error": stranded} if stranded else {})}
            self._after_heartbeat(self.client.heartbeat(self._heartbeat(state)))
            return CycleResult(central=True)
        return self.copy_cycle()

    def _adopt(self) -> None:
        if self.adoption is None:
            return
        try:
            central = self.adoption.run()
        except AlreadyRunningError:
            log.info("La cola pasa al Control Room cuando termine la ejecución en curso")
            return
        except ControlRoomError as error:
            log.warning("No se pudo pasar la cola al Control Room (se reintenta): %s", error)
            return
        except Exception:
            log.exception("No se pudo pasar la cola al Control Room (se reintenta)")
            return
        self._stays = not central
        if central:
            self.central = True
            self.control = None  # los plazos de los datos personales los aplica el Control Room
            if self.executor is not None:
                self.executor.control = None
                self.executor.queue_factory = self.central_queue

    def copy_cycle(self) -> CycleResult:
        """El ciclo de la copia: latido, plazos, cola y ejecuciones."""
        result = CycleResult()
        state, queue_ok = self._state()
        ack = self.client.heartbeat(self._heartbeat(state))
        self._after_heartbeat(ack)
        queue_mark = _int(ack.get("queue_hist_id"))
        runs_mark = str(ack.get("runs_updated_at") or "")
        result.queue_hist_id, result.runs_updated_at = queue_mark, runs_mark
        result.queue_ok = queue_ok
        if self.adoption is None or self._stays:
            result.retention = self._personal_data(ack.get("personal_data"), queue_ok)
        if queue_ok:
            self._sync_queue(queue_mark, result)
        self._sync_runs(runs_mark, result)
        return result

    def run_forever(self) -> None:
        """Ciclos hasta ``stop()`` (o Ctrl+C), con la espera que indica el contrato ante cada falla."""
        failures = 0
        log.info("Agente del Control Room en marcha (%s, cada %s s)", self.client.base_url, self.interval_s)
        while not self._stop.is_set():
            try:
                result = self.cycle()
            except ControlRoomAuthError as error:
                failures = 0
                delay: float = AUTH_RETRY_S
                log.error("%s; se reintenta en %s s", error, delay)
            except PayloadRejectedError as error:
                failures = 0
                delay = self.interval_s
                log.error("%s; se espera al próximo ciclo", error)
            except ControlRoomError as error:
                failures += 1
                delay = backoff_delay(failures, self.interval_s)
                log.warning("%s; reintento en %s s", error, delay)
            except Exception:  # una falla inesperada no debe matar al agente
                failures += 1
                delay = backoff_delay(failures, self.interval_s)
                log.exception("Error inesperado en el ciclo del agente; reintento en %s s", delay)
            else:
                failures = 0
                news = result.history_sent or result.requests_sent or result.runs_sent
                log.log(logging.INFO if news else logging.DEBUG, "Ciclo del agente: %s", result.summary())
                if self._wait_for_commands(self.interval_s):
                    break
                continue
            if self._sleep(delay):
                break
        log.info("Agente del Control Room detenido")

    def stop(self) -> None:
        self._stop.set()

    # --- comandos ------------------------------------------------------------------------------------

    def process_commands(self, wait_s: float = 0) -> int:
        """Pide los comandos una vez (espera hasta ``wait_s``), los aplica e informa; devuelve cuántos llegaron."""
        if self.executor is None:
            return 0
        commands = self.client.commands(wait_s)
        for command in commands:
            self.handle_command(command)
        return len(commands)

    def handle_command(self, data: Mapping[str, Any]) -> str:
        """Aplica un comando del Control Room e informa su resultado. Devuelve el estado del resultado."""
        if self.executor is None:  # pragma: no cover - solo se llama con un ejecutor
            raise RuntimeError("El agente no tiene ejecutor de comandos")
        command_id, outcome = self.executor.execute(data)
        log.info("Comando %s (%s): %s. %s", command_id or "sin id", data.get("kind"), outcome.status, outcome.detail)
        if command_id is None:  # sin un id válido no se puede informar
            return outcome.status
        body = {"status": outcome.status, "detail": outcome.detail, "at": to_iso(self._clock.now())}
        try:
            self.client.command_result(command_id, body)
        except ControlRoomError as error:
            log.warning("No se pudo informar el resultado del comando %s: %s. El Control Room lo volverá a "
                        "entregar y el agente reenviará el resultado anotado, sin aplicarlo de nuevo",
                        command_id, error)
        return outcome.status

    def _wait_for_commands(self, seconds: float) -> bool:
        """Espera ``seconds`` atendiendo los comandos del Control Room. Devuelve ``True`` si hay que detenerse."""
        if self.executor is None:
            return self._sleep(seconds)
        deadline = self._monotonic() + seconds
        while not self._stop.is_set():
            remaining = deadline - self._monotonic()
            if remaining <= 0:
                return False
            if remaining < 1 or self._monotonic() < self._commands_retry_at:
                return self._sleep(remaining)
            try:
                commands = self.client.commands(min(remaining, MAX_WAIT_S))
            except PayloadRejectedError as error:  # por ejemplo, 404: un Control Room anterior a la fase 2
                self._commands_retry_at = self._monotonic() + COMMANDS_RETRY_S
                log.warning("%s; se vuelven a pedir comandos en %s min", error, COMMANDS_RETRY_S // 60)
                return self._sleep(remaining)
            except ControlRoomError as error:
                log.warning("No se pudieron pedir los comandos al Control Room: %s", error)
                return self._sleep(remaining)
            for command in commands:
                self.handle_command(command)
        return True

    # --- latido --------------------------------------------------------------------------------------

    def _state(self) -> tuple[dict[str, Any], bool]:
        error: str | None = None
        schema: int | None = None
        last_hist_id: int | None = None
        db_id: str | None = None
        try:
            with self.queue.snapshot() as snapshot:
                schema, last_hist_id, db_id = snapshot.schema(), snapshot.last_hist_id(), snapshot.db_id()
        except QueueNotFoundError:
            error = "La base de la cola no existe todavía (el robot no ha cargado ningún archivo)"
        except sqlite3.Error as exc:
            error = hide_user_dirs(mask(f"No se pudo leer la base de la cola: {exc}"))
            log.warning("%s", error)
        current = None
        try:
            run = self.runs.current(self.host)
            current = run.to_contract() if run is not None else None
        except sqlite3.Error as exc:
            log.warning("No se pudo leer el registro de ejecuciones: %s", exc)
        pause = None
        try:
            paused = self.runs.pause()
            pause = paused.to_contract() if paused is not None else None
        except sqlite3.Error as exc:
            log.warning("No se pudo leer la marca de pausa: %s", exc)
        state = {
            "paused": pause is not None,
            "pause": pause,
            "current_run": current,
            "queue_schema": schema,
            "queue_ok": error is None,
            "error": error,
            "queue_last_hist_id": last_hist_id,  # con estos dos el Control Room nota una base creada de nuevo
            "queue_db_id": db_id,
        }
        return state, error is None

    def _heartbeat(self, state: dict[str, Any]) -> dict[str, Any]:
        config: dict[str, Any] = {}
        if self.process.config is not None:
            config["config_hash"] = self.process.config.fingerprint()
            if self._send_config:
                config["config"] = self.process.config.contract()
        return {
            "agent": {"version": self.version, "host": self.host, "pid": self.pid, "started_at": self._started_at},
            "process": {"code": self.process.code, "name": self.process.name, "queue": self.process.queue,
                        "version": self.process.version,
                        **({"texts": dict(self.process.texts)} if self.process.texts else {}),
                        **({"max_attempts": self.process.max_attempts} if self.process.max_attempts else {}),
                        **config},
            "state": state,
            "sent_at": to_iso(self._clock.now()),
        }

    def _after_heartbeat(self, ack: dict[str, Any]) -> None:
        """Después de un latido recibido: la declaración se manda de nuevo solo si el Control Room la pide."""
        self._send_config = bool(ack.get("send_config"))

    # --- datos personales -----------------------------------------------------------------------------

    def _personal_data(self, offered: Any, queue_ok: bool) -> RetentionResult | None:
        """Guarda los plazos del latido y, si pasó una hora desde la última vez, los aplica en la cola y llama al
        gancho del proceso. Devuelve lo que se hizo en la cola (``None`` si no tocaba o falló). Nunca levanta."""
        control = self.control
        if control is None:
            return None
        anonymize_days, delete_days = self._current_deadlines(control, offered)
        now = self._clock.now()
        last = self._retention_at
        if not queue_ok or (last is not None and last <= now < last + RETENTION_EVERY):
            return None  # sin la base de la cola no hay nada que aplicar (y no se crea)
        self._retention_at = now  # aunque falle: se reintenta en una hora, no en cada ciclo
        try:
            queue = WorkQueue(self.queue.db_path, self.queue.queue_name, clock=self._clock)
            done = queue.apply_personal_data_retention(now, anonymize_days, delete_days)
        except Exception:
            log.exception("No se pudieron aplicar los plazos de los datos personales en la cola; se reintenta en "
                          "una hora")
            return None
        log.log(logging.INFO if done.anonymized_items or done.deleted_requests else logging.DEBUG,
                "Plazos de los datos personales aplicados (anonimizar a los %s días, borrar a los %s): %s ítem(s) "
                "anonimizado(s), %s solicitud(es) borrada(s) con %s ítem(s)", anonymize_days, delete_days,
                done.anonymized_items, done.deleted_requests, done.deleted_items)
        if self.on_personal_data_retention is not None:
            try:
                self.on_personal_data_retention(now - timedelta(days=anonymize_days),
                                                now - timedelta(days=delete_days), list(done.deleted_request_ids))
            except Exception:
                log.exception("El proceso no pudo limpiar sus datos personales vencidos; se reintenta en una hora")
        try:
            control.mark_personal_data_applied(now)
        except Exception as error:  # solo se pierde la marca: al reiniciar se aplican de nuevo, sin cambiar nada
            log.warning("No se pudo anotar cuándo se aplicaron los plazos de los datos personales: %s", error)
        return done

    def _current_deadlines(self, control: ControlState, offered: Any) -> tuple[int, int]:
        """Los plazos vigentes: los del latido si son válidos (se guardan si cambiaron); si no, los últimos guardados
        o, si nunca llegaron (un Control Room anterior), 90 y 365 días."""
        received = personal_data_deadlines(offered)
        if received is None and offered is not None and not self._bad_deadlines_logged:
            log.warning("El Control Room entregó plazos de datos personales inválidos (%s): se usan los últimos "
                        "válidos", str(offered)[:200])
        self._bad_deadlines_logged = received is None and offered is not None
        try:
            if not self._deadlines_loaded:
                saved = control.personal_data()
                self._deadlines = personal_data_deadlines({"anonymize_after_days": saved.anonymize_after_days,
                                                           "delete_after_days": saved.delete_after_days})
                applied = _instant(saved.applied_at)
                if applied is not None and (self._retention_at is None or applied > self._retention_at):
                    self._retention_at = applied
                self._deadlines_loaded = True
            if received is not None and received != self._deadlines:
                control.save_personal_data(*received)
                self._deadlines = received
                log.info("Plazos de los datos personales: anonimizar a los %s días de terminado un ítem y borrar sus "
                         "solicitudes a los %s días", *received)
        except Exception as error:  # control.db ocupada o dañada: se usan los plazos que se tengan
            log.warning("No se pudieron leer o guardar los plazos de los datos personales en control.db: %s", error)
        return received or self._deadlines or (ANONYMIZE_AFTER_DAYS, DELETE_AFTER_DAYS)

    # --- cola ----------------------------------------------------------------------------------------

    def _sync_queue(self, server_mark: int, result: CycleResult) -> None:
        if server_mark == 0:
            self._digests.clear()  # el Control Room no tiene nada: van todas las solicitudes
        after = server_mark
        conflicts = 0
        first = True  # el primer lote confirmado del ciclo lleva la lista completa de solicitudes
        while True:
            with self.queue.snapshot() as snapshot:
                schema = snapshot.schema()
                history = snapshot.history_after(after, self.batch)
                items = snapshot.items([row["item_uid"] for row in history])
                requests = [request_payload(record) for record in snapshot.requests()]
            prints = {request["request_id"]: digest(request) for request in requests}
            changed = [request for request in requests if self._digests.get(request["request_id"]) !=
                       prints[request["request_id"]]]
            body = {
                "queue": self.queue.queue_name,
                "schema": schema,
                "after_hist_id": after,
                "up_to_hist_id": int(history[-1]["hist_id"]) if history else after,
                "requests": changed,
                "request_ids": list(prints) if first else None,
                "items": [item_payload(item, self.manual_review) for item in items],
                "history": [history_payload(row) for row in history],
            }
            try:
                ack = self.client.send_queue(body)
            except WatermarkConflictError as conflict:
                conflicts += 1
                if conflicts > MAX_CONFLICTS:
                    raise
                log.warning("%s (el agente tenía %s); se envía desde ahí", conflict, after)
                after = conflict.queue_hist_id
                if after == 0:
                    self._digests.clear()
                continue
            except PayloadTooLargeError:
                if self.batch == 1:
                    raise
                self.batch = max(1, self.batch // 2)
                log.warning("El Control Room rechazó el lote por tamaño; ahora se envían %s filas por lote", self.batch)
                continue
            if first:  # solicitudes que ya no existen en el robot: se olvidan sus huellas
                self._digests = {rid: value for rid, value in self._digests.items() if rid in prints}
            for request in changed:
                self._digests[request["request_id"]] = prints[request["request_id"]]
            after = _int(ack.get("queue_hist_id", body["up_to_hist_id"]))
            result.queue_batches += 1
            result.history_sent += len(body["history"])
            result.items_sent += len(body["items"])
            result.requests_sent += len(changed)
            result.queue_hist_id = after
            first = False
            if len(history) < self.batch:
                return

    # --- ejecuciones ---------------------------------------------------------------------------------

    def _sync_runs(self, server_mark: str, result: CycleResult) -> None:
        if not server_mark:
            self._acked_runs.clear()  # el Control Room no tiene ninguna: van todas
        mark = server_mark
        while True:
            rows = self.runs.changed_since(mark, limit=self.batch)
            pending = [run for run in rows if self._acked_runs.get(run.run_id) != run.updated_at]
            if not pending:
                return
            body = {"runs": [run.to_contract() for run in pending],
                    "up_to_updated_at": max(run.updated_at for run in pending)}
            try:
                ack = self.client.send_runs(body)
            except PayloadTooLargeError:
                if self.batch == 1:
                    raise
                self.batch = max(1, self.batch // 2)
                log.warning("El Control Room rechazó las ejecuciones por tamaño; ahora van %s por envío", self.batch)
                continue
            for run in pending:
                self._acked_runs[run.run_id] = run.updated_at
            mark = str(ack.get("runs_updated_at") or body["up_to_updated_at"])
            self._acked_runs = {rid: value for rid, value in self._acked_runs.items() if value >= mark}
            result.runs_sent += len(pending)
            result.runs_updated_at = mark
            if len(rows) < self.batch:
                return


def _int(value: Any) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return 0


def _instant(text: str | None) -> datetime | None:
    try:
        return from_iso(text) if text else None
    except ValueError:
        return None
