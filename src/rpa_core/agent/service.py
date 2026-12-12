"""Agente del Control Room (≈ Runtime Resource de Blue Prism): latido, cola y ejecuciones.

Cada ``interval_s`` hace un ciclo (contrato ``docs/contrato-agente.md`` del Control Room):

1. ``POST /heartbeat`` con el estado del robot; la respuesta trae las marcas de agua del Control Room.
   El latido dice hasta qué ``hist_id`` llega la base de la cola y cuál es: si la base se creó de nuevo
   o se restauró, el Control Room vacía su copia y responde la marca en 0 (se envía todo otra vez).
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
(``rpa_core.agent.commands``, con la regla 6 del robot). Ante fallas, espera según la tabla del contrato
(``run_forever``).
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
from typing import Any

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
from rpa_core.logs import mask
from rpa_core.queue.reader import QueueNotFoundError, QueueReader
from rpa_core.runs import RunReader
from rpa_core.timeutil import Clock, SystemClock, to_iso

log = logging.getLogger(__name__)

AGENT_VERSION = "1.0.0"
AUTH_RETRY_S = 300
"""Con 401/403 el agente reintenta cada 5 min: alguien debe corregir la credencial o reactivar el robot."""
MAX_BACKOFF_S = 300
MAX_CONFLICTS = 3
"""Conflictos de marca de agua seguidos en un ciclo antes de rendirse hasta el próximo."""
COMMANDS_RETRY_S = 1800
"""Si el Control Room no atiende ``GET /commands`` (es anterior a la fase 2), se vuelve a probar a los 30 min."""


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

    def summary(self) -> str:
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
        self._monotonic = monotonic or time.monotonic
        self._commands_retry_at = 0.0
        """Hasta cuándo no se piden comandos (el Control Room respondió que no los atiende)."""

    # --- ciclo ---------------------------------------------------------------------------------------

    def cycle(self) -> CycleResult:
        """Un ciclo completo. Las fallas del Control Room salen como ``ControlRoomError``."""
        result = CycleResult()
        state, queue_ok = self._state()
        ack = self.client.heartbeat(self._heartbeat(state))
        queue_mark = _int(ack.get("queue_hist_id"))
        runs_mark = str(ack.get("runs_updated_at") or "")
        result.queue_hist_id, result.runs_updated_at = queue_mark, runs_mark
        result.queue_ok = queue_ok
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
        return {
            "agent": {"version": self.version, "host": self.host, "pid": self.pid, "started_at": self._started_at},
            "process": {"code": self.process.code, "name": self.process.name, "queue": self.process.queue,
                        "version": self.process.version,
                        **({"texts": dict(self.process.texts)} if self.process.texts else {})},
            "state": state,
            "sent_at": to_iso(self._clock.now()),
        }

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
