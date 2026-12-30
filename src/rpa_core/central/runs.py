"""Las ejecuciones del robot en el Control Room (la cola en el Control Room).

``start`` registra la ejecución en el Control Room (una a la vez por robot; con el robot en pausa no empieza),
``progress`` anota el paso y ``finish`` la cierra. Mientras corre, un hilo manda cada avance apenas cambia y avisa cada
minuto que sigue viva: eso renueva el préstamo de sus ítems. El trabajo nunca espera ese aviso. Si el Control Room la
dio por terminada (la detuvieron o dejó de avisar), ``ended`` queda encendido y el proceso debe parar antes de tomar
otro ítem.

El cierre pasa por el buzón: si el Control Room no responde al terminar, sale después y nada se pierde.
"""

from __future__ import annotations

import logging
import os
import socket
import threading
import uuid
from collections.abc import Mapping
from typing import Any
from urllib.parse import quote

from rpa_core.agent.client import ControlRoomAnswerError, ControlRoomError
from rpa_core.central.errors import QueuedWriteError, RunEndedError
from rpa_core.central.outbox import Outbox
from rpa_core.central.queue import raise_answer
from rpa_core.errors import ConfigurationError
from rpa_core.runs import FINISHED, STEP_CLOSING, STEPS
from rpa_core.timeutil import Clock, SystemClock, to_iso

log = logging.getLogger(__name__)

HEARTBEAT_S = 60.0


class CentralRuns:
    def __init__(self, outbox: Outbox, *, clock: Clock | None = None, host: str | None = None,
                 pid: int | None = None, heartbeat_s: float = HEARTBEAT_S) -> None:
        self.outbox = outbox
        self.host = host or socket.gethostname()
        self.pid = os.getpid() if pid is None else pid
        self._clock = clock or SystemClock()
        self._heartbeat_s = heartbeat_s
        self.run_id: str | None = None
        self.progress_now: dict[str, Any] = {}
        self.ended = threading.Event()
        """El Control Room dio por terminada la ejecución: el proceso no debe tomar más ítems."""
        self._stop = threading.Event()
        self._news = threading.Event()
        """Hay un avance que mandar."""
        self._thread: threading.Thread | None = None

    def start(self, command: str, origin: str) -> str:
        """Registra la ejecución y devuelve su ``run_id``. ``RobotPausedError`` si el robot está en pausa,
        ``RunBusyError`` si ya tiene otra en curso; si el Control Room no responde, ``ControlRoomUnavailableError``
        (sin Control Room no hay trabajo nuevo)."""
        if not command.strip() or not origin.strip():
            raise ConfigurationError("La ejecución necesita comando y origen")
        run_id = uuid.uuid4().hex
        try:
            self.outbox.send_now("POST", "runs/start", {"run_id": run_id, "command": command.strip(),
                                                        "origin": origin.strip(), "host": self.host, "pid": self.pid,
                                                        "started_at": to_iso(self._clock.now())})
        except ControlRoomAnswerError as error:
            raise_answer(error)
        self.run_id = run_id
        self.progress_now = {}
        self._stop.clear()
        self._news.clear()
        self._thread = threading.Thread(target=self._beat, name="aviso-de-ejecucion", daemon=True)
        self._thread.start()
        return run_id

    def progress(self, step: str, *, done: int | None = None, total: int | None = None) -> None:
        """Anota el paso (y los casos, si se saben). Nunca detiene ni demora el trabajo: lo manda el hilo de los avisos
        y una falla del Control Room se anota en el log, salvo que haya dado por terminada la ejecución (``ended``)."""
        if step not in STEPS:
            raise ConfigurationError(f"Paso de ejecución desconocido: {step!r}")
        merged = {**self.progress_now, "step": step}
        if done is not None:
            merged["done"] = done
        if total is not None:
            merged["total"] = total
        self.progress_now = merged
        self._news.set()

    def finish(self, *, exit_code: int | None, exit_label: str | None, verdict: str | None,
               summary: Mapping[str, Any] | None, status: str = FINISHED) -> None:
        """Cierra la ejecución (por el buzón: si el Control Room no responde, sale después)."""
        self._stop.set()
        self._news.set()
        if self.run_id is None:
            return
        body = {"status": status, "finished_at": to_iso(self._clock.now()), "exit_code": exit_code,
                "exit_label": exit_label, "verdict": verdict, "summary": dict(summary) if summary is not None else None,
                "progress": {**self.progress_now, "step": STEP_CLOSING}}
        try:
            self.outbox.write("POST", f"runs/{quote(self.run_id, safe='')}/finish", body, last=True)
        except QueuedWriteError:
            log.warning("El Control Room no respondió al cerrar la ejecución: el cierre quedó en el buzón")
        except Exception as error:  # el trabajo ya terminó: su resultado no cambia por no poder avisarlo
            log.warning("No se pudo registrar el fin de la ejecución en el Control Room: %s", error)

    def _send_progress(self) -> None:
        if self.run_id is None:
            return
        try:
            self.outbox.client.call("POST", f"runs/{quote(self.run_id, safe='')}/progress",
                                    {"progress": self.progress_now})
        except ControlRoomAnswerError as error:
            if error.error == "ejecucion_terminada":
                if self._stop.is_set():
                    return  # la cerró este mismo robot mientras salía el aviso
                if not self.ended.is_set():
                    log.error("El Control Room dio por terminada esta ejecución: no se toman más ítems")
                self.ended.set()
            else:
                log.warning("El Control Room no aceptó el avance de la ejecución: %s", error)
        except ControlRoomError as error:
            log.warning("No se pudo avisar el avance al Control Room: %s", error)

    def _beat(self) -> None:
        while not self._stop.is_set():
            self._news.wait(self._heartbeat_s)
            self._news.clear()
            if not self._stop.is_set():
                try:
                    self._send_progress()
                except Exception:  # sin este hilo, el Control Room daría la ejecución por cortada
                    log.exception("No se pudo avisar que la ejecución sigue en curso")

    def check(self) -> None:
        """``RunEndedError`` si el Control Room dio por terminada la ejecución."""
        if self.ended.is_set():
            raise RunEndedError("El Control Room dio por terminada esta ejecución")
