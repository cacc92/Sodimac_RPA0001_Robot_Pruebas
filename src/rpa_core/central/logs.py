"""El registro técnico del robot, también en el Control Room.

``ControlRoomLogHandler`` es un manejador más de ``logging``: cada línea que va a ``logs/<componente>.jsonl`` (con el
mismo formato y ya sin secretos) se manda al Control Room en lotes, cada pocos segundos o cada 500 líneas, por
``POST /logs``. Las líneas de una ejecución van con su ``run_id``; las del agente, sin él. Si el Control Room no
responde, las guarda en memoria (hasta 20.000) y las manda después; si se pasan, descarta las más antiguas y lo dice.
La copia en la máquina no cambia.

Mientras corre una ejecución (``set_run`` con su ``run_id``), lo que el robot escribe en la consola (``print``: por
ejemplo, el resultado de cada ítem) también llega a su registro, línea por línea, con el logger ``consola`` y nivel
INFO, sin secretos. En la consola se sigue viendo igual. Así, desde el Control Room se ve lo que hizo la ejecución en
cada paso, aunque el proceso lo escriba con ``print`` y no con ``logging``.
"""

from __future__ import annotations

import collections
import json
import logging
import sys
import threading
import uuid
from typing import Any, TextIO

from rpa_core.agent.client import ControlRoomAnswerError, ControlRoomClient, ControlRoomError
from rpa_core.logs import JsonFormatter

EVERY_S = 5.0
BATCH_LINES = 500
KEEP_LINES = 20_000
_OWN = "rpa_core.central.logs"
CONSOLE_LOGGER = "consola"
"""El logger de las líneas que la ejecución escribió en la consola."""


class ControlRoomLogHandler(logging.Handler):
    def __init__(self, client: ControlRoomClient, component: str, *, run_id: str | None = None,
                 every_s: float = EVERY_S, batch_lines: int = BATCH_LINES, keep_lines: int = KEEP_LINES,
                 capture_console: bool = True) -> None:
        super().__init__(logging.DEBUG)
        self.client = client
        self.component = component
        self.run_id = run_id
        self._formatter = JsonFormatter(component)
        self._lines: collections.deque[tuple[str | None, dict[str, Any]]] = collections.deque()
        self._lock = threading.Lock()
        self._sending = threading.Lock()  # un envío a la vez: el hilo y el cierre no mandan el mismo lote dos veces
        self._every_s = every_s
        self._batch_lines = batch_lines
        self._keep_lines = keep_lines
        self._dropped = 0
        self.capture_console = capture_console
        """Si las líneas de la consola de cada ejecución también van a su registro."""
        self._console: _ConsoleTee | None = None
        self._stop = threading.Event()
        self._wake = threading.Event()
        self._thread = threading.Thread(target=self._loop, name="registro-control-room", daemon=True)
        self._thread.start()

    def emit(self, record: logging.LogRecord) -> None:
        if record.name.startswith(_OWN):
            return
        try:
            line = _fit(json.loads(self._formatter.format(record)))
        except Exception:  # un registro que no se puede formatear no detiene al robot
            return
        with self._lock:
            self._lines.append((self.run_id, line))
            while len(self._lines) > self._keep_lines:
                self._lines.popleft()
                self._dropped += 1
            if len(self._lines) >= self._batch_lines:
                self._wake.set()

    def set_run(self, run_id: str | None) -> None:
        """Las líneas que siguen son de esta ejecución (o del componente, con ``None``). Con una ejecución, la consola
        también va a su registro hasta ``set_run(None)`` o ``close``."""
        self._release_console()
        self.send()
        self.run_id = run_id
        if run_id is not None and self.capture_console:
            self._console = _ConsoleTee(sys.stdout, self)
            sys.stdout = self._console

    def console_line(self, text: str) -> None:
        """Una línea que la ejecución escribió en la consola, como una línea más de su registro."""
        if not text.strip():
            return
        record = logging.LogRecord(CONSOLE_LOGGER, logging.INFO, __file__, 0, text.rstrip(), None, None)
        self.handle(record)

    def _release_console(self) -> None:
        """Deja la consola como estaba (con lo que quedó a medio escribir, como una línea más)."""
        tee, self._console = self._console, None
        if tee is None:
            return
        tee.finish()
        if sys.stdout is tee:
            sys.stdout = tee.stream

    def send(self) -> bool:
        """Manda lo que haya, de a lotes de la misma ejecución. ``False`` si el Control Room no respondió."""
        with self._sending:
            return self._send()

    def _send(self) -> bool:
        while True:
            with self._lock:
                if not self._lines:
                    return True
                run_id = self._lines[0][0]
                batch = []
                for owner, line in self._lines:
                    if owner != run_id or len(batch) >= self._batch_lines:
                        break
                    batch.append(line)
                dropped, self._dropped = self._dropped, 0
            if dropped:
                batch.insert(0, {**batch[0], "level": "WARNING", "logger": _OWN,
                                 "msg": f"Se perdieron {dropped} líneas del registro: el Control Room no respondió"})
            try:
                self.client.call("POST", "logs", {"batch_id": uuid.uuid4().hex, "run_id": run_id,
                                                  "component": self.component, "lines": batch})
            except ControlRoomAnswerError:
                logging.getLogger(_OWN).warning("El Control Room rechazó un lote del registro técnico: se descarta")
            except ControlRoomError:
                with self._lock:
                    self._dropped += dropped
                return False
            with self._lock:
                for _ in range(len(batch) - (1 if dropped else 0)):
                    self._lines.popleft()

    def _loop(self) -> None:
        while not self._stop.is_set():
            self._wake.wait(self._every_s)
            self._wake.clear()
            self.send()

    def close(self) -> None:
        """Manda lo que queda (si el Control Room responde) y deja de mandar."""
        self._release_console()
        self._stop.set()
        self._wake.set()
        self.send()
        super().close()


class _ConsoleTee:
    """La consola de una ejecución: escribe igual que antes y además entrega cada línea completa al registro. Sin
    consola (``pythonw``, ``sys.stdout`` en ``None``), las líneas igual van al registro."""

    def __init__(self, stream: TextIO | None, handler: ControlRoomLogHandler) -> None:
        self.stream = stream
        self._handler = handler
        self._pending = ""
        self._lock = threading.Lock()

    def write(self, text: str) -> int:
        written = self.stream.write(text) if self.stream is not None else len(text)
        with self._lock:
            *lines, self._pending = (self._pending + text).split("\n")
        for line in lines:
            self._handler.console_line(line)
        return written

    def flush(self) -> None:
        if self.stream is not None:
            self.stream.flush()

    def finish(self) -> None:
        with self._lock:
            pending, self._pending = self._pending, ""
        self._handler.console_line(pending)

    def __getattr__(self, name: str) -> Any:  # encoding, isatty, fileno…: los de la consola
        return getattr(self.stream, name)


def _fit(line: dict[str, Any]) -> dict[str, Any]:
    """La línea dentro de los topes del contrato (si no, el Control Room rechazaría todo el lote)."""
    for name, limit in (("msg", 20_000), ("exc", 50_000), ("logger", 200), ("component", 40)):
        value = line.get(name)
        if isinstance(value, str) and len(value) > limit:
            line[name] = value[: limit - 1] + "…"
    if "ctx" in line and len(json.dumps(line["ctx"], ensure_ascii=False, default=str).encode()) > 8 * 1024:
        line["ctx"] = {"recortado": True}
    return line
