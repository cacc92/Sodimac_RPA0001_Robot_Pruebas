"""El registro técnico del robot, también en el Control Room.

``ControlRoomLogHandler`` es un manejador más de ``logging``: cada línea que va a ``logs/<componente>.jsonl`` (con el
mismo formato y ya sin secretos) se manda al Control Room en lotes, cada pocos segundos o cada 500 líneas, por
``POST /logs``. Las líneas de una ejecución van con su ``run_id``; las del agente, sin él. Si el Control Room no
responde, las guarda en memoria (hasta 20.000) y las manda después; si se pasan, descarta las más antiguas y lo dice.
La copia en la máquina no cambia.
"""

from __future__ import annotations

import collections
import json
import logging
import threading
import uuid
from typing import Any

from rpa_core.agent.client import ControlRoomAnswerError, ControlRoomClient, ControlRoomError
from rpa_core.logs import JsonFormatter

EVERY_S = 5.0
BATCH_LINES = 500
KEEP_LINES = 20_000
_OWN = "rpa_core.central.logs"


class ControlRoomLogHandler(logging.Handler):
    def __init__(self, client: ControlRoomClient, component: str, *, run_id: str | None = None,
                 every_s: float = EVERY_S, batch_lines: int = BATCH_LINES, keep_lines: int = KEEP_LINES) -> None:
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
        """Las líneas que siguen son de esta ejecución (o del componente, con ``None``)."""
        self.send()
        self.run_id = run_id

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
        self._stop.set()
        self._wake.set()
        self.send()
        super().close()


def _fit(line: dict[str, Any]) -> dict[str, Any]:
    """La línea dentro de los topes del contrato (si no, el Control Room rechazaría todo el lote)."""
    for name, limit in (("msg", 20_000), ("exc", 50_000), ("logger", 200), ("component", 40)):
        value = line.get(name)
        if isinstance(value, str) and len(value) > limit:
            line[name] = value[: limit - 1] + "…"
    if "ctx" in line and len(json.dumps(line["ctx"], ensure_ascii=False, default=str).encode()) > 8 * 1024:
        line["ctx"] = {"recortado": True}
    return line
