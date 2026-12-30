"""El paso de la cola al Control Room: lo hace el agente de los robots 2.0 una sola vez, solo.

1. Pregunta al Control Room si la cola ya vive allá (``GET /queue/state``). Un Control Room anterior no conoce esa ruta:
   el agente sigue mandando la copia como antes.
2. Si no vive allá: con el candado del trabajo tomado (ninguna ejecución corre), manda lo último de la copia (el ciclo
   de siempre) y pide ``POST /queue/adopt`` con el último ``hist_id`` de la base y su identidad. El Control Room revisa
   que su copia esté completa y desde ahí la cola es suya.
3. Con la cola allá, sube lo que solo está en la máquina (los ganchos de cada robot: por ejemplo, sus archivos o los
   datos completos de los ítems; repetirlos no cambia nada) y renombra las bases viejas a ``<nombre>.migrada-AAAAMMDD``
   como respaldo. A los 30 días las borra.

Mientras espera pasar, la base no se toca: una ejecución de la versión anterior puede estar usándola, y el respaldo
tiene que servirle a esa versión. Si la cola ya vive allá y en la máquina aparece otra con solicitudes que el Control
Room no tiene (alguien volvió a una versión anterior y siguió trabajando), tampoco: el agente lo dice y la deja donde
está.
"""

from __future__ import annotations

import contextlib
import logging
import os
import re
import sqlite3
from collections.abc import Callable, Sequence
from contextlib import AbstractContextManager, closing
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import quote

from rpa_core.agent.client import ControlRoomAnswerError, ControlRoomClient
from rpa_core.locks import single_instance
from rpa_core.queue.reader import QueueNotFoundError, QueueReader
from rpa_core.timeutil import Clock, SystemClock, to_local

log = logging.getLogger(__name__)

KEEP_DAYS = 30
MIGRATED = re.compile(r"\.migrada-(\d{8})(?:-\d+)?$")
Hook = Callable[[], None]


@dataclass
class Adoption:
    client: ControlRoomClient
    queue_db: Path
    queue_name: str
    control_db: Path
    lock_path: Path
    sync: Callable[[], Any]
    """Manda lo último de la copia (el ciclo del agente de antes)."""
    hooks: Sequence[Hook] = ()
    """Lo que el robot sube de su máquina después del paso; repetirlo no cambia nada."""
    retire: Sequence[Path] = ()
    """Otras bases del robot que dejan de usarse (por ejemplo, ``personales.db``)."""
    clock: Clock = field(default_factory=SystemClock)
    lock: Callable[..., AbstractContextManager[None]] = single_instance
    stranded: str | None = None
    """Por qué quedó en la máquina una cola que no está en el Control Room (``None``: no quedó ninguna). El agente lo
    dice en su latido: alguien tiene que decidir qué hacer con esos casos."""

    def state(self) -> dict[str, Any] | None:
        """El estado de la cola en el Control Room, o ``None`` si es un Control Room anterior (no conoce la ruta)."""
        try:
            return self.client.call("GET", "queue/state")
        except ControlRoomAnswerError as error:
            if error.status in (404, 405):
                return None
            raise

    def run(self) -> bool:
        """Pasa la cola si hace falta y deja la máquina sin bases de la cola. ``True`` si la cola vive en el Control
        Room; ``False`` si el Control Room es anterior (se sigue con la copia). Las fallas salen como excepciones: el
        agente lo intenta de nuevo en el ciclo siguiente."""
        state = self.state()
        if state is None:
            return False
        if not state.get("central"):
            with self.lock(self.lock_path, what="el trabajo del robot"):
                up_to, db_id = 0, None
                if self.queue_db.is_file():
                    self.sync()
                    up_to, db_id = self._mark()
                self.client.call("POST", "queue/adopt", {"up_to_hist_id": up_to, "db_id": db_id})
                log.info("La cola pasó al Control Room: desde ahora el robot la lee y la escribe allá")
        elif unknown := self._unknown():
            self.stranded = (f"En esta máquina hay una cola con {len(unknown)} solicitud(es) que el Control Room no"
                             f" tiene ({', '.join(unknown[:5])}{'…' if len(unknown) > 5 else ''}): la creó una versión"
                             f" anterior del robot después de pasar la cola. No se trabajan y quedaron en"
                             f" {self.queue_db.name}, sin tocar.")
            log.error("%s", self.stranded)
            self.cleanup()
            return True
        leftovers = [path for path in (self.queue_db, self.control_db, *self.retire) if path.is_file()]
        if leftovers:
            for hook in self.hooks:
                hook()
            for path in leftovers:
                _retire(path, to_local(self.clock.now()).strftime("%Y%m%d"))
            log.info("Bases viejas renombradas como respaldo por %s días: %s", KEEP_DAYS,
                     ", ".join(path.name for path in leftovers))
        self.cleanup()
        return True

    def _unknown(self) -> list[str]:
        """Las solicitudes de la base de la máquina que el Control Room no tiene, cuando la cola ya vive allá.

        Una base que solo faltaba renombrar (el paso se cortó justo ahí) las tiene todas allá. Si falta alguna, es otra
        base: la creó una versión anterior del robot, a la que se volvió después del paso."""
        if not self.queue_db.is_file():
            return []
        try:
            with QueueReader(self.queue_db, self.queue_name).snapshot() as snapshot:
                requests = snapshot.requests()
        except QueueNotFoundError:
            return []
        return [request.request_ref for request in requests if not self._known(request.request_id)]

    def _known(self, request_id: str) -> bool:
        try:
            return bool(self.client.call("GET", f"queue/requests/{quote(request_id, safe='')}").get("request"))
        except ControlRoomAnswerError as error:
            if error.status == 404:
                return False
            raise

    def _mark(self) -> tuple[int, str | None]:
        try:
            with QueueReader(self.queue_db, self.queue_name).snapshot() as snapshot:
                return snapshot.last_hist_id(), snapshot.db_id()
        except QueueNotFoundError:
            return 0, None

    def cleanup(self) -> list[Path]:
        """Borra las bases renombradas hace más de 30 días."""
        removed: list[Path] = []
        limit = to_local(self.clock.now()).date() - timedelta(days=KEEP_DAYS)
        folders = {path.parent for path in (self.queue_db, self.control_db, *self.retire)}
        for folder in folders:
            if not folder.is_dir():
                continue
            for path in folder.iterdir():
                found = MIGRATED.search(path.name)
                if found is None:
                    continue
                with contextlib.suppress(ValueError):
                    if datetime.strptime(found[1], "%Y%m%d").date() < limit:  # noqa: DTZ007 - solo la fecha
                        path.unlink(missing_ok=True)
                        removed.append(path)
        return removed


def _retire(path: Path, stamp: str) -> Path:
    """Deja la base sin su diario de WAL y la renombra como respaldo."""
    with contextlib.suppress(sqlite3.Error), closing(sqlite3.connect(path)) as connection:
        connection.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    target = path.with_name(f"{path.name}.migrada-{stamp}")
    number = 2
    while target.exists():
        target = path.with_name(f"{path.name}.migrada-{stamp}-{number}")
        number += 1
    os.replace(path, target)
    for suffix in ("-wal", "-shm"):
        path.with_name(path.name + suffix).unlink(missing_ok=True)
    return target
