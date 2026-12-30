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
tiene que servirle a esa versión. Si la cola ya vive allá y en la máquina hay una base que no es la que pasó (alguien
volvió a una versión anterior y siguió trabajando), tampoco: el agente lo dice, la deja donde está y el robot no trabaja
hasta que una persona decida (``queue_left_here``).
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
from rpa_core.queue import RequestRecord
from rpa_core.queue.reader import QueueNotFoundError, QueueReader
from rpa_core.timeutil import Clock, SystemClock, to_local

log = logging.getLogger(__name__)

KEEP_DAYS = 30
LISTED = 1000
"""Cuántas solicitudes entrega de una vez el Control Room, como máximo (contrato, ``GET /queue/requests``)."""
MIGRATED = re.compile(r"\.migrada-(\d{8})(?:-\d+)?$")
Hook = Callable[[], None]


def queue_state(client: ControlRoomClient) -> dict[str, Any] | None:
    """El estado de la cola en el Control Room, o ``None`` si es un Control Room anterior (no conoce la ruta)."""
    try:
        return client.call("GET", "queue/state")
    except ControlRoomAnswerError as error:
        if error.status in (404, 405):
            return None
        raise


def queue_left_here(client: ControlRoomClient, queue_db: Path, queue_name: str,
                    state: dict[str, Any] | None = None) -> str | None:
    """Por qué no se puede trabajar con la cola del Control Room: en la máquina hay una base que no es la que pasó.
    ``None`` si no hay ninguna, si es la que pasó o si la cola todavía no vive allá.

    Después del paso la máquina queda sin base. La que pasó puede seguir ahí un momento (el paso se cortó antes de
    renombrarla): es la misma y llega justo hasta donde llegaba entonces. Cualquier otra la usó una versión anterior del
    robot después del paso. Lo que hizo con ella no está en el Control Room, donde esos ítems siguen Pendiente: el robot
    los haría de nuevo en el sistema de destino. Por eso no se trabaja, y qué cola vale lo decide una persona."""
    if not queue_db.is_file():
        return None
    state = state if state is not None else queue_state(client)
    if state is None or not state.get("central"):
        return None
    try:
        with QueueReader(queue_db, queue_name).snapshot() as snapshot:
            requests, last, db_id = snapshot.requests(), snapshot.last_hist_id(), snapshot.db_id()
    except QueueNotFoundError:
        return None
    except sqlite3.Error as error:  # dañada, o tomada por otro programa: se mira de nuevo en el ciclo siguiente
        if not queue_db.is_file():  # el agente la renombró mientras tanto: era la que pasó
            return None
        return (f"No se pudo leer la cola que hay en esta máquina, en {queue_db.name} ({error}). La del robot ya vive"
                " en el Control Room: no se trabaja hasta saber qué trae esa.")
    if not requests:
        return None
    passed = last == int(state.get("queue_hist_id") or 0)
    known_db = state.get("queue_db_id")
    if passed and known_db is not None and known_db == db_id:
        return None
    unknown = [request.request_ref for request in _unknown(client, requests)]
    if passed and known_db is None and not unknown:  # un Control Room que no dice de qué base vino su cola
        return None
    what = (f"tiene {len(unknown)} solicitud(es) que el Control Room no conoce ({', '.join(unknown[:5])}"
            f"{'…' if len(unknown) > 5 else ''})" if unknown else "siguió cambiando después de pasar al Control Room")
    return (f"En esta máquina hay otra cola, en {queue_db.name}, y {what}: la usó una versión anterior del robot. No se"
            " trabaja hasta que alguien decida cuál vale, porque lo que hizo esa versión se haría otra vez.")


def _unknown(client: ControlRoomClient, requests: Sequence[RequestRecord]) -> list[RequestRecord]:
    """Las solicitudes que el Control Room no tiene. Trae las últimas de una vez, porque el agente mira en cada ciclo;
    solo si no caben todas pregunta una por una por las que no salieron."""
    listed = client.call("GET", f"queue/requests?limit={LISTED}").get("requests") or []
    known = {str(item.get("request_id")) for item in listed}
    missing = [request for request in requests if request.request_id not in known]
    return missing if len(listed) < LISTED else [item for item in missing if not _known(client, item.request_id)]


def _known(client: ControlRoomClient, request_id: str) -> bool:
    try:
        return bool(client.call("GET", f"queue/requests/{quote(request_id, safe='')}").get("request"))
    except ControlRoomAnswerError as error:
        if error.status == 404:
            return False
        raise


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
    """Por qué el robot no trabaja: en la máquina quedó otra cola (``queue_left_here``). ``None``: no quedó ninguna. El
    agente lo dice en su latido y vuelve a mirar en cada ciclo, hasta que alguien la saque."""

    def run(self) -> bool:
        """Pasa la cola si hace falta y deja la máquina sin bases de la cola. ``True`` si la cola vive en el Control
        Room; ``False`` si el Control Room es anterior (se sigue con la copia). Las fallas salen como excepciones: el
        agente lo intenta de nuevo en el ciclo siguiente."""
        state = queue_state(self.client)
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
        elif problem := queue_left_here(self.client, self.queue_db, self.queue_name, state):
            if problem != self.stranded:
                log.error("%s", problem)
            self.stranded = problem
            self.cleanup()
            return True
        self.stranded = None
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

    def _mark(self) -> tuple[int, str | None]:
        try:
            with QueueReader(self.queue_db, self.queue_name).snapshot() as snapshot:
                return snapshot.last_hist_id(), snapshot.db_id()
        except QueueNotFoundError:
            return 0, None

    def cleanup(self) -> list[Path]:
        """Borra las bases renombradas hace más de 30 días. Una que no se deja borrar queda para la próxima."""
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
                try:
                    if datetime.strptime(found[1], "%Y%m%d").date() < limit:  # noqa: DTZ007 - solo la fecha
                        path.unlink(missing_ok=True)
                        removed.append(path)
                except ValueError:  # no es una fecha
                    continue
                except OSError as error:
                    log.warning("No se pudo borrar el respaldo %s: %s", path.name, error)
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
