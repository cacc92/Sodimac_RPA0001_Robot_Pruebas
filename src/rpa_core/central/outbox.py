"""El buzón de envíos: lo único que queda en la máquina del robot con la cola en el Control Room.

Cada cambio que el robot ya hizo (un resultado, un avance, el cierre de una ejecución) se anota primero aquí y sale
de inmediato al Control Room con su clave (``Idempotency-Key``). Si el Control Room responde, se borra del buzón; si no
responde (se cayó, se cortó la red, se agotó el tiempo de espera), queda guardado y sale apenas responda, en el mismo
orden y con la misma clave: el Control Room nunca lo aplica dos veces ni se pierde. Mientras quede algo pendiente, todo
lo nuevo espera detrás, así el orden se respeta. En operación normal está vacío: no es una cola.

Lo que no es un resultado ya ocurrido (leer, tomar el siguiente ítem, la marca antes de un clic irreversible) no pasa
por aquí: o el Control Room responde en ese momento, o el robot no sigue (``send_now``).

Si el Control Room responde que un envío pendiente ya no sirve (por ejemplo, el ítem cambió), ese envío pasa a la
tabla ``rechazado`` con el motivo y queda en el log como error, para que una persona lo revise.
"""

from __future__ import annotations

import json
import logging
import sqlite3
import time
import uuid
from collections.abc import Callable, Iterator
from contextlib import closing, contextmanager
from pathlib import Path
from typing import Any

from rpa_core.agent.client import (
    ControlRoomAnswerError,
    ControlRoomAuthError,
    ControlRoomClient,
    ControlRoomUnavailableError,
)
from rpa_core.central.errors import QueuedWriteError
from rpa_core.timeutil import Clock, SystemClock, to_iso

log = logging.getLogger(__name__)

SCHEMA = """
CREATE TABLE IF NOT EXISTS envio (
    seq          INTEGER PRIMARY KEY AUTOINCREMENT,
    clave        TEXT NOT NULL UNIQUE,
    metodo       TEXT NOT NULL,
    ruta         TEXT NOT NULL,
    cuerpo       TEXT,
    creado       TEXT NOT NULL,
    intentos     INTEGER NOT NULL DEFAULT 0,
    ultimo_error TEXT
);
CREATE TABLE IF NOT EXISTS rechazado (
    seq       INTEGER PRIMARY KEY AUTOINCREMENT,
    clave     TEXT NOT NULL,
    metodo    TEXT NOT NULL,
    ruta      TEXT NOT NULL,
    cuerpo    TEXT,
    creado    TEXT NOT NULL,
    rechazado TEXT NOT NULL,
    error     TEXT NOT NULL
)
"""
RETRY_DELAYS_S = (1.0, 3.0)
"""Reintentos rápidos antes de dejar un envío en el buzón: un corte breve de red no detiene al robot."""


class Outbox:
    def __init__(self, path: Path, client: ControlRoomClient, *, clock: Clock | None = None,
                 sleep: Callable[[float], None] = time.sleep,
                 retry_delays_s: tuple[float, ...] = RETRY_DELAYS_S) -> None:
        self.path = path
        self.client = client
        self._clock = clock or SystemClock()
        self._sleep = sleep
        self._retry_delays_s = retry_delays_s
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with closing(self._connect()) as connection:
            for statement in SCHEMA.split(";"):
                if statement.strip():
                    connection.execute(statement)

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self.path, timeout=10, isolation_level=None)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA journal_mode = WAL")
        connection.execute("PRAGMA synchronous = FULL")
        return connection

    @contextmanager
    def _transaction(self) -> Iterator[sqlite3.Connection]:
        with closing(self._connect()) as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                yield connection
            except BaseException:
                connection.execute("ROLLBACK")
                raise
            connection.execute("COMMIT")

    def pending(self) -> int:
        with closing(self._connect()) as connection:
            return int(connection.execute("SELECT COUNT(*) FROM envio").fetchone()[0])

    def rejected(self) -> list[dict[str, Any]]:
        with closing(self._connect()) as connection:
            return [dict(row) for row in connection.execute("SELECT * FROM rechazado ORDER BY seq")]

    # --- envíos ----------------------------------------------------------------------------------------------------

    def write(self, method: str, resource: str, body: dict[str, Any] | None = None, *,
              key: str | None = None) -> dict[str, Any]:
        """Un cambio ya ocurrido: se anota en el buzón y sale de inmediato. Si el Control Room no responde, queda en
        el buzón y levanta ``QueuedWriteError``; si responde que no se puede, levanta su error y no queda nada."""
        key = key or uuid.uuid4().hex
        if self.pending():
            self.flush()
        if self.pending():
            self._store(key, method, resource, body)
            raise QueuedWriteError("El Control Room no responde: el cambio quedó en el buzón y sale apenas responda",
                                   detail=f"{method} {resource.split('?', 1)[0]}")
        self._store(key, method, resource, body)
        try:
            answer = self._deliver(method, resource, body, key)
        except ControlRoomAnswerError:
            self._remove(key)
            raise
        except ControlRoomAuthError:
            raise  # queda en el buzón hasta que se corrija el token
        except ControlRoomUnavailableError as error:
            self._note_failure(key, error)
            raise QueuedWriteError("El Control Room no responde: el cambio quedó en el buzón y sale apenas responda",
                                   detail=error.detail) from error
        self._remove(key)
        return answer

    def send_now(self, method: str, resource: str, body: dict[str, Any] | None = None, *,
                 key: str | None = None) -> dict[str, Any]:
        """Sin buzón: o el Control Room responde ahora, o ``ControlRoomUnavailableError``. Antes entrega lo pendiente:
        con algo en el buzón, lo que se lee podría no estar al día."""
        if self.pending():
            self.flush()
        if self.pending():
            raise ControlRoomUnavailableError("Hay cambios en el buzón que el Control Room todavía no recibe")
        if method != "GET":
            key = key or uuid.uuid4().hex
        return self._deliver(method, resource, body, key)

    def flush(self) -> int:
        """Entrega lo pendiente, en orden. Se detiene en el primero que no sale (el Control Room no responde) y
        devuelve cuántos entregó; los que el Control Room rechaza pasan a ``rechazado``."""
        delivered = 0
        while True:
            with closing(self._connect()) as connection:
                row = connection.execute("SELECT * FROM envio ORDER BY seq LIMIT 1").fetchone()
            if row is None:
                return delivered
            body = json.loads(row["cuerpo"]) if row["cuerpo"] else None
            try:
                self._deliver(row["metodo"], row["ruta"], body, row["clave"], retry=False)
            except ControlRoomAnswerError as error:
                self._reject(row, error)
            except ControlRoomAuthError:
                return delivered
            except ControlRoomUnavailableError as error:
                self._note_failure(row["clave"], error)
                return delivered
            else:
                self._remove(row["clave"])
            delivered += 1

    # --- detalle -----------------------------------------------------------------------------------------------------

    def _deliver(self, method: str, resource: str, body: dict[str, Any] | None, key: str | None, *,
                 retry: bool = True) -> dict[str, Any]:
        delays = self._retry_delays_s if retry else ()
        for delay in (*delays, None):
            try:
                return self.client.call(method, resource, body, key=key)
            except ControlRoomAnswerError:
                raise
            except ControlRoomAuthError:
                raise
            except ControlRoomUnavailableError:
                if delay is None:
                    raise
                self._sleep(delay)
        raise AssertionError("inalcanzable")  # pragma: no cover

    def _store(self, key: str, method: str, resource: str, body: dict[str, Any] | None) -> None:
        with self._transaction() as connection:
            connection.execute(
                "INSERT OR IGNORE INTO envio (clave, metodo, ruta, cuerpo, creado) VALUES (?, ?, ?, ?, ?)",
                (key, method, resource, json.dumps(body, ensure_ascii=False, default=str) if body is not None else None,
                 to_iso(self._clock.now())))

    def _remove(self, key: str) -> None:
        with self._transaction() as connection:
            connection.execute("DELETE FROM envio WHERE clave = ?", (key,))

    def _note_failure(self, key: str, error: Exception) -> None:
        with self._transaction() as connection:
            connection.execute("UPDATE envio SET intentos = intentos + 1, ultimo_error = ? WHERE clave = ?",
                               (str(error)[:500], key))

    def _reject(self, row: sqlite3.Row, error: ControlRoomAnswerError) -> None:
        log.error("El Control Room rechazó un envío del buzón (%s %s): %s. Queda en el buzón como rechazado para "
                  "revisarlo.", row["metodo"], row["ruta"].split("?", 1)[0], error)
        with self._transaction() as connection:
            connection.execute(
                "INSERT INTO rechazado (clave, metodo, ruta, cuerpo, creado, rechazado, error)"
                " VALUES (?, ?, ?, ?, ?, ?, ?)",
                (row["clave"], row["metodo"], row["ruta"], row["cuerpo"], row["creado"], to_iso(self._clock.now()),
                 f"{error.error}: {error.detail or error}"[:2000]))
            connection.execute("DELETE FROM envio WHERE clave = ?", (row["clave"],))
