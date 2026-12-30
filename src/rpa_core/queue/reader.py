"""Lectura de la cola sin escribir nunca: para el agente del Control Room y otras consultas externas.

- Abre la base en solo lectura (``rpa_core.dbutil.open_read_only``): funciona mientras el robot
  trabaja (en WAL los lectores no bloquean al que escribe) y nunca cambia nada.
- ``snapshot`` abre una sola transacción de lectura: todo lo que se lee dentro ve el mismo estado de
  la base, aunque el robot escriba mientras tanto.
- Si la base todavía no existe, no la crea: levanta ``QueueNotFoundError``.
- Dice hasta qué ``hist_id`` llega la base y cuál es (``last_hist_id``, ``db_id``): con eso el Control Room
  nota que la base se creó de nuevo y vuelve a pedir la cola completa.
- Conoce las tablas de ``work_queue``: si cambian, este módulo cambia con ellas. Lee también una base de la
  versión 2 (sin datos personales ni ``queue_meta``): el agente puede partir antes de que el robot la migre.
"""

from __future__ import annotations

import sqlite3
from collections.abc import Iterator, Sequence
from contextlib import contextmanager, suppress
from pathlib import Path
from typing import Any

from rpa_core.dbutil import has_table, open_read_only
from rpa_core.errors import EnvironmentNotReadyError
from rpa_core.queue.work_queue import _MAX_PARAMS, ItemRecord, RequestRecord, _db_identity, _item, _request


class QueueNotFoundError(EnvironmentNotReadyError):
    """La base de la cola todavía no existe (el robot no ha cargado ningún archivo en esta máquina)."""

    code = "COLA_NO_EXISTE"


class QueueReader:
    """Cola ``queue_name`` de la base ``db_path``, en solo lectura."""

    def __init__(self, db_path: Path, queue_name: str) -> None:
        self.db_path = db_path
        self.queue_name = queue_name

    @contextmanager
    def snapshot(self) -> Iterator[QueueSnapshot]:
        if not self.db_path.is_file():
            raise QueueNotFoundError("La base de la cola no existe todavía", detail=self.db_path.name)
        connection = open_read_only(self.db_path)
        try:
            connection.execute("BEGIN")
            yield QueueSnapshot(connection, self.queue_name)
        finally:
            with suppress(sqlite3.Error):
                connection.execute("ROLLBACK")
            connection.close()


class QueueSnapshot:
    """Vista consistente de la cola dentro de una transacción de lectura."""

    def __init__(self, connection: sqlite3.Connection, queue_name: str) -> None:
        self._connection = connection
        self.queue_name = queue_name
        self._ready = has_table(connection, "queue_item")

    def schema(self) -> int:
        """Versión de las tablas de la cola (``PRAGMA user_version``)."""
        return int(self._connection.execute("PRAGMA user_version").fetchone()[0])

    def last_hist_id(self) -> int:
        """El mayor ``hist_id`` que entregó la base, aunque su fila ya no esté (0 si todavía no hay bitácora).

        Sale de ``sqlite_sequence``: ``item_history`` es ``AUTOINCREMENT``, así que para la misma base nunca
        baja. Es de toda la base, no solo de esta cola, porque los ``hist_id`` los numera la base. Si el Control
        Room tiene una marca mayor, su copia viene de otra base (contrato, ``queue_last_hist_id``).
        """
        if not self._ready:
            return 0
        top = 0
        if has_table(self._connection, "sqlite_sequence"):
            row = self._connection.execute("SELECT seq FROM sqlite_sequence WHERE name = 'item_history'").fetchone()
            top = int(row[0] or 0) if row is not None else 0
        latest = self._connection.execute("SELECT MAX(hist_id) FROM item_history").fetchone()[0]
        return max(top, int(latest or 0))

    def db_id(self) -> str | None:
        """Identidad de la base: la guardada en ``queue_meta`` o, si no hay, el SHA-256 de la primera fila de su
        bitácora (``None`` si todavía no hay bitácora).

        No cambia mientras sea la misma base, aunque se copie a otra máquina: la bitácora solo crece y, antes de
        borrar sus filas con una solicitud vencida (plazos de los datos personales), ``WorkQueue`` guarda la
        identidad en ``queue_meta``. Una base creada de nuevo tiene otra: cada ``item_uid`` lleva el ``request_id``
        al azar de su solicitud (contrato, ``queue_db_id``).
        """
        if not self._ready:
            return None
        return _db_identity(self._connection)

    def requests(self) -> list[RequestRecord]:
        """Todas las solicitudes de la cola, de la más antigua a la más reciente."""
        if not self._ready:
            return []
        rows = self._connection.execute(
            "SELECT * FROM request WHERE queue = ? ORDER BY received_at, request_ref", (self.queue_name,)
        ).fetchall()
        return [_request(row) for row in rows]

    def history_after(self, hist_id: int, limit: int) -> list[dict[str, Any]]:
        """Filas de la bitácora con ``hist_id`` mayor al indicado, en orden y como máximo ``limit``.

        Solo las de ítems que existen en esta cola (la bitácora de un ítem borrado a mano se omite).
        """
        if not self._ready:
            return []
        rows = self._connection.execute(
            "SELECT h.hist_id, h.item_uid, h.at, h.actor, h.event, h.status_before, h.status_after, h.detail"
            " FROM item_history h JOIN queue_item q ON q.item_uid = h.item_uid"
            " WHERE q.queue = ? AND h.hist_id > ? ORDER BY h.hist_id LIMIT ?",
            (self.queue_name, hist_id, limit),
        ).fetchall()
        return [dict(row) for row in rows]

    def items(self, item_uids: Sequence[str] | None = None) -> list[ItemRecord]:
        """Los ítems pedidos, en el mismo orden (los que no existen se omiten); sin lista, todos."""
        if self._ready and item_uids is None:
            rows = self._connection.execute("SELECT * FROM queue_item WHERE queue = ? ORDER BY item_id",
                                            (self.queue_name,)).fetchall()
            return [_item(row) for row in rows]
        if not self._ready or not item_uids:
            return []
        found: dict[str, ItemRecord] = {}
        unique = list(dict.fromkeys(item_uids))
        for start in range(0, len(unique), _MAX_PARAMS):
            chunk = unique[start:start + _MAX_PARAMS]
            marks = ", ".join("?" for _ in chunk)
            rows = self._connection.execute(
                f"SELECT * FROM queue_item WHERE queue = ? AND item_uid IN ({marks})",  # noqa: S608 - solo marcas ?
                (self.queue_name, *chunk),
            ).fetchall()
            found.update((row["item_uid"], _item(row)) for row in rows)
        return [found[uid] for uid in unique if uid in found]
