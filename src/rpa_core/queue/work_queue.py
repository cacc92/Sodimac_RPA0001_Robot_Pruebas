"""Cola de trabajo en SQLite con la semántica de Blue Prism.

- Una solicitud (``request``) agrupa los ítems que llegaron juntos: un correo o un archivo.
- Cada ítem tiene una Key visible, un estatus (Pendiente, Procesando, Completado, No Completado),
  un Tag, la excepción si la hubo y los datos del caso en JSON. Su identidad es solicitud + fila.
- Una solicitud entra completa o no entra: todo se escribe en una sola transacción
  (WAL + synchronous=FULL, así sobrevive a un corte de luz).
- ``item_history`` es una bitácora de solo inserción.
- ``progress`` guarda el avance del trabajo de cada ítem (por ejemplo, el código de la promoción ya
  creada), para retomarlo después de una caída sin repetir pasos que no se pueden deshacer.
- Los instantes se guardan en UTC; la referencia de la solicitud usa la fecha de Chile.
"""

from __future__ import annotations

import json
import sqlite3
import uuid
from collections.abc import Collection, Iterator, Mapping, Sequence
from contextlib import closing, contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from rpa_core.errors import ConfigurationError, RpaError
from rpa_core.timeutil import Clock, SystemClock, to_iso, to_local

PENDING = "Pendiente"
WORKING = "Procesando"
COMPLETED = "Completado"
EXCEPTION = "No Completado"
STATUSES = (PENDING, WORKING, COMPLETED, EXCEPTION)

_MIGRATIONS: dict[int, str] = {
    1: """
    CREATE TABLE request (
        request_id     TEXT PRIMARY KEY,
        request_ref    TEXT NOT NULL UNIQUE,
        queue          TEXT NOT NULL,
        source         TEXT NOT NULL,
        source_name    TEXT NOT NULL,
        content_sha256 TEXT NOT NULL,
        received_at    TEXT NOT NULL,
        original_path  TEXT,
        status         TEXT NOT NULL,
        detail         TEXT,
        meta_json      TEXT NOT NULL DEFAULT '{}'
    );
    CREATE INDEX request_by_hash ON request (queue, content_sha256);

    CREATE TABLE queue_item (
        item_id          INTEGER PRIMARY KEY AUTOINCREMENT,
        item_uid         TEXT NOT NULL UNIQUE,
        queue            TEXT NOT NULL,
        request_id       TEXT NOT NULL REFERENCES request (request_id),
        row_number       INTEGER NOT NULL,
        item_key         TEXT NOT NULL,
        status           TEXT NOT NULL CHECK (status IN ('Pendiente', 'Procesando', 'Completado', 'No Completado')),
        tag              TEXT,
        action           TEXT,
        exception_code   TEXT,
        exception_detail TEXT,
        payload_json     TEXT NOT NULL,
        attempts         INTEGER NOT NULL DEFAULT 0,
        created_at       TEXT NOT NULL,
        started_at       TEXT,
        finished_at      TEXT,
        UNIQUE (request_id, row_number)
    );
    CREATE INDEX queue_item_next ON queue_item (queue, status, item_id);
    CREATE INDEX queue_item_by_key ON queue_item (queue, item_key);

    CREATE TABLE item_history (
        hist_id       INTEGER PRIMARY KEY AUTOINCREMENT,
        item_uid      TEXT NOT NULL,
        at            TEXT NOT NULL,
        actor         TEXT NOT NULL,
        event         TEXT NOT NULL,
        status_before TEXT,
        status_after  TEXT,
        detail        TEXT
    );
    CREATE INDEX item_history_by_item ON item_history (item_uid, hist_id);
    """,
    2: """
    ALTER TABLE queue_item ADD COLUMN progress_json TEXT NOT NULL DEFAULT '{}';
    """,
}


class StaleItemError(RpaError):
    """El ítem cambió desde que se leyó (otra ejecución lo está trabajando)."""

    code = "ITEM_CAMBIADO"


class DuplicateRequestError(RpaError):
    """Ya existe una solicitud con el mismo contenido en la cola."""

    code = "SOLICITUD_DUPLICADA"

    def __init__(self, existing: RequestRecord) -> None:
        super().__init__(f"Este contenido ya se cargó como {existing.request_ref}")
        self.existing = existing


@dataclass(frozen=True)
class NewItem:
    """Un ítem por agregar. Si ya viene cerrado (por ejemplo, datos inválidos), usar ``EXCEPTION``."""

    row_number: int
    key: str
    payload: Mapping[str, Any]
    action: str | None = None
    status: str = PENDING
    tag: str | None = None
    exception_code: str | None = None
    exception_detail: str | None = None


@dataclass(frozen=True)
class RequestRecord:
    request_id: str
    request_ref: str
    queue: str
    source: str
    source_name: str
    content_sha256: str
    received_at: str
    original_path: str | None
    status: str
    detail: str | None
    meta: dict[str, Any]


@dataclass(frozen=True)
class ItemRecord:
    item_id: int
    item_uid: str
    request_id: str
    row_number: int
    key: str
    status: str
    tag: str | None
    action: str | None
    exception_code: str | None
    exception_detail: str | None
    payload: dict[str, Any]
    attempts: int
    created_at: str
    finished_at: str | None
    progress: dict[str, Any] = field(default_factory=dict)
    """Avance del trabajo (lo escribe el proceso con ``update_item``)."""


class WorkQueue:
    """Cola ``queue_name`` en la base ``db_path``. Varias colas pueden compartir la misma base."""

    def __init__(self, db_path: Path, queue_name: str, *, clock: Clock | None = None, actor: str = "LOADER") -> None:
        if not queue_name.strip():
            raise ConfigurationError("La cola necesita un nombre")
        self.db_path = db_path
        self.queue_name = queue_name
        self.actor = actor
        self._clock = clock or SystemClock()
        self._migrate()

    def add_request(
        self,
        *,
        source: str,
        source_name: str,
        content_sha256: str,
        items: Sequence[NewItem],
        original_path: str | None = None,
        status: str = "ENCOLADA",
        detail: str | None = None,
        meta: Mapping[str, Any] | None = None,
        reject_duplicate: bool = False,
    ) -> RequestRecord:
        """Registra la solicitud y todos sus ítems en una sola transacción.

        Con ``reject_duplicate``, si ya hay una solicitud con el mismo ``content_sha256`` levanta
        ``DuplicateRequestError``. La verificación ocurre dentro de la misma transacción que el
        registro, así dos cargas simultáneas del mismo archivo no entran ambas.
        """
        now = self._clock.now()
        received_at = to_iso(now)
        request_id = f"R{uuid.uuid4().hex[:16]}"
        prefix = f"R-{to_local(now):%Y%m%d}-"
        with self._transaction() as connection:
            if reject_duplicate:
                existing = connection.execute(
                    "SELECT * FROM request WHERE queue = ? AND content_sha256 = ? ORDER BY received_at DESC LIMIT 1",
                    (self.queue_name, content_sha256),
                ).fetchone()
                if existing is not None:
                    raise DuplicateRequestError(_request(existing))
            count = connection.execute(
                "SELECT COUNT(*) FROM request WHERE request_ref LIKE ?", (prefix + "%",)
            ).fetchone()[0]
            request_ref = f"{prefix}{count + 1:04d}"
            connection.execute(
                "INSERT INTO request (request_id, request_ref, queue, source, source_name, content_sha256, received_at,"
                " original_path, status, detail, meta_json) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (request_id, request_ref, self.queue_name, source, source_name, content_sha256, received_at,
                 original_path, status, detail, json.dumps(dict(meta or {}), ensure_ascii=False, default=str)),
            )
            for item in items:
                if item.status not in STATUSES:
                    raise ConfigurationError(f"Estatus de ítem inválido: {item.status!r}")
                item_uid = f"{request_id}:{item.row_number}"
                finished_at = received_at if item.status in (COMPLETED, EXCEPTION) else None
                connection.execute(
                    "INSERT INTO queue_item (item_uid, queue, request_id, row_number, item_key, status, tag, action,"
                    " exception_code, exception_detail, payload_json, created_at, finished_at)"
                    " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (item_uid, self.queue_name, request_id, item.row_number, item.key, item.status, item.tag,
                     item.action, item.exception_code, item.exception_detail,
                     json.dumps(dict(item.payload), ensure_ascii=False, default=str), received_at, finished_at),
                )
                connection.execute(
                    "INSERT INTO item_history (item_uid, at, actor, event, status_before, status_after, detail)"
                    " VALUES (?, ?, ?, 'CREADO', NULL, ?, ?)",
                    (item_uid, received_at, self.actor, item.status, item.exception_detail),
                )
        record = self.request(request_id)
        if record is None:  # pragma: no cover - la transacción ya confirmó la solicitud
            raise RuntimeError(f"No se encontró la solicitud recién creada {request_id}")
        return record

    def request(self, request_id: str) -> RequestRecord | None:
        rows = self._query("SELECT * FROM request WHERE request_id = ?", (request_id,))
        return _request(rows[0]) if rows else None

    def update_request(
        self,
        request_id: str,
        *,
        status: str | None = None,
        detail: str | None = None,
        meta: Mapping[str, Any] | None = None,
    ) -> RequestRecord:
        """Actualiza estado, detalle o metadatos (se combinan con los que tenía) de una solicitud."""
        with self._transaction() as connection:
            row = connection.execute(
                "SELECT * FROM request WHERE request_id = ? AND queue = ?", (request_id, self.queue_name)
            ).fetchone()
            if row is None:
                raise ConfigurationError(f"No existe la solicitud {request_id} en la cola {self.queue_name}")
            merged = {**json.loads(row["meta_json"] or "{}"), **dict(meta or {})}
            connection.execute(
                "UPDATE request SET status = ?, detail = ?, meta_json = ? WHERE request_id = ?",
                (status or row["status"], detail if detail is not None else row["detail"],
                 json.dumps(merged, ensure_ascii=False, default=str), request_id),
            )
        record = self.request(request_id)
        if record is None:  # pragma: no cover - la transacción ya confirmó el cambio
            raise RuntimeError(f"No se encontró la solicitud {request_id} recién actualizada")
        return record

    def request_by_ref(self, request_ref: str) -> RequestRecord | None:
        rows = self._query("SELECT * FROM request WHERE request_ref = ? AND queue = ?", (request_ref, self.queue_name))
        return _request(rows[0]) if rows else None

    def find_requests_by_hash(self, content_sha256: str) -> list[RequestRecord]:
        rows = self._query(
            "SELECT * FROM request WHERE queue = ? AND content_sha256 = ? ORDER BY received_at",
            (self.queue_name, content_sha256),
        )
        return [_request(row) for row in rows]

    def requests(self, limit: int = 20) -> list[RequestRecord]:
        rows = self._query(
            "SELECT * FROM request WHERE queue = ? ORDER BY received_at DESC, request_ref DESC LIMIT ?",
            (self.queue_name, limit),
        )
        return [_request(row) for row in rows]

    def items(self, *, request_id: str | None = None, status: str | None = None) -> list[ItemRecord]:
        sql = "SELECT * FROM queue_item WHERE queue = ?"
        params: list[Any] = [self.queue_name]
        if request_id is not None:
            sql += " AND request_id = ?"
            params.append(request_id)
        if status is not None:
            sql += " AND status = ?"
            params.append(status)
        return [_item(row) for row in self._query(sql + " ORDER BY item_id", tuple(params))]

    def item(self, item_uid: str) -> ItemRecord | None:
        rows = self._query("SELECT * FROM queue_item WHERE item_uid = ? AND queue = ?", (item_uid, self.queue_name))
        return _item(rows[0]) if rows else None

    def add_event(self, item_uid: str, event: str, detail: str | None = None, *, actor: str | None = None) -> None:
        """Anota un evento en la bitácora del ítem sin cambiar su estatus (por ejemplo, un ensayo)."""
        with self._transaction() as connection:
            row = connection.execute(
                "SELECT status FROM queue_item WHERE item_uid = ? AND queue = ?", (item_uid, self.queue_name)
            ).fetchone()
            if row is None:
                raise ConfigurationError(f"No existe el ítem {item_uid} en la cola {self.queue_name}")
            connection.execute(
                "INSERT INTO item_history (item_uid, at, actor, event, status_before, status_after, detail)"
                " VALUES (?, ?, ?, ?, ?, ?, ?)",
                (item_uid, to_iso(self._clock.now()), actor or self.actor, event, row["status"], row["status"], detail),
            )

    def update_item(
        self,
        item_uid: str,
        *,
        event: str,
        detail: str | None = None,
        status: str | None = None,
        tag: str | None = None,
        progress: Mapping[str, Any] | None = None,
        exception_code: str | None = None,
        exception_detail: str | None = None,
        actor: str | None = None,
        expect_progress: Mapping[str, Any] | None = None,
        add_attempt: bool = False,
        reset_attempts: bool = False,
    ) -> ItemRecord:
        """Actualiza el ítem y anota el evento en su bitácora, todo en una sola transacción.

        ``progress`` se combina con el avance que ya tenía (las claves con ``None`` se borran). Al
        pasar a Completado o No Completado se registra el término. Con ``expect_progress``, solo
        actualiza si el avance guardado tiene esos valores (``None`` = la clave no existe); si no,
        levanta ``StaleItemError`` sin cambiar nada. Así dos ejecuciones no toman el mismo paso.
        ``reset_attempts`` deja los intentos en 0 (por ejemplo, al reintentar desde el Control Room).
        """
        _check_change(status, add_attempt, reset_attempts)
        now = to_iso(self._clock.now())
        with self._transaction() as connection:
            row = self._locked_row(connection, item_uid)
            merged = json.loads(row["progress_json"] or "{}")
            for key, expected in (expect_progress or {}).items():
                if merged.get(key) != expected:
                    raise StaleItemError(
                        f"El ítem {item_uid} cambió mientras se trabajaba",
                        detail=f"{key}: se esperaba {expected!r} y hay {merged.get(key)!r}",
                    )
            self._apply(connection, row, now, event=event, detail=detail, status=status, tag=tag, progress=progress,
                        exception_code=exception_code, exception_detail=exception_detail, actor=actor,
                        add_attempt=add_attempt, reset_attempts=reset_attempts)
        updated = self.item(item_uid)
        if updated is None:  # pragma: no cover - la transacción ya confirmó el cambio
            raise RuntimeError(f"No se encontró el ítem {item_uid} recién actualizado")
        return updated

    def update_items(
        self,
        item_uids: Sequence[str],
        *,
        event: str,
        detail: str | None = None,
        status: str | None = None,
        tag: str | None = None,
        progress: Mapping[str, Any] | None = None,
        exception_code: str | None = None,
        exception_detail: str | None = None,
        actor: str | None = None,
        only_statuses: Collection[str] | None = None,
        reset_attempts: bool = False,
    ) -> list[ItemRecord]:
        """Aplica el mismo cambio a varios ítems en una sola transacción: todos o ninguno.

        Con ``only_statuses`` solo cambia los ítems cuyo estatus, leído dentro de la transacción, es uno
        de esos; los demás quedan igual. Devuelve los ítems que cambiaron, ya actualizados.
        """
        _check_change(status, False, reset_attempts)
        now = to_iso(self._clock.now())
        changed: list[str] = []
        with self._transaction() as connection:
            for item_uid in dict.fromkeys(item_uids):
                row = self._locked_row(connection, item_uid)
                if only_statuses is not None and row["status"] not in only_statuses:
                    continue
                self._apply(connection, row, now, event=event, detail=detail, status=status, tag=tag,
                            progress=progress, exception_code=exception_code, exception_detail=exception_detail,
                            actor=actor, add_attempt=False, reset_attempts=reset_attempts)
                changed.append(item_uid)
        return [record for record in (self.item(uid) for uid in changed) if record is not None]

    def _locked_row(self, connection: sqlite3.Connection, item_uid: str) -> sqlite3.Row:
        row = connection.execute(
            "SELECT * FROM queue_item WHERE item_uid = ? AND queue = ?", (item_uid, self.queue_name)
        ).fetchone()
        if row is None:
            raise ConfigurationError(f"No existe el ítem {item_uid} en la cola {self.queue_name}")
        return row

    def _apply(
        self,
        connection: sqlite3.Connection,
        row: sqlite3.Row,
        now: str,
        *,
        event: str,
        detail: str | None,
        status: str | None,
        tag: str | None,
        progress: Mapping[str, Any] | None,
        exception_code: str | None,
        exception_detail: str | None,
        actor: str | None,
        add_attempt: bool,
        reset_attempts: bool,
    ) -> None:
        merged = json.loads(row["progress_json"] or "{}")
        for key, value in (progress or {}).items():
            if value is None:
                merged.pop(key, None)
            else:
                merged[key] = value
        new_status = status or row["status"]
        finished_at = now if status in (COMPLETED, EXCEPTION) else row["finished_at"]
        connection.execute(
            "UPDATE queue_item SET status = ?, tag = ?, exception_code = ?, exception_detail = ?,"
            " progress_json = ?, finished_at = ?, attempts = CASE WHEN ? THEN 0 ELSE attempts + ? END"
            " WHERE item_uid = ?",
            (new_status, tag if tag is not None else row["tag"],
             exception_code if exception_code is not None else row["exception_code"],
             exception_detail if exception_detail is not None else row["exception_detail"],
             json.dumps(merged, ensure_ascii=False, default=str), finished_at, 1 if reset_attempts else 0,
             1 if add_attempt else 0, row["item_uid"]),
        )
        connection.execute(
            "INSERT INTO item_history (item_uid, at, actor, event, status_before, status_after, detail)"
            " VALUES (?, ?, ?, ?, ?, ?, ?)",
            (row["item_uid"], now, actor or self.actor, event, row["status"], new_status, detail),
        )

    def history(self, item_uid: str) -> list[dict[str, Any]]:
        """Bitácora del ítem, del evento más antiguo al más reciente."""
        rows = self._query("SELECT * FROM item_history WHERE item_uid = ? ORDER BY hist_id", (item_uid,))
        return [dict(row) for row in rows]

    def counts(self, *, request_id: str | None = None) -> dict[str, int]:
        sql = "SELECT status, COUNT(*) FROM queue_item WHERE queue = ?"
        params: list[Any] = [self.queue_name]
        if request_id is not None:
            sql += " AND request_id = ?"
            params.append(request_id)
        found = dict(self._query(sql + " GROUP BY status", tuple(params)))
        return {status: int(found.get(status, 0)) for status in STATUSES}

    def _connect(self) -> sqlite3.Connection:
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        connection = sqlite3.connect(self.db_path, timeout=10, isolation_level=None)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA journal_mode = WAL")
        connection.execute("PRAGMA synchronous = FULL")
        connection.execute("PRAGMA foreign_keys = ON")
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

    def _query(self, sql: str, params: tuple[Any, ...] = ()) -> list[sqlite3.Row]:
        with closing(self._connect()) as connection:
            return list(connection.execute(sql, params).fetchall())

    def _migrate(self) -> None:
        with self._transaction() as connection:
            version = connection.execute("PRAGMA user_version").fetchone()[0]
            latest = max(_MIGRATIONS)
            if version > latest:
                raise ConfigurationError(
                    f"La base {self.db_path} es de una versión más nueva ({version}) que este robot ({latest})"
                )
            for number in range(version + 1, latest + 1):
                for statement in _MIGRATIONS[number].split(";"):
                    if statement.strip():
                        connection.execute(statement)
                connection.execute(f"PRAGMA user_version = {number}")


def _check_change(status: str | None, add_attempt: bool, reset_attempts: bool) -> None:
    if status is not None and status not in STATUSES:
        raise ConfigurationError(f"Estatus de ítem inválido: {status!r}")
    if add_attempt and reset_attempts:
        raise ConfigurationError("Un cambio no puede sumar un intento y reiniciar los intentos a la vez")


def _request(row: sqlite3.Row) -> RequestRecord:
    return RequestRecord(
        request_id=row["request_id"],
        request_ref=row["request_ref"],
        queue=row["queue"],
        source=row["source"],
        source_name=row["source_name"],
        content_sha256=row["content_sha256"],
        received_at=row["received_at"],
        original_path=row["original_path"],
        status=row["status"],
        detail=row["detail"],
        meta=json.loads(row["meta_json"] or "{}"),
    )


def _item(row: sqlite3.Row) -> ItemRecord:
    return ItemRecord(
        item_id=row["item_id"],
        item_uid=row["item_uid"],
        request_id=row["request_id"],
        row_number=row["row_number"],
        key=row["item_key"],
        status=row["status"],
        tag=row["tag"],
        action=row["action"],
        exception_code=row["exception_code"],
        exception_detail=row["exception_detail"],
        payload=json.loads(row["payload_json"]),
        attempts=row["attempts"],
        created_at=row["created_at"],
        finished_at=row["finished_at"],
        progress=json.loads(row["progress_json"] or "{}"),
    )
