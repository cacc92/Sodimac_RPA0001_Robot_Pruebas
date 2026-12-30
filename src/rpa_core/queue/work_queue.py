"""Cola de trabajo en SQLite con la semántica de Blue Prism.

- Una solicitud (``request``) agrupa los ítems que llegaron juntos: un correo o un archivo.
- Cada ítem tiene una Key visible, un estatus (Pendiente, Procesando, Completado, No Completado),
  un Tag, la excepción si la hubo y los datos del caso en JSON. Su identidad es solicitud + fila.
- Una solicitud entra completa o no entra: todo se escribe en una sola transacción
  (WAL + synchronous=FULL, así sobrevive a un corte de luz).
- ``item_history`` es una bitácora de solo inserción: sus filas solo se borran con su solicitud, al vencer el
  plazo de los datos personales.
- ``progress`` guarda el avance del trabajo de cada ítem (por ejemplo, el código de la promoción ya
  creada), para retomarlo después de una caída sin repetir pasos que no se pueden deshacer.
- ``personal`` guarda los datos personales del ítem (por ejemplo, el teléfono al que se avisó), aparte de
  ``payload``: es lo único que viaja al Control Room como dato personal (contrato, «Datos personales»).
  ``apply_personal_data_retention`` los anonimiza a los X días de terminado el ítem y borra las solicitudes
  terminadas hace más de Y días. Antes de borrar bitácora guarda la identidad de la base en ``queue_meta``.
- Los instantes se guardan en UTC; la referencia de la solicitud usa la fecha de Chile.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
import uuid
from collections.abc import Callable, Collection, Iterator, Mapping, Sequence
from contextlib import closing, contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from rpa_core.dbutil import has_table
from rpa_core.errors import ConfigurationError, RpaError
from rpa_core.timeutil import Clock, SystemClock, to_iso, to_local

PENDING = "Pendiente"
WORKING = "Procesando"
COMPLETED = "Completado"
EXCEPTION = "No Completado"
STATUSES = (PENDING, WORKING, COMPLETED, EXCEPTION)

PERSONAL_MAX_PAIRS, PERSONAL_NAME_MAX, PERSONAL_VALUE_MAX = 20, 80, 300
"""Topes de ``personal`` en el contrato: pares, largo del nombre y largo del valor."""
DB_ID_KEY = "db_id"
"""Clave de ``queue_meta`` con la identidad de la base (``queue_db_id`` del contrato)."""
_MAX_PARAMS = 500
"""Valores por consulta ``IN (...)`` (SQLite acepta hasta 999 parámetros en versiones antiguas)."""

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
    3: """
    ALTER TABLE queue_item ADD COLUMN personal_json TEXT;
    ALTER TABLE queue_item ADD COLUMN personal_cleared_at TEXT;

    CREATE TABLE queue_meta (
        key   TEXT PRIMARY KEY,
        value TEXT NOT NULL
    );
    """,
    4: """
    ALTER TABLE queue_item ADD COLUMN observation_code TEXT;
    ALTER TABLE queue_item ADD COLUMN observation_detail TEXT;
    """,
}


class StaleItemError(RpaError):
    """El ítem cambió desde que se leyó (otra ejecución lo está trabajando)."""

    code = "ITEM_CAMBIADO"


class ClosedItemError(StaleItemError):
    """El ítem ya no está en un estado en que se trabaje: por ejemplo, una persona lo cerró en el Control Room."""

    code = "ITEM_CERRADO"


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
    personal: Mapping[str, str] | None = None
    """Datos personales del ítem, por ejemplo ``{"Teléfono": "+56 9 …"}``: el único lugar donde van (nunca en
    ``payload``). Hasta 20 pares; el nombre es un texto de 1 a 80 caracteres y el valor, uno de hasta 300."""
    full_data: Mapping[str, Any] | None = None
    """Con la cola en el Control Room: los datos completos del ítem (hasta 64 KB), por ejemplo las filas de la base de
    donde salió. Son datos personales: el Control Room los muestra solo con permiso. La cola local los ignora."""

    def __post_init__(self) -> None:
        _check_personal(self.personal)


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
    personal: dict[str, str] | None = None
    """Datos personales del ítem (``None`` si no tiene o si ya se anonimizaron)."""
    personal_cleared_at: str | None = None
    """Cuándo se anonimizaron sus datos personales (``None`` si no se han anonimizado)."""
    observation_code: str | None = None
    """Solo en un Completado: queda algo que una persona tiene que completar («Completado con observaciones»)."""
    observation_detail: str | None = None
    lease: dict[str, Any] | None = None
    """Con la cola en el Control Room: la ejecución que lo tiene tomado (``run_id``, ``host`` y hasta cuándo)."""


@dataclass(frozen=True)
class RetentionResult:
    """Lo que hizo ``apply_personal_data_retention``: cantidades e identificadores, nunca datos personales."""

    anonymized_items: int = 0
    deleted_requests: int = 0
    deleted_items: int = 0
    deleted_request_ids: tuple[str, ...] = ()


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
                personal = json.dumps(dict(item.personal), ensure_ascii=False) if item.personal else None
                connection.execute(
                    "INSERT INTO queue_item (item_uid, queue, request_id, row_number, item_key, status, tag, action,"
                    " exception_code, exception_detail, payload_json, created_at, finished_at, personal_json)"
                    " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (item_uid, self.queue_name, request_id, item.row_number, item.key, item.status, item.tag,
                     item.action, item.exception_code, item.exception_detail,
                     json.dumps(dict(item.payload), ensure_ascii=False, default=str), received_at, finished_at,
                     personal),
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

    def items(self, *, request_id: str | None = None, status: str | None = None,
              key: str | None = None) -> list[ItemRecord]:
        sql = "SELECT * FROM queue_item WHERE queue = ?"
        params: list[Any] = [self.queue_name]
        if request_id is not None:
            sql += " AND request_id = ?"
            params.append(request_id)
        if status is not None:
            sql += " AND status = ?"
            params.append(status)
        if key is not None:
            sql += " AND item_key = ?"
            params.append(key)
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
        observation_code: str | None = None,
        observation_detail: str | None = None,
        clear_codes: bool = False,
        only_statuses: Collection[str] | None = None,
        durable: bool = True,
    ) -> ItemRecord:
        """Actualiza el ítem y anota el evento en su bitácora, todo en una sola transacción.

        ``durable`` es de la cola del Control Room (``ControlRoomQueue``: ``False`` para una marca antes de un clic
        irreversible); aquí cada cambio se escribe en el momento y no cambia nada.

        ``progress`` se combina con el avance que ya tenía (las claves con ``None`` se borran). Al
        pasar a Completado o No Completado se registra el término. Con ``expect_progress``, solo
        actualiza si el avance guardado tiene esos valores (``None`` = la clave no existe); si no,
        levanta ``StaleItemError`` sin cambiar nada. Así dos ejecuciones no toman el mismo paso. Con
        ``only_statuses``, solo si el ítem está en uno de esos estados; si no, ``ClosedItemError``.
        ``reset_attempts`` deja los intentos en 0 (por ejemplo, al reintentar desde el Control Room).
        ``observation_code`` y ``observation_detail`` dejan una observación (solo en un Completado: «Completado con
        observaciones»); ``clear_codes`` borra antes la excepción y la observación que tenía. Al dejar de ser
        Completado, la observación se borra sola.
        """
        _check_change(status, add_attempt, reset_attempts)
        now = to_iso(self._clock.now())
        with self._transaction() as connection:
            row = self._locked_row(connection, item_uid)
            if only_statuses is not None and row["status"] not in only_statuses:
                raise ClosedItemError(f"El ítem {item_uid} ya no está {' ni '.join(only_statuses)}",
                                      detail=f"está {row['status']}")
            merged = json.loads(row["progress_json"] or "{}")
            for key, expected in (expect_progress or {}).items():
                if merged.get(key) != expected:
                    raise StaleItemError(
                        f"El ítem {item_uid} cambió mientras se trabajaba",
                        detail=f"{key}: se esperaba {expected!r} y hay {merged.get(key)!r}",
                    )
            self._apply(connection, row, now, event=event, detail=detail, status=status, tag=tag, progress=progress,
                        exception_code=exception_code, exception_detail=exception_detail, actor=actor,
                        add_attempt=add_attempt, reset_attempts=reset_attempts, observation_code=observation_code,
                        observation_detail=observation_detail, clear_codes=clear_codes)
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
        progress: Mapping[str, Any] | Callable[[str], Mapping[str, Any] | None] | None = None,
        exception_code: str | None = None,
        exception_detail: str | None = None,
        actor: str | None = None,
        only_statuses: Collection[str] | None = None,
        reset_attempts: bool = False,
        observation_code: str | None = None,
        observation_detail: str | None = None,
        clear_codes: bool = False,
    ) -> list[ItemRecord]:
        """Aplica el mismo cambio a varios ítems en una sola transacción: todos o ninguno.

        Con ``only_statuses`` solo cambia los ítems cuyo estatus, leído dentro de la transacción, es uno
        de esos; los demás quedan igual. ``progress`` puede ser lo que cambia en el avance de cada ítem según su
        ``item_uid`` (por ejemplo, cuando cada uno vuelve a su propia etapa). Devuelve los ítems que cambiaron, ya
        actualizados.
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
                            progress=progress(item_uid) if callable(progress) else progress,
                            exception_code=exception_code, exception_detail=exception_detail,
                            actor=actor, add_attempt=False, reset_attempts=reset_attempts,
                            observation_code=observation_code, observation_detail=observation_detail,
                            clear_codes=clear_codes)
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
        observation_code: str | None = None,
        observation_detail: str | None = None,
        clear_codes: bool = False,
    ) -> None:
        merged = json.loads(row["progress_json"] or "{}")
        for key, value in (progress or {}).items():
            if value is None:
                merged.pop(key, None)
            else:
                merged[key] = value
        new_status = status or row["status"]
        if observation_code is not None and new_status != COMPLETED:
            raise ConfigurationError("Una observación va solo en un ítem Completado («Completado con observaciones»)")
        finished_at = now if status in (COMPLETED, EXCEPTION) else row["finished_at"]
        old = {key: (None if clear_codes else _column(row, key))
               for key in ("exception_code", "exception_detail", "observation_code", "observation_detail")}
        observed = (observation_code if observation_code is not None else old["observation_code"],
                    observation_detail if observation_detail is not None else old["observation_detail"])
        if new_status != COMPLETED:
            observed = (None, None)  # una observación solo vive en un Completado
        connection.execute(
            "UPDATE queue_item SET status = ?, tag = ?, exception_code = ?, exception_detail = ?,"
            " progress_json = ?, finished_at = ?, attempts = CASE WHEN ? THEN 0 ELSE attempts + ? END,"
            " observation_code = ?, observation_detail = ?"
            " WHERE item_uid = ?",
            (new_status, tag if tag is not None else row["tag"],
             exception_code if exception_code is not None else old["exception_code"],
             exception_detail if exception_detail is not None else old["exception_detail"],
             json.dumps(merged, ensure_ascii=False, default=str), finished_at, 1 if reset_attempts else 0,
             1 if add_attempt else 0, *observed, row["item_uid"]),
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

    def apply_personal_data_retention(
        self, now: datetime, anonymize_after_days: int, delete_after_days: int
    ) -> RetentionResult:
        """Aplica los plazos de los datos personales en esta cola, en una sola transacción (contrato, «Datos
        personales»).

        - **Borrar:** cada solicitud sin ítems Pendiente ni Procesando, con todos sus ítems terminados y el último
          término de hace más de ``delete_after_days`` días (una sin ítems cuenta desde ``received_at``), se borra
          con sus ítems y su bitácora. El Control Room la saca de su copia cuando deja de venir en ``request_ids``.
        - Antes de borrar bitácora guarda la identidad de la base en ``queue_meta``: si no, al borrar la primera
          fila cambiaría ``queue_db_id`` y el Control Room vaciaría su copia.
        - **Anonimizar:** a cada ítem que queda, terminado (Completado o No Completado) hace más de
          ``anonymize_after_days`` días (``finished_at``), se le borra ``personal`` y se anota cuándo en
          ``personal_cleared_at``. El resto del ítem queda y la bitácora no cambia: el Control Room borra lo suyo
          con el mismo plazo.

        Los ítems Pendiente o Procesando (incluidos los que esperan revisión manual) no se tocan. Con plazos sin
        sentido (``anonymize_after_days < 1`` o ``delete_after_days <= anonymize_after_days``) no hace nada.
        """
        if anonymize_after_days < 1 or delete_after_days <= anonymize_after_days:
            return RetentionResult()
        anonymize_before = to_iso(now - timedelta(days=anonymize_after_days))
        delete_before = to_iso(now - timedelta(days=delete_after_days))
        deleted_items = 0
        with self._transaction() as connection:
            expired = [row["request_id"] for row in connection.execute(
                "SELECT r.request_id FROM request r WHERE r.queue = ?"
                " AND NOT EXISTS (SELECT 1 FROM queue_item q WHERE q.request_id = r.request_id"
                " AND (q.status IN (?, ?) OR q.finished_at IS NULL))"
                " AND COALESCE((SELECT MAX(q.finished_at) FROM queue_item q WHERE q.request_id = r.request_id),"
                " r.received_at) < ? ORDER BY r.received_at, r.request_ref",
                (self.queue_name, PENDING, WORKING, delete_before),
            ).fetchall()]
            if expired:
                _keep_db_id(connection)
            for start in range(0, len(expired), _MAX_PARAMS):
                chunk = expired[start:start + _MAX_PARAMS]
                where = f"request_id IN ({', '.join('?' for _ in chunk)})"  # solo marcas ?
                uids = f"SELECT item_uid FROM queue_item WHERE {where}"  # noqa: S608
                connection.execute(f"DELETE FROM item_history WHERE item_uid IN ({uids})", chunk)  # noqa: S608
                deleted_items += connection.execute(f"DELETE FROM queue_item WHERE {where}", chunk).rowcount  # noqa: S608
                connection.execute(f"DELETE FROM request WHERE {where}", chunk)  # noqa: S608
            anonymized = connection.execute(
                "UPDATE queue_item SET personal_json = NULL, personal_cleared_at = ?"
                " WHERE queue = ? AND personal_json IS NOT NULL AND status IN (?, ?)"
                " AND finished_at IS NOT NULL AND finished_at < ?",
                (to_iso(now), self.queue_name, COMPLETED, EXCEPTION, anonymize_before),
            ).rowcount
        return RetentionResult(anonymized_items=anonymized, deleted_requests=len(expired),
                               deleted_items=deleted_items, deleted_request_ids=tuple(expired))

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


def _check_personal(personal: object) -> None:
    """``personal`` con los topes del contrato, o ``ValueError``: un error del proceso debe saltar al cargar, no
    después, cuando el Control Room lo descartaría. El mensaje nunca lleva un valor."""
    if personal is None:
        return
    if not isinstance(personal, Mapping):
        raise ValueError("personal debe ser un diccionario de textos (nombre → valor)")
    if len(personal) > PERSONAL_MAX_PAIRS:
        raise ValueError(f"personal tiene {len(personal)} pares: el contrato acepta hasta {PERSONAL_MAX_PAIRS}")
    for name, value in personal.items():
        if not isinstance(name, str) or not 0 < len(name) <= PERSONAL_NAME_MAX:
            raise ValueError(f"personal: cada nombre debe ser un texto de 1 a {PERSONAL_NAME_MAX} caracteres")
        if not isinstance(value, str) or len(value) > PERSONAL_VALUE_MAX:
            raise ValueError(f"personal: el valor de «{name}» debe ser un texto de hasta {PERSONAL_VALUE_MAX} "
                             "caracteres")


def _db_identity(connection: sqlite3.Connection) -> str | None:
    """Identidad de la base: la guardada en ``queue_meta`` o, si no hay, el SHA-256 de la primera fila de la
    bitácora (``None`` si todavía no tiene). Sirve también con una base de la versión 2, que no tiene
    ``queue_meta`` (el lector la abre sin migrarla)."""
    if has_table(connection, "queue_meta"):
        row = connection.execute("SELECT value FROM queue_meta WHERE key = ?", (DB_ID_KEY,)).fetchone()
        if row is not None:
            return str(row[0])
    row = connection.execute("SELECT hist_id, item_uid, at FROM item_history ORDER BY hist_id LIMIT 1").fetchone()
    if row is None:
        return None
    first = f"{row[0]}\n{row[1]}\n{row[2]}"
    return hashlib.sha256(first.encode("utf-8")).hexdigest()


def _keep_db_id(connection: sqlite3.Connection) -> None:
    """Guarda la identidad actual de la base en ``queue_meta`` (si ya estaba, no cambia): se llama antes de borrar
    filas de la bitácora, para que ``queue_db_id`` siga igual aunque se borre la primera."""
    identity = _db_identity(connection)
    if identity is not None:
        connection.execute("INSERT OR IGNORE INTO queue_meta (key, value) VALUES (?, ?)", (DB_ID_KEY, identity))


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


def _column(row: sqlite3.Row, key: str) -> Any:
    """Una columna que una base anterior todavía no tiene (la lee el agente antes de que el robot la migre)."""
    columns = row.keys()  # ``key in row`` buscaría entre los valores de la fila, no entre las columnas
    return row[key] if key in columns else None


def _item(row: sqlite3.Row) -> ItemRecord:
    columns = row.keys()  # una base de la versión 2 (la lee el agente antes de que el robot la migre) no los tiene
    personal = row["personal_json"] if "personal_json" in columns else None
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
        personal=json.loads(personal) if personal else None,
        personal_cleared_at=row["personal_cleared_at"] if "personal_cleared_at" in columns else None,
        observation_code=_column(row, "observation_code"),
        observation_detail=_column(row, "observation_detail"),
    )
