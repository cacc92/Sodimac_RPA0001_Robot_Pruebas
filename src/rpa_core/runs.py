"""Registro de ejecuciones del robot, marca de pausa, diario de comandos y plazos de los datos personales.

- Vive en una base aparte de la cola (``runtime/control.db``), con sus propias migraciones
  (``PRAGMA user_version``), en WAL y con ``synchronous=FULL``, como la cola.
- Las ejecuciones las escriben los comandos que trabajan (``ejecutar`` y ``procesar``)
  con ``RunRegistry``; las lee el agente del Control Room con ``RunReader``, que nunca escribe.
- La pausa y el diario de comandos los escribe el agente con ``ControlState`` cuando aplica un comando
  del Control Room; ``ejecutar`` y ``procesar`` leen la pausa al partir y entre casos.
- Los plazos de los datos personales que entrega el Control Room y la última vez que se aplicaron también los
  escribe el agente con ``ControlState``: así valen aunque se reinicie (contrato, «Datos personales»).
- Una falla del registro nunca debe detener al robot: los llamadores la atrapan y la anotan en el log.
- ``RunRegistry.start`` marca INTERRUMPIDA toda ejecución EN_CURSO anterior de la misma máquina. Solo es
  correcto bajo el candado de instancia única (``rpa_core.locks.single_instance``): tenerlo garantiza
  que la ejecución anterior ya no corre.
- Los instantes van en UTC con ``to_iso``. ``updated_at`` cambia en cada escritura y nunca retrocede
  (si el reloj de la máquina se atrasa, se usa el mayor ya guardado): el agente lo usa como marca de agua.
"""

from __future__ import annotations

import json
import os
import socket
import sqlite3
import uuid
from collections.abc import Iterator, Mapping
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

from rpa_core.dbutil import has_table, open_read_only
from rpa_core.errors import ConfigurationError
from rpa_core.timeutil import Clock, SystemClock, to_iso

RUNNING = "EN_CURSO"
FINISHED = "TERMINADA"
INTERRUPTED = "INTERRUMPIDA"
RUN_STATUSES = (RUNNING, FINISHED, INTERRUPTED)

STEP_MAIL, STEP_LOAD, STEP_SPF, STEP_CLOSING = "correo", "carga", "spf", "cierre"
STEP_WORK = "trabajo"
"""Trabajando en los ítems de la cola, en un proceso que no usa el SPF (agregado en RPA0001)."""
STEPS = (STEP_MAIL, STEP_LOAD, STEP_SPF, STEP_WORK, STEP_CLOSING)

INTERRUPTED_LABEL = "Interrumpida: el proceso terminó sin cerrar su registro"
INTERRUPTED_VERDICT = "con errores"

_MIGRATIONS: dict[int, str] = {
    1: """
    CREATE TABLE run (
        run_id        TEXT PRIMARY KEY,
        command       TEXT NOT NULL,
        origin        TEXT NOT NULL,
        host          TEXT NOT NULL,
        pid           INTEGER NOT NULL,
        started_at    TEXT NOT NULL,
        finished_at   TEXT,
        status        TEXT NOT NULL CHECK (status IN ('EN_CURSO', 'TERMINADA', 'INTERRUMPIDA')),
        exit_code     INTEGER,
        exit_label    TEXT,
        verdict       TEXT,
        summary_json  TEXT,
        progress_json TEXT NOT NULL DEFAULT '{}',
        updated_at    TEXT NOT NULL
    );
    CREATE INDEX run_by_updated ON run (updated_at, run_id);
    CREATE INDEX run_by_status ON run (status, host);
    """,
    2: """
    CREATE TABLE pause (
        id        INTEGER PRIMARY KEY CHECK (id = 1),
        paused_at TEXT NOT NULL,
        paused_by TEXT NOT NULL,
        reason    TEXT
    );
    CREATE TABLE command_journal (
        command_id TEXT PRIMARY KEY,
        kind       TEXT NOT NULL,
        status     TEXT NOT NULL,
        detail     TEXT,
        applied_at TEXT NOT NULL
    );
    """,
    3: """
    CREATE TABLE personal_data (
        id                   INTEGER PRIMARY KEY CHECK (id = 1),
        anonymize_after_days INTEGER,
        delete_after_days    INTEGER,
        applied_at           TEXT
    );
    """,
}


@dataclass(frozen=True)
class RunRecord:
    run_id: str
    command: str
    origin: str
    host: str
    pid: int
    started_at: str
    finished_at: str | None
    status: str
    exit_code: int | None
    exit_label: str | None
    verdict: str | None
    summary: dict[str, Any] | None
    progress: dict[str, Any]
    updated_at: str

    def to_contract(self) -> dict[str, Any]:
        """La ejecución con los campos exactos del contrato del Control Room (``POST /runs``)."""
        return {
            "run_id": self.run_id,
            "command": self.command,
            "origin": self.origin,
            "host": self.host,
            "pid": self.pid,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "status": self.status,
            "exit_code": self.exit_code,
            "exit_label": self.exit_label,
            "verdict": self.verdict,
            "summary": self.summary,
            "progress": self.progress,
            "updated_at": self.updated_at,
        }


@dataclass(frozen=True)
class PauseState:
    """El robot está en pausa: desde cuándo, quién la pidió y por qué."""

    since: str
    by: str
    reason: str | None

    def to_contract(self) -> dict[str, Any]:
        """La pausa con los campos del contrato del Control Room (``state.pause`` del latido)."""
        return {"since": self.since, "by": self.by, "reason": self.reason}


@dataclass(frozen=True)
class CommandResult:
    """Resultado final de un comando del Control Room, anotado antes de informarlo."""

    command_id: str
    kind: str
    status: str
    detail: str | None
    applied_at: str


@dataclass(frozen=True)
class PersonalDataState:
    """Plazos de los datos personales guardados en ``control.db`` (contrato, «Datos personales»).

    Los plazos son ``None`` si el Control Room nunca los entregó (el agente usa los de omisión) y ``applied_at``,
    si el agente todavía no los aplica.
    """

    anonymize_after_days: int | None = None
    delete_after_days: int | None = None
    applied_at: str | None = None


class _ControlDb:
    """Conexión, transacciones y migraciones de ``control.db`` (compartidas por quienes escriben)."""

    db_path: Path

    def _connect(self) -> sqlite3.Connection:
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        connection = sqlite3.connect(self.db_path, timeout=10, isolation_level=None)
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

    def _migrate(self) -> None:
        with self._transaction() as connection:
            version = connection.execute("PRAGMA user_version").fetchone()[0]
            latest = max(_MIGRATIONS)
            if version > latest:
                raise ConfigurationError(
                    f"La base {self.db_path.name} es de una versión más nueva ({version}) que este robot ({latest})"
                )
            for number in range(version + 1, latest + 1):
                for statement in _MIGRATIONS[number].split(";"):
                    if statement.strip():
                        connection.execute(statement)
                connection.execute(f"PRAGMA user_version = {number}")


class RunRegistry(_ControlDb):
    """Escribe el registro de ejecuciones en ``db_path`` (lo crea si no existe)."""

    def __init__(
        self,
        db_path: Path,
        *,
        clock: Clock | None = None,
        host: str | None = None,
        pid: int | None = None,
    ) -> None:
        self.db_path = db_path
        self.host = host or socket.gethostname()
        self.pid = os.getpid() if pid is None else pid
        self._clock = clock or SystemClock()
        self._migrate()

    def start(self, command: str, origin: str) -> RunRecord:
        """Registra una ejecución EN_CURSO y marca INTERRUMPIDA cualquier otra EN_CURSO de esta máquina.

        Llamar solo con el candado de instancia única tomado (ver el docstring del módulo).
        """
        if not command.strip() or not origin.strip():
            raise ConfigurationError("La ejecución necesita comando y origen")
        run_id = uuid.uuid4().hex
        with self._transaction() as connection:
            now = self._stamp(connection)
            connection.execute(
                "UPDATE run SET status = ?, exit_label = ?, verdict = ?, updated_at = ?"
                " WHERE status = ? AND host = ?",
                (INTERRUPTED, INTERRUPTED_LABEL, INTERRUPTED_VERDICT, now, RUNNING, self.host),
            )
            connection.execute(
                "INSERT INTO run (run_id, command, origin, host, pid, started_at, status, progress_json, updated_at)"
                " VALUES (?, ?, ?, ?, ?, ?, ?, '{}', ?)",
                (run_id, command.strip(), origin.strip(), self.host, self.pid, now, RUNNING, now),
            )
        return self._required(run_id)

    def progress(self, run_id: str, step: str, *, done: int | None = None, total: int | None = None) -> None:
        """Anota el paso en curso; ``done`` y ``total`` (casos) se conservan si no se indican.

        No hace nada si la ejecución ya terminó.
        """
        if step not in STEPS:
            raise ConfigurationError(f"Paso de ejecución desconocido: {step!r}")
        with self._transaction() as connection:
            row = connection.execute("SELECT status, progress_json FROM run WHERE run_id = ?", (run_id,)).fetchone()
            if row is None or row["status"] != RUNNING:
                return
            connection.execute(
                "UPDATE run SET progress_json = ?, updated_at = ? WHERE run_id = ?",
                (_dumps(_merge_progress(row["progress_json"], step, done, total)), self._stamp(connection), run_id),
            )

    def finish(
        self,
        run_id: str,
        *,
        exit_code: int | None,
        exit_label: str | None,
        verdict: str | None,
        summary: Mapping[str, Any] | None,
    ) -> RunRecord:
        """Cierra la ejecución como TERMINADA con su resultado (el paso queda en «cierre»)."""
        with self._transaction() as connection:
            row = connection.execute("SELECT progress_json FROM run WHERE run_id = ?", (run_id,)).fetchone()
            if row is None:
                raise ConfigurationError(f"No existe la ejecución {run_id}")
            now = self._stamp(connection)
            connection.execute(
                "UPDATE run SET status = ?, finished_at = ?, exit_code = ?, exit_label = ?, verdict = ?,"
                " summary_json = ?, progress_json = ?, updated_at = ? WHERE run_id = ?",
                (FINISHED, now, exit_code, exit_label, verdict,
                 _dumps(dict(summary)) if summary is not None else None,
                 _dumps(_merge_progress(row["progress_json"], STEP_CLOSING, None, None)), now, run_id),
            )
        return self._required(run_id)

    def run(self, run_id: str) -> RunRecord | None:
        with closing(self._connect()) as connection:
            row = connection.execute("SELECT * FROM run WHERE run_id = ?", (run_id,)).fetchone()
        return _record(row) if row is not None else None

    def current(self) -> RunRecord | None:
        """La ejecución EN_CURSO más reciente de esta máquina, si hay."""
        with closing(self._connect()) as connection:
            return _current(connection, self.host)

    def changed_since(self, updated_at: str, *, limit: int | None = None) -> list[RunRecord]:
        """Ejecuciones con ``updated_at >= updated_at``, de la más antigua a la más reciente."""
        with closing(self._connect()) as connection:
            return _changed_since(connection, updated_at, limit)

    def _required(self, run_id: str) -> RunRecord:
        record = self.run(run_id)
        if record is None:  # pragma: no cover - la transacción ya confirmó la fila
            raise RuntimeError(f"No se encontró la ejecución {run_id} recién escrita")
        return record

    def _stamp(self, connection: sqlite3.Connection) -> str:
        """Instante para ``updated_at``: el actual, o el mayor ya guardado si el reloj retrocedió."""
        now = to_iso(self._clock.now())
        latest = connection.execute("SELECT MAX(updated_at) FROM run").fetchone()[0]
        return max(now, latest) if latest else now


class ControlState(_ControlDb):
    """Pausa del robot, diario de comandos y plazos de los datos personales, en ``db_path`` (lo crea si no existe).

    Lo escribe el agente al aplicar un comando o los plazos; ``ejecutar`` y ``procesar`` solo leen la pausa.
    """

    def __init__(self, db_path: Path, *, clock: Clock | None = None) -> None:
        self.db_path = db_path
        self._clock = clock or SystemClock()
        self._migrate()

    def pause(self) -> PauseState | None:
        """La pausa vigente o ``None`` si el robot no está en pausa."""
        with closing(self._connect()) as connection:
            return _pause(connection)

    def set_pause(self, by: str, reason: str | None) -> bool:
        """Pone la pausa. Devuelve ``False`` (sin cambiar nada) si el robot ya estaba en pausa."""
        if not by.strip():
            raise ConfigurationError("La pausa necesita quién la pide")
        with self._transaction() as connection:
            if connection.execute("SELECT 1 FROM pause WHERE id = 1").fetchone():
                return False
            connection.execute(
                "INSERT INTO pause (id, paused_at, paused_by, reason) VALUES (1, ?, ?, ?)",
                (to_iso(self._clock.now()), by.strip(), (reason or "").strip() or None),
            )
        return True

    def clear_pause(self) -> bool:
        """Quita la pausa. Devuelve ``False`` si el robot no estaba en pausa."""
        with self._transaction() as connection:
            return connection.execute("DELETE FROM pause WHERE id = 1").rowcount > 0

    def command_result(self, command_id: str) -> CommandResult | None:
        """El resultado anotado de un comando, si ya se aplicó."""
        with closing(self._connect()) as connection:
            row = connection.execute("SELECT * FROM command_journal WHERE command_id = ?", (command_id,)).fetchone()
        return _command_result(row) if row is not None else None

    def record_command(self, command_id: str, kind: str, status: str, detail: str | None) -> CommandResult:
        """Anota el resultado final de un comando. Si ya estaba anotado, conserva el primero."""
        with self._transaction() as connection:
            connection.execute(
                "INSERT OR IGNORE INTO command_journal (command_id, kind, status, detail, applied_at)"
                " VALUES (?, ?, ?, ?, ?)",
                (command_id, kind, status, detail, to_iso(self._clock.now())),
            )
            row = connection.execute("SELECT * FROM command_journal WHERE command_id = ?", (command_id,)).fetchone()
        return _command_result(row)

    def personal_data(self) -> PersonalDataState:
        """Los últimos plazos válidos que entregó el Control Room y cuándo se aplicaron por última vez."""
        with closing(self._connect()) as connection:
            row = connection.execute(
                "SELECT anonymize_after_days, delete_after_days, applied_at FROM personal_data WHERE id = 1"
            ).fetchone()
        if row is None:
            return PersonalDataState()
        return PersonalDataState(anonymize_after_days=row["anonymize_after_days"],
                                 delete_after_days=row["delete_after_days"], applied_at=row["applied_at"])

    def save_personal_data(self, anonymize_after_days: int, delete_after_days: int) -> None:
        """Guarda los plazos que entregó el Control Room (quien llama ya los validó)."""
        with self._transaction() as connection:
            connection.execute(
                "INSERT INTO personal_data (id, anonymize_after_days, delete_after_days) VALUES (1, ?, ?)"
                " ON CONFLICT (id) DO UPDATE SET anonymize_after_days = excluded.anonymize_after_days,"
                " delete_after_days = excluded.delete_after_days",
                (anonymize_after_days, delete_after_days),
            )

    def mark_personal_data_applied(self, at: datetime) -> None:
        """Anota cuándo se aplicaron los plazos en la cola (el agente los aplica como máximo una vez por hora)."""
        with self._transaction() as connection:
            connection.execute(
                "INSERT INTO personal_data (id, applied_at) VALUES (1, ?)"
                " ON CONFLICT (id) DO UPDATE SET applied_at = excluded.applied_at",
                (to_iso(at),),
            )


class RunReader:
    """Lee el registro de ejecuciones sin escribir nunca (lo usa el agente del Control Room).

    Si la base todavía no existe (el robot nunca corrió), no la crea: devuelve listas vacías.
    """

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path

    def current(self, host: str) -> RunRecord | None:
        with self._connection() as connection:
            return _current(connection, host) if connection is not None else None

    def changed_since(self, updated_at: str, *, limit: int | None = None) -> list[RunRecord]:
        with self._connection() as connection:
            return _changed_since(connection, updated_at, limit) if connection is not None else []

    def pause(self) -> PauseState | None:
        """La pausa vigente (``None`` si no hay, o si la base es de antes de la pausa)."""
        with self._connection("pause") as connection:
            return _pause(connection) if connection is not None else None

    @contextmanager
    def _connection(self, table: str = "run") -> Iterator[sqlite3.Connection | None]:
        if not self.db_path.is_file():
            yield None
            return
        connection = open_read_only(self.db_path)
        try:
            if not has_table(connection, table):
                yield None
                return
            yield connection
        finally:
            connection.close()


def _current(connection: sqlite3.Connection, host: str) -> RunRecord | None:
    row = connection.execute(
        "SELECT * FROM run WHERE status = ? AND host = ? ORDER BY started_at DESC, run_id DESC LIMIT 1",
        (RUNNING, host),
    ).fetchone()
    return _record(row) if row is not None else None


def _changed_since(connection: sqlite3.Connection, updated_at: str, limit: int | None) -> list[RunRecord]:
    sql = "SELECT * FROM run WHERE updated_at >= ? ORDER BY updated_at, run_id"
    params: tuple[Any, ...] = (updated_at or "",)
    if limit is not None:
        sql += " LIMIT ?"
        params += (limit,)
    return [_record(row) for row in connection.execute(sql, params).fetchall()]


def _pause(connection: sqlite3.Connection) -> PauseState | None:
    row = connection.execute("SELECT paused_at, paused_by, reason FROM pause WHERE id = 1").fetchone()
    return PauseState(since=row["paused_at"], by=row["paused_by"], reason=row["reason"]) if row else None


def _command_result(row: sqlite3.Row) -> CommandResult:
    return CommandResult(command_id=row["command_id"], kind=row["kind"], status=row["status"], detail=row["detail"],
                         applied_at=row["applied_at"])


def _merge_progress(raw: str | None, step: str, done: int | None, total: int | None) -> dict[str, Any]:
    previous = json.loads(raw or "{}")
    merged: dict[str, Any] = {"step": step}
    for key, value in (("done", done), ("total", total)):
        if value is not None:
            merged[key] = int(value)
        elif key in previous:
            merged[key] = previous[key]
    return merged


def _dumps(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, default=str)


def _record(row: sqlite3.Row) -> RunRecord:
    return RunRecord(
        run_id=row["run_id"],
        command=row["command"],
        origin=row["origin"],
        host=row["host"],
        pid=row["pid"],
        started_at=row["started_at"],
        finished_at=row["finished_at"],
        status=row["status"],
        exit_code=row["exit_code"],
        exit_label=row["exit_label"],
        verdict=row["verdict"],
        summary=json.loads(row["summary_json"]) if row["summary_json"] else None,
        progress=json.loads(row["progress_json"] or "{}"),
        updated_at=row["updated_at"],
    )
