"""Comandos del Control Room: pausar, reanudar y los cambios a la cola que pide una persona.

El agente los aplica en la máquina del robot (contrato ``docs/contrato-agente.md``, «Comandos»):

- **Una sola vez.** El resultado final de cada comando se anota en ``control.db`` antes de informarlo.
  Si el mismo comando llega de nuevo (porque el informe se perdió), no se vuelve a aplicar: se reenvía
  el resultado anotado. ``esperando`` no se anota: el comando sigue abierto y se reintenta.
- ``pause`` y ``resume`` solo cambian la marca de pausa: no necesitan el candado de la carga.
- Los cambios a la cola siguen la regla 6 del ``CLAUDE.md`` del robot: el candado de la carga sin
  esperar (si ``ejecutar`` o ``procesar`` lo tienen, el comando queda ``esperando``), un respaldo de la
  base con la API de backup de SQLite en ``<respaldos>/<AAAAMMDD-HHMMSS> control-room <kind> <id>/``, el
  cambio en una sola transacción (lo hace el manejador del proceso) y la anotación en la bitácora con el
  actor ``CONTROL_ROOM:<usuario>``. Si el manejador no cambia nada, el respaldo se borra.
- Los respaldos «control-room» de más de ``keep_days`` días se borran (solo esos; los demás respaldos
  de ``runtime/respaldos`` no se tocan).
"""

from __future__ import annotations

import logging
import re
import shutil
import sqlite3
from collections.abc import Callable, Mapping
from contextlib import AbstractContextManager
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from rpa_core.agent.payloads import hide_user_dirs
from rpa_core.locks import AlreadyRunningError, single_instance
from rpa_core.logs import mask
from rpa_core.queue import WorkQueue
from rpa_core.runs import ControlState
from rpa_core.timeutil import SANTIAGO, Clock, SystemClock, to_local

log = logging.getLogger(__name__)

OK, NO_CHANGE, REJECTED, WAITING, ERROR = "ok", "sin_cambios", "rechazado", "esperando", "error"
FINAL_STATUSES = (OK, NO_CHANGE, REJECTED, ERROR)
PAUSE, RESUME = "pause", "resume"
RETRY_ITEM, CLOSE_ITEM, CLOSE_REQUEST = "retry_item", "close_item", "close_request"
ACTOR_PREFIX = "CONTROL_ROOM:"
BACKUP_TAG = "control-room"
KEEP_BACKUP_DAYS = 30
_TEXT_MAX = 500
_ID = re.compile(r"^[A-Za-z0-9_.-]{1,64}$")
_STAMP = "%Y%m%d-%H%M%S"


def clean_text(text: str | None, limit: int = _TEXT_MAX) -> str | None:
    """Un texto libre de una persona en una línea y con un largo máximo (``None`` si queda vacío)."""
    if not isinstance(text, str):
        return None
    value = " ".join(text.split())[:limit]
    return value or None


@dataclass(frozen=True)
class Command:
    """Un comando del Control Room, ya validado."""

    command_id: str
    kind: str
    target: dict[str, Any] = field(default_factory=dict)
    reason: str | None = None
    requested_by: str = ""
    requested_at: str | None = None

    @property
    def actor(self) -> str:
        """Actor de la bitácora del ítem: ``CONTROL_ROOM:<usuario>``."""
        return f"{ACTOR_PREFIX}{self.requested_by}"

    @classmethod
    def from_contract(cls, data: Mapping[str, Any]) -> Command:
        """Lee el comando del cuerpo de ``GET /commands``; ``ValueError`` si no cumple el contrato."""
        command_id = data.get("command_id")
        if not isinstance(command_id, str) or not _ID.match(command_id):
            raise ValueError("command_id falta o no es válido")
        kind = clean_text(data.get("kind"), 40)
        if kind is None:
            raise ValueError("falta kind")
        target = data.get("target") if data.get("target") is not None else {}
        if not isinstance(target, dict):
            raise ValueError("target debe ser un objeto")
        requested_by = clean_text(data.get("requested_by"), 64)
        if requested_by is None:
            raise ValueError("falta requested_by")
        requested_at = data.get("requested_at")
        return cls(command_id=command_id, kind=kind, target=dict(target), reason=clean_text(data.get("reason")),
                   requested_by=requested_by, requested_at=requested_at if isinstance(requested_at, str) else None)


@dataclass(frozen=True)
class Outcome:
    """Resultado de un comando, con el estado y el detalle del contrato."""

    status: str
    detail: str


QueueHandler = Callable[[Command, WorkQueue], Outcome]
"""Manejador del proceso para un cambio a la cola. Corre con el candado tomado y la base ya respaldada; hace
el cambio en una sola transacción y devuelve el resultado (``ok``, ``sin_cambios`` o ``rechazado``)."""
LockFactory = Callable[..., AbstractContextManager[None]]


class CommandExecutor:
    """Aplica los comandos del Control Room en la máquina del robot. Nunca levanta una excepción."""

    def __init__(
        self,
        control: ControlState | None,
        *,
        queue_db: Path,
        queue_name: str,
        lock_path: Path,
        backups_dir: Path,
        handlers: Mapping[str, QueueHandler],
        lock: LockFactory = single_instance,
        clock: Clock | None = None,
        keep_days: int = KEEP_BACKUP_DAYS,
    ) -> None:
        self.control = control
        self.queue_db = queue_db
        self.queue_name = queue_name
        self.lock_path = lock_path
        self.backups_dir = backups_dir
        self.handlers = dict(handlers)
        self.keep_days = keep_days
        self._lock = lock
        self._clock = clock or SystemClock()
        self.queue_factory: Callable[[str, str], Any] | None = None
        """Con la cola en el Control Room: la cola para un comando (``actor``, ``command_id``), con claves fijas
        sacadas del ``command_id``, así un comando que llega de nuevo no se aplica dos veces. Sin base local, sin
        respaldo y sin diario: el Control Room es la única copia."""

    def execute(self, data: Mapping[str, Any]) -> tuple[str | None, Outcome]:
        """Aplica un comando y devuelve su ``command_id`` (``None`` si no trae uno válido) y el resultado."""
        raw_id = data.get("command_id")
        command_id = raw_id if isinstance(raw_id, str) and _ID.match(raw_id) else None
        try:
            command = Command.from_contract(data)
        except ValueError as error:
            return command_id, Outcome(REJECTED, f"Comando inválido: {error}")
        try:
            previous = self.control.command_result(command.command_id) if self.control is not None else None
        except Exception as error:  # sin el diario no se sabe si ya se aplicó: no se aplica
            log.exception("No se pudo leer el diario de comandos")
            return command.command_id, Outcome(ERROR, _safe(f"No se pudo leer el diario de comandos: {error}"))
        if previous is not None:
            log.info("Comando %s ya aplicado (%s): se reenvía su resultado", command.command_id, previous.status)
            return command.command_id, Outcome(previous.status, previous.detail or "")
        try:
            outcome = self._apply(command)
        except Exception as error:
            log.exception("Error inesperado al aplicar el comando %s (%s)", command.command_id, command.kind)
            outcome = Outcome(ERROR, _safe(f"{type(error).__name__}: {error}"))
        if outcome.status in FINAL_STATUSES and self.control is not None:
            try:
                self.control.record_command(command.command_id, command.kind, outcome.status, outcome.detail)
            except Exception:
                log.exception("No se pudo anotar el resultado del comando %s en el diario", command.command_id)
        return command.command_id, outcome

    def _apply(self, command: Command) -> Outcome:
        if command.kind == PAUSE:
            return self._pause(command)
        if command.kind == RESUME:
            return self._resume(command)
        handler = self.handlers.get(command.kind)
        if handler is None:
            return Outcome(REJECTED, f"Este robot no conoce el comando «{command.kind}»")
        if not command.reason:
            return Outcome(REJECTED, "Falta el motivo: los cambios a la cola lo exigen")
        return self._change_queue(command, handler)

    def _pause(self, command: Command) -> Outcome:
        if self.control is None:
            return Outcome(NO_CHANGE, "Con la cola en el Control Room, la pausa es del Control Room: no pasa por el"
                                      " robot")
        if not command.reason:
            return Outcome(REJECTED, "Falta el motivo de la pausa")
        if self.control.set_pause(command.requested_by, command.reason):
            return Outcome(OK, f"Robot en pausa, pedida por {command.requested_by}: {command.reason}. «ejecutar» y "
                               "«procesar» no toman casos hasta que se reanude")
        current = self.control.pause()
        if current is None:  # pragma: no cover - alguien la quitó entre medio
            return Outcome(NO_CHANGE, "El robot ya estaba en pausa")
        return Outcome(NO_CHANGE, f"El robot ya estaba en pausa desde {current.since}, pedida por {current.by}")

    def _resume(self, command: Command) -> Outcome:
        if self.control is None:
            return Outcome(NO_CHANGE, "Con la cola en el Control Room, la pausa es del Control Room: no pasa por el"
                                      " robot")
        if self.control.clear_pause():
            return Outcome(OK, f"Pausa quitada por {command.requested_by}: el robot vuelve a trabajar en la próxima "
                               "ejecución")
        return Outcome(NO_CHANGE, "El robot no estaba en pausa")

    def _change_queue(self, command: Command, handler: QueueHandler) -> Outcome:
        if self.queue_factory is not None:
            return self._change_central(command, handler, self.queue_factory)
        if not self.queue_db.is_file():
            return Outcome(REJECTED, "La cola del robot todavía no existe")
        try:
            with self._lock(self.lock_path, what="el trabajo del robot"):
                backup = self._backup(command)
                outcome = handler(command, WorkQueue(self.queue_db, self.queue_name, clock=self._clock,
                                                     actor=command.actor))
                if outcome.status == OK:
                    outcome = Outcome(OK, f"{outcome.detail}. Respaldo previo: «{backup.name}»")
                else:  # no cambió nada: el respaldo sobra
                    shutil.rmtree(backup, ignore_errors=True)
        except AlreadyRunningError:
            return Outcome(WAITING, "El robot está ejecutando (tiene el candado de la carga): se aplica cuando termine")
        finally:
            self._prune_backups()
        return outcome

    def _change_central(self, command: Command, handler: QueueHandler,
                        factory: Callable[[str, str], Any]) -> Outcome:
        """Con la cola en el Control Room: mismo candado (espera a que termine la ejecución), sin respaldo local."""
        try:
            with self._lock(self.lock_path, what="el trabajo del robot"):
                return handler(command, factory(command.actor, command.command_id))
        except AlreadyRunningError:
            return Outcome(WAITING, "El robot está ejecutando (tiene el candado de la carga): se aplica cuando termine")

    def _backup(self, command: Command) -> Path:
        """Copia consistente de la cola antes del cambio (API de backup de SQLite)."""
        stamp = to_local(self._clock.now()).strftime(_STAMP)
        base = f"{stamp} {BACKUP_TAG} {command.kind} {command.command_id[:8]}"
        folder, number = self.backups_dir / base, 2
        while folder.exists():
            folder, number = self.backups_dir / f"{base} ({number})", number + 1
        folder.mkdir(parents=True)
        source = sqlite3.connect(f"{self.queue_db.resolve().as_uri()}?mode=ro", uri=True)
        try:
            target = sqlite3.connect(folder / self.queue_db.name)
            try:
                source.backup(target)
            finally:
                target.close()
        finally:
            source.close()
        return folder

    def _prune_backups(self) -> None:
        """Borra los respaldos «control-room» de más de ``keep_days`` días (solo esos)."""
        if not self.backups_dir.is_dir():
            return
        limit = to_local(self._clock.now()) - timedelta(days=self.keep_days)
        for folder in self.backups_dir.iterdir():
            parts = folder.name.split(" ")
            if not folder.is_dir() or len(parts) < 3 or parts[1] != BACKUP_TAG:
                continue
            try:
                stamp = datetime.strptime(parts[0], _STAMP).replace(tzinfo=SANTIAGO)
            except ValueError:
                continue
            if stamp < limit:
                shutil.rmtree(folder, ignore_errors=True)
                log.info("Respaldo del Control Room borrado por antigüedad: %s", folder.name)


def _safe(text: str) -> str:
    """Detalle enmascarado, sin el usuario de Windows en las rutas y de largo acotado."""
    return (hide_user_dirs(mask(text)) or "")[:_TEXT_MAX]
