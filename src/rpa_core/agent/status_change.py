"""«Cambiar el estado de ítems» (``change_status``): el manejador genérico que arma cada proceso con sus reglas.

Contrato (``docs/contrato-agente.md`` del Control Room, «Cambiar el estado de ítems»): una persona elige uno o varios
ítems (hasta 1.000), el estado al que pasan y el motivo. Corre como los demás cambios a la cola, con el candado del
trabajo tomado y la base ya respaldada (``CommandExecutor``), y cambia en una sola transacción todos los ítems que
puede. Las reglas generales dicen desde qué estado se pasa a cada uno; cada proceso puede restringirlas (``rule``).
Cada cambio queda en la bitácora del ítem con el evento ``CAMBIO_DE_ESTADO``, el actor ``CONTROL_ROOM:<usuario>`` y
el motivo.
"""

from __future__ import annotations

import logging
from collections import Counter
from collections.abc import Callable, Mapping
from typing import Any

from rpa_core.agent.commands import NO_CHANGE, OK, REJECTED, Command, Outcome, QueueHandler
from rpa_core.agent.payloads import ManualReview
from rpa_core.queue import COMPLETED, EXCEPTION, PENDING, WORKING, ItemRecord, WorkQueue

log = logging.getLogger(__name__)

CHANGE_STATUS = "change_status"
TO_PENDING, TO_OBSERVED, TO_EXCEPTION = "Pendiente", "Completado con observaciones", "No Completado"
STATUS_TARGETS = (TO_PENDING, TO_OBSERVED, TO_EXCEPTION)
MAX_ITEMS = 1000
EVENT = "CAMBIO_DE_ESTADO"
OB_CONTROL_ROOM, EX_CONTROL_ROOM = "OB-M01", "EX-M01"
ALREADY = "ya estaban así"
_DETAIL_MAX = 500

StatusRule = Callable[[ItemRecord, str], str | None]
"""Una regla del proceso: por qué el ítem no puede pasar a ese estado (en plural, como «están enviados»), o
``None`` si puede."""


def general_refusal(item: ItemRecord, to: str, *, in_review: bool = False) -> str | None:
    """Por qué el ítem no pasa a ``to`` según las reglas generales del contrato, o ``None``.

    A Pendiente: desde No Completado, Completado con observaciones o revisión manual. A Completado con
    observaciones: desde Pendiente (también en revisión manual) o No Completado. A No Completado: desde Pendiente,
    Procesando o Completado con observaciones. Un Completado sin observaciones ya terminó bien: no cambia."""
    observed = item.status == COMPLETED and bool(item.observation_code)
    if to == TO_PENDING:
        allowed = item.status == EXCEPTION or observed or in_review
    elif to == TO_OBSERVED:
        allowed = item.status in (EXCEPTION, PENDING)
    else:
        allowed = item.status in (PENDING, WORKING) or observed
    if allowed:
        return None
    current = "en revisión manual" if in_review else (TO_OBSERVED if observed else item.status)
    return ALREADY if current == to else f"están {current}"


def status_change_handler(*, manual_review: ManualReview | None = None, rule: StatusRule | None = None,
                          clear_progress: Mapping[str, Any] | None = None, tags: Mapping[str, str] | None = None,
                          on_changed: Callable[[list[str], str], None] | None = None) -> QueueHandler:
    """El manejador de ``change_status`` de un proceso.

    ``manual_review`` dice si un ítem espera revisión manual (la misma función que usa el agente); ``rule``, las
    restricciones propias del proceso; ``clear_progress``, lo que se borra del avance en cualquier cambio (por
    ejemplo, la marca de revisión manual, con ``None``); ``tags``, el Tag que queda en cada estado; ``on_changed``,
    lo que hace el proceso después con los ítems que cambiaron (por ejemplo, anotar su término fuera de la cola): un
    error suyo no deshace el cambio."""

    def handle(command: Command, queue: WorkQueue) -> Outcome:
        to = command.target.get("to")
        uids = command.target.get("items")
        if to not in STATUS_TARGETS:
            return Outcome(REJECTED, "Falta a qué estado pasan los ítems (target.to)")
        if (not isinstance(uids, list) or not uids or len(uids) > MAX_ITEMS
                or not all(isinstance(uid, str) and uid for uid in uids)):
            return Outcome(REJECTED, f"Faltan los ítems (target.items, de 1 a {MAX_ITEMS})")
        refused: Counter[str] = Counter()
        chosen: list[str] = []
        for uid in dict.fromkeys(uids):
            item = queue.item(uid)
            if item is None:
                refused["no están en la cola"] += 1
                continue
            in_review = bool(manual_review({"status": item.status, "progress": item.progress})) if manual_review \
                else False
            why = general_refusal(item, to, in_review=in_review) or (rule(item, to) if rule else None)
            if why:
                refused[why] += 1
            else:
                chosen.append(uid)
        if chosen:
            _apply(queue, command, chosen, to, clear_progress, (tags or {}).get(to))
            if on_changed is not None:
                try:
                    on_changed(chosen, to)
                except Exception as error:  # el cambio a la cola ya quedó: no se deshace por esto
                    log.warning("El proceso no pudo terminar lo suyo después de cambiar el estado: %s",
                                type(error).__name__)
        return _outcome(len(chosen), to, refused)

    return handle


def _apply(queue: WorkQueue, command: Command, uids: list[str], to: str, clear_progress: Mapping[str, Any] | None,
           tag: str | None) -> None:
    reason = command.reason or ""
    common: dict[str, Any] = {"event": EVENT, "actor": command.actor, "tag": tag, "progress": clear_progress,
                              "clear_codes": True, "detail": f"A {to} desde el Control Room: {reason}"}
    if to == TO_PENDING:
        queue.update_items(uids, status=PENDING, reset_attempts=True, **common)
    elif to == TO_OBSERVED:
        queue.update_items(uids, status=COMPLETED, observation_code=OB_CONTROL_ROOM,
                           observation_detail=f"{OB_CONTROL_ROOM}: Completado desde el Control Room: {reason}",
                           **common)
    else:
        queue.update_items(uids, status=EXCEPTION, exception_code=EX_CONTROL_ROOM,
                           exception_detail=f"{EX_CONTROL_ROOM}: Cerrado desde el Control Room: {reason}", **common)


def _outcome(changed: int, to: str, refused: Counter[str]) -> Outcome:
    """«3 ítems a Pendiente; 2 no: están Completado (1), ya estaban así (1)», con el estado del contrato."""
    parts = [f"{changed} {'ítem' if changed == 1 else 'ítems'} a {to}"] if changed else []
    if refused:
        reasons = ", ".join(f"{why} ({count})" for why, count in refused.most_common())
        parts.append(f"{sum(refused.values())} no: {reasons}")
    detail = "; ".join(parts)[:_DETAIL_MAX]
    if changed:
        return Outcome(OK, detail)
    return Outcome(NO_CHANGE if set(refused) == {ALREADY} else REJECTED, detail)
