"""«Cambiar el estado de ítems» (``change_status``): lo aplica el agente de cualquier robot, sin que el proceso
configure nada.

Contrato (``docs/contrato-agente.md`` del Control Room, «Cambiar el estado de ítems»): «Cambiar estado» es del Control
Room y sirve para cualquier ítem de cualquier robot. Una persona elige uno o varios ítems (hasta 1.000), el estado al
que pasan y el motivo. Corre como los demás cambios a la cola, con el candado del trabajo tomado y la base ya
respaldada (``CommandExecutor``), y cambia en una sola transacción todos los ítems que puede. Las reglas generales, las
del Control Room, dicen desde qué estado se pasa a cada uno.

El agente (``AgentService``) registra solo el manejador por omisión. Un proceso arma el suyo con
``status_change_handler`` únicamente si su negocio lo exige: una regla que rechaza un cambio (``rule``), el Tag de
cada estado (``tags``), lo que cambia en el avance de cada ítem (``progress``) o un paso después (``on_changed``).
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
MANUAL_REVIEW_KEY = "revision_manual"
"""Dónde marcan los robots que un ítem espera revisión manual: ``progress["revision_manual"]``, con el motivo."""
_DETAIL_MAX = 500

StatusRule = Callable[[ItemRecord, str], str | None]
"""Una regla del proceso: por qué el ítem no puede pasar a ese estado (en plural, como «están enviados»), o
``None`` si puede."""
ProgressChange = Mapping[str, Any] | Callable[[ItemRecord, str], Mapping[str, Any] | None]
"""Lo que cambia en el avance de los ítems que cambian de estado: lo mismo para todos, o según cada ítem y el estado
al que pasa. ``None`` en una clave la borra."""


def default_manual_review(item: Mapping[str, Any]) -> str | None:
    """El motivo de la revisión manual de un ítem Pendiente o Procesando según la marca de los robots
    (``progress["revision_manual"]``), o ``None``."""
    if item.get("status") not in (PENDING, WORKING):
        return None
    reason = (item.get("progress") or {}).get(MANUAL_REVIEW_KEY)
    return str(reason) if reason else None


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
                          progress: ProgressChange | None = None, tags: Mapping[str, str] | None = None,
                          on_changed: Callable[[list[str], str], None] | None = None) -> QueueHandler:
    """El manejador de ``change_status``. Sin argumentos, es el que registra el agente para cualquier proceso.

    ``manual_review`` dice si un ítem espera revisión manual (la misma función que usa el agente; por omisión, la
    marca ``progress["revision_manual"]``); ``rule``, una restricción del negocio del proceso; ``progress``, lo que
    cambia en el avance (por omisión, se borra la marca de revisión manual); ``tags``, el Tag que queda en cada estado
    (por omisión, el que tenía); ``on_changed``, lo que hace el proceso después con los ítems que cambiaron (por
    ejemplo, anotar su término fuera de la cola): un error suyo no deshace el cambio."""
    in_review_of = manual_review or default_manual_review
    change: ProgressChange = {MANUAL_REVIEW_KEY: None} if progress is None else progress

    def handle(command: Command, queue: WorkQueue) -> Outcome:
        to = command.target.get("to")
        uids = command.target.get("items")
        if to not in STATUS_TARGETS:
            return Outcome(REJECTED, "Falta a qué estado pasan los ítems (target.to)")
        if (not isinstance(uids, list) or not uids or len(uids) > MAX_ITEMS
                or not all(isinstance(uid, str) and uid for uid in uids)):
            return Outcome(REJECTED, f"Faltan los ítems (target.items, de 1 a {MAX_ITEMS})")
        refused: Counter[str] = Counter()
        chosen: dict[str, ItemRecord] = {}
        for uid in dict.fromkeys(uids):
            item = queue.item(uid)
            if item is None:
                refused["no están en la cola"] += 1
                continue
            in_review = bool(in_review_of({"status": item.status, "progress": item.progress}))
            why = general_refusal(item, to, in_review=in_review) or (rule(item, to) if rule else None)
            if why:
                refused[why] += 1
            else:
                chosen[uid] = item
        if chosen:
            _apply(queue, command, list(chosen), to, _progress_of(change, chosen, to), (tags or {}).get(to))
            if on_changed is not None:
                try:
                    on_changed(list(chosen), to)
                except Exception as error:  # el cambio a la cola ya quedó: no se deshace por esto
                    log.warning("El proceso no pudo terminar lo suyo después de cambiar el estado: %s",
                                type(error).__name__)
        return _outcome(len(chosen), to, refused)

    return handle


def _progress_of(change: ProgressChange, items: Mapping[str, ItemRecord],
                 to: str) -> Mapping[str, Any] | Callable[[str], Mapping[str, Any] | None]:
    """Lo que cambia en el avance, para ``WorkQueue.update_items``: lo mismo para todos, o según cada ítem."""
    if isinstance(change, Mapping):
        return change
    return lambda uid: change(items[uid], to)


def _apply(queue: WorkQueue, command: Command, uids: list[str], to: str,
           progress: Mapping[str, Any] | Callable[[str], Mapping[str, Any] | None], tag: str | None) -> None:
    reason = command.reason or ""
    common: dict[str, Any] = {"event": EVENT, "actor": command.actor, "tag": tag, "progress": progress,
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
