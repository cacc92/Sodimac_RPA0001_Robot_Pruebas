"""Trabajo de la cola ficticia: toma los ítems Pendiente de a uno, «trabaja» unos segundos y los deja terminados.

- Respeta la pausa del Control Room: la revisa antes de cada ítem y, si la hay, deja el resto para después.
- Fallas simuladas (``SimulationSettings``), con el mismo sentido que en RPA00166:

  - **EX-N01** (dato inválido): el ítem queda No Completado y no se reintenta.
  - **EX-S01** (falla técnica): el ítem vuelve a Pendiente y se reintenta en la misma ejecución, después de los
    nuevos, hasta ``max_intentos`` (los intentos del proceso, que declara al Control Room); si se agotan, queda No
    Completado con EX-S01: una excepción solo es un error del proceso o una de negocio.
  - **EX-S02** (revisión manual): el robot no puede decidir y deja el ítem para una persona.

- Un ítem en revisión manual queda Pendiente con ``progress["revision_manual"]``: el robot no lo vuelve a tomar
  solo; una persona le cambia el estado desde el Control Room («Cambiar estado»).
- Los ítems de la tarea «personales» traen en el ``payload`` cómo deben terminar (``resultado_previsto``): Completado
  o No Completado (EX-N01), sin fallas simuladas, los trabaje la ejecución que los trabaje.
- Si quedaron ítems Procesando de una ejecución que se cortó, vuelven a Pendiente al partir (se llama con el
  candado del trabajo tomado, así que esa ejecución ya no corre).
- Con la cola en el Control Room (``ControlRoomQueue``), cada ítem se toma con préstamo (``take_next``): la pausa la
  dice el Control Room al tomarlo, y los que quedaron tomados por una ejecución que se cortó los suelta él solo.
- Nada de esto toca un sistema real.
"""

from __future__ import annotations

import logging
import random
import time
from collections.abc import Callable
from dataclasses import dataclass, field

from rpa0001.loader import PLANNED
from rpa0001.settings import SimulationSettings
from rpa_core.central import RobotPausedError
from rpa_core.queue import COMPLETED, EXCEPTION, PENDING, WORKING, ItemRecord, StaleItemError, WorkQueue
from rpa_core.runs import PauseState

log = logging.getLogger(__name__)

MANUAL_REVIEW = "revision_manual"
EX_DATA, EX_TECHNICAL, EX_REVIEW, EX_CONTROL_ROOM = "EX-N01", "EX-S01", "EX-S02", "EX-M01"
TAG_DONE, TAG_EXCEPTION, TAG_REVIEW = "Procesado", "Excepción", "Revisión manual"
ROBOT = "ROBOT"

OK, DATA, TECHNICAL, REVIEW, EXHAUSTED = "ok", "negocio", "sistema", "revision", "agotado"
"""Lo que le pasa a un intento según la simulación."""
PLANNED_EXCEPTION = "Excepción prevista por la prueba (la tarea «personales» deja en excepción las filas pares)"


class Simulator:
    """Decide al azar cómo termina cada intento y cuánto demora, según los porcentajes de la configuración."""

    def __init__(self, settings: SimulationSettings, *, rng: random.Random | None = None,
                 sleep: Callable[[float], None] = time.sleep) -> None:
        self.settings = settings
        self._rng = rng or random.Random()
        self._sleep = sleep

    def work(self) -> float:
        seconds = self._rng.uniform(self.settings.segundos_min, self.settings.segundos_max)
        if seconds > 0:
            self._sleep(seconds)
        return seconds

    def outcome(self) -> str:
        draw = self._rng.random() * 100
        if draw < self.settings.porcentaje_negocio:
            return DATA
        if draw < self.settings.porcentaje_negocio + self.settings.porcentaje_revision:
            return REVIEW
        if self._rng.random() * 100 < self.settings.porcentaje_sistema:
            return TECHNICAL
        return OK


@dataclass
class WorkSummary:
    """Lo que pasó en una ejecución: ítems terminados por resultado, reintentos y si paró por la pausa."""

    ok: int = 0
    negocio: int = 0
    sistema: int = 0
    """No Completado con EX-S01: se agotaron sus intentos."""
    revision: int = 0
    reintentos: int = 0
    resumed: int = 0
    stopped_by_pause: bool = False
    touched: list[str] = field(default_factory=list)
    """Los ítems que tomó en esta ejecución (``item_uid``), para el resumen."""

    @property
    def done(self) -> int:
        return self.ok + self.negocio + self.sistema + self.revision

    def processed(self) -> dict[str, int]:
        """Para el resumen de la ejecución del Control Room: la revisión manual cuenta como excepción técnica."""
        return {"total": self.done, "ok": self.ok, "negocio": self.negocio, "sistema": self.sistema + self.revision}


def manual_review_of(item: ItemRecord) -> str | None:
    reason = item.progress.get(MANUAL_REVIEW)
    return str(reason) if reason else None


def planned_of(item: ItemRecord) -> str | None:
    """Cómo debe terminar un ítem de la tarea «personales» (``OK`` o ``DATA``), o ``None`` si no lo trae."""
    planned = item.payload.get(PLANNED)
    return {COMPLETED: OK, EXCEPTION: DATA}.get(planned) if isinstance(planned, str) else None


def workable(queue: WorkQueue, request_id: str | None = None) -> list[ItemRecord]:
    """Los Pendiente que el robot toma solo (sin revisión manual), de toda la cola o de una solicitud: primero los de
    menos intentos."""
    items = [item for item in queue.items(request_id=request_id, status=PENDING) if not manual_review_of(item)]
    return sorted(items, key=lambda item: (item.attempts, item.item_id))


def label(item: ItemRecord) -> str:
    return f"fila {item.row_number} ({item.key})"


def resume_interrupted(queue: WorkQueue) -> int:
    """Devuelve a Pendiente los ítems que quedaron Procesando de una ejecución que se cortó. Con la cola en el Control
    Room, solo los que no tiene tomados nadie (los tomados los suelta el Control Room al vencer su préstamo)."""
    stuck = [item.item_uid for item in queue.items(status=WORKING) if not item.lease]
    if stuck:
        queue.update_items(stuck, event="RETOMADO", status=PENDING, actor=ROBOT, only_statuses=(WORKING,),
                           detail="Quedó Procesando de una ejecución que se cortó: vuelve a Pendiente")
    return len(stuck)


def process_items(
    queue: WorkQueue,
    simulator: Simulator,
    *,
    pause: Callable[[], PauseState | None] = lambda: None,
    progress: Callable[[int, int], None] = lambda done, total: None,
    on_item: Callable[[ItemRecord, str], None] = lambda item, result: None,
    limit: int | None = None,
    summary: WorkSummary | None = None,
    request_id: str | None = None,
) -> WorkSummary:
    """Trabaja los Pendiente (de toda la cola o de la solicitud ``request_id``) hasta que no quede ninguno, se llegue
    a ``limit`` ítems terminados o haya pausa.

    ``progress(hechos, total)`` se llama al partir y después de cada ítem; ``on_item(ítem, resultado)``, al
    terminar cada intento. Un Ctrl+C devuelve a Pendiente el ítem en curso y sigue hacia arriba; lo hecho
    hasta ahí queda en ``summary``, si se pasó uno.
    """
    summary = summary if summary is not None else WorkSummary()
    summary.resumed = resume_interrupted(queue)
    max_attempts = simulator.settings.max_intentos
    central = hasattr(queue, "take_next")
    while True:
        pending = workable(queue, request_id)
        progress(summary.done, summary.done + len(pending))
        if not pending or (limit is not None and summary.done >= limit):
            return summary
        if pause() is not None:
            summary.stopped_by_pause = True
            return summary
        if central:
            try:
                item = queue.take_next(request_id=request_id)  # type: ignore[attr-defined]
            except RobotPausedError:
                summary.stopped_by_pause = True
                return summary
            if item is None:
                return summary
        else:
            item = _take(queue, pending[0])
        if item is None:
            continue
        if item.item_uid not in summary.touched:
            summary.touched.append(item.item_uid)
        try:
            seconds = simulator.work()
            result = planned_of(item) or simulator.outcome()
        except KeyboardInterrupt:
            queue.update_item(item.item_uid, event="INTERRUMPIDO", status=PENDING, actor=ROBOT,
                              detail="Ejecución cancelada (Ctrl+C) mientras se trabajaba el ítem: vuelve a Pendiente")
            raise
        finished = _finish(queue, item, result, seconds, max_attempts)
        if finished == OK:
            summary.ok += 1
        elif finished == DATA:
            summary.negocio += 1
        elif finished == EXHAUSTED:
            summary.sistema += 1
        elif finished == REVIEW:
            summary.revision += 1
        else:
            summary.reintentos += 1
        on_item(item, finished)


def _take(queue: WorkQueue, item: ItemRecord) -> ItemRecord | None:
    """Lo marca Procesando y le suma un intento, si nadie lo dejó en revisión manual mientras tanto."""
    try:
        return queue.update_item(item.item_uid, event="TOMADO", status=WORKING, actor=ROBOT, add_attempt=True,
                                 expect_progress={MANUAL_REVIEW: None},
                                 detail=f"Intento {item.attempts + 1}")
    except StaleItemError:
        log.info("La %s cambió antes de tomarla; se sigue con otra", label(item))
        return None


def _finish(queue: WorkQueue, item: ItemRecord, result: str, seconds: float, max_attempts: int) -> str:
    """Deja el ítem como corresponde al resultado; devuelve el resultado final (``TECHNICAL`` = se reintenta)."""
    uid = item.item_uid
    if result == OK:
        queue.update_item(uid, event="COMPLETADO", status=COMPLETED, tag=TAG_DONE, actor=ROBOT,
                          progress={"resultado": "OK"}, detail=f"Procesado (simulado) en {seconds:.1f} s")
        return OK
    if result == DATA:
        planned = planned_of(item) == DATA
        reason = PLANNED_EXCEPTION if planned else "Dato inválido (simulado)"
        # El Control Room muestra el evento como texto («No completado previsto»): sin palabras que lleven tilde.
        queue.update_item(uid, event="NO_COMPLETADO_PREVISTO" if planned else "DATO_INVALIDO", status=EXCEPTION,
                          tag=TAG_EXCEPTION, actor=ROBOT, exception_code=EX_DATA,
                          exception_detail=f"{EX_DATA}: {reason}: el ítem no se reintenta", detail=reason)
        return DATA
    if result == TECHNICAL and item.attempts < max_attempts:
        queue.update_item(uid, event="REINTENTO", status=PENDING, actor=ROBOT,
                          detail=f"{EX_TECHNICAL}: Falla técnica simulada en el intento {item.attempts} de "
                                 f"{max_attempts}: se reintenta")
        return TECHNICAL
    if result == TECHNICAL:
        reason = f"{EX_TECHNICAL}: Se agotaron los {max_attempts} intentos por fallas técnicas simuladas"
        queue.update_item(uid, event="INTENTOS_AGOTADOS", status=EXCEPTION, tag=TAG_EXCEPTION, actor=ROBOT,
                          exception_code=EX_TECHNICAL, exception_detail=reason, detail=reason)
        return EXHAUSTED
    reason = f"{EX_REVIEW}: Revisión manual simulada: el robot no puede decidir solo"
    queue.update_item(uid, event="REVISION_MANUAL", status=PENDING, tag=TAG_REVIEW, actor=ROBOT,
                      progress={MANUAL_REVIEW: reason}, detail=reason)
    return REVIEW
