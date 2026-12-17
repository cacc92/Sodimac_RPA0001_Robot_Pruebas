"""El trabajo de la cola ficticia: resultados, reintentos, revisión manual, pausa y ejecuciones cortadas."""

from __future__ import annotations

import random
from pathlib import Path

import pytest

from rpa0001.loader import load_personal_request
from rpa0001.settings import SimulationSettings
from rpa0001.worker import (
    DATA,
    EX_DATA,
    EX_REVIEW,
    EX_TECHNICAL,
    MANUAL_REVIEW,
    OK,
    PLANNED_EXCEPTION,
    REVIEW,
    TECHNICAL,
    Simulator,
    WorkSummary,
    planned_of,
    process_items,
    workable,
)
from rpa_core.queue import COMPLETED, EXCEPTION, PENDING, WORKING
from rpa_core.runs import PauseState
from tests.rpa0001_support import ScriptedSimulator, loaded_queue


def statuses(queue, request_id):
    return [(item.row_number, item.status, item.exception_code, item.progress.get(MANUAL_REVIEW))
            for item in queue.items(request_id=request_id)]


def test_completa_todos_los_items_y_anota_el_avance(tmp_path: Path):
    queue, request_id = loaded_queue(tmp_path / "rpa0001.db", 3)
    seen, done = [], []
    summary = process_items(queue, ScriptedSimulator(), progress=lambda d, t: seen.append((d, t)),
                            on_item=lambda item, result: done.append((item.row_number, result)))
    assert [status for _, status, _, _ in statuses(queue, request_id)] == [COMPLETED] * 3
    assert (summary.ok, summary.negocio, summary.revision, summary.done) == (3, 0, 0, 3)
    assert seen == [(0, 3), (1, 3), (2, 3), (3, 3)] and done == [(1, OK), (2, OK), (3, OK)]
    history = [entry["event"] for entry in queue.history(queue.items(request_id=request_id)[0].item_uid)]
    assert history == ["CREADO", "TOMADO", "COMPLETADO"]


def test_un_dato_invalido_queda_no_completado_y_no_se_reintenta(tmp_path: Path):
    queue, request_id = loaded_queue(tmp_path / "rpa0001.db", 2)
    summary = process_items(queue, ScriptedSimulator([DATA, OK]))
    assert statuses(queue, request_id) == [(1, EXCEPTION, EX_DATA, None), (2, COMPLETED, None, None)]
    assert summary.processed() == {"total": 2, "ok": 1, "negocio": 1, "sistema": 0}


def test_una_falla_tecnica_se_reintenta_despues_de_los_nuevos(tmp_path: Path):
    queue, request_id = loaded_queue(tmp_path / "rpa0001.db", 2)
    order = []
    summary = process_items(queue, ScriptedSimulator([TECHNICAL, OK, OK]),
                            on_item=lambda item, result: order.append((item.row_number, result)))
    assert order == [(1, TECHNICAL), (2, OK), (1, OK)]
    assert [status for _, status, _, _ in statuses(queue, request_id)] == [COMPLETED, COMPLETED]
    assert summary.reintentos == 1 and queue.items(request_id=request_id)[0].attempts == 2


def test_al_agotar_los_intentos_queda_no_completado_con_ex_s01(tmp_path: Path):
    """Un error del proceso se reintenta hasta los intentos del proceso; después es una excepción de sistema."""
    queue, request_id = loaded_queue(tmp_path / "rpa0001.db", 1)
    summary = process_items(queue, ScriptedSimulator([TECHNICAL] * 3, max_attempts=3))
    ((_row, status, code, review),) = statuses(queue, request_id)
    assert (status, code, review) == (EXCEPTION, EX_TECHNICAL, None)
    assert queue.items(request_id=request_id)[0].exception_detail.startswith(
        f"{EX_TECHNICAL}: Se agotaron los 3 intentos")
    assert (summary.sistema, summary.revision, summary.reintentos) == (1, 0, 2)
    assert summary.processed() == {"total": 1, "ok": 0, "negocio": 0, "sistema": 1}
    assert workable(queue) == []  # el robot no la vuelve a tomar solo


def test_la_revision_manual_simulada_deja_el_item_para_una_persona(tmp_path: Path):
    queue, request_id = loaded_queue(tmp_path / "rpa0001.db", 2)
    summary = process_items(queue, ScriptedSimulator([REVIEW, OK]))
    assert statuses(queue, request_id)[0][3].startswith(f"{EX_REVIEW}: Revisión manual simulada")
    assert summary.processed() == {"total": 2, "ok": 1, "negocio": 0, "sistema": 1}
    assert process_items(queue, ScriptedSimulator()).done == 0  # en la próxima ejecución tampoco la toma


def test_se_detiene_con_la_pausa_y_respeta_el_limite(tmp_path: Path):
    queue, _request_id = loaded_queue(tmp_path / "rpa0001.db", 4)
    calls = iter([None, PauseState(since="2026-12-11T15:00:00Z", by="ana", reason="mantención")])
    summary = process_items(queue, ScriptedSimulator(), pause=lambda: next(calls))
    assert summary.done == 1 and summary.stopped_by_pause is True
    summary = process_items(queue, ScriptedSimulator(), limit=2)
    assert summary.done == 2 and len(workable(queue)) == 1


def test_retoma_los_items_que_quedaron_procesando_y_devuelve_el_del_ctrl_c(tmp_path: Path):
    queue, request_id = loaded_queue(tmp_path / "rpa0001.db", 2)
    first, second = queue.items(request_id=request_id)
    queue.update_item(first.item_uid, event="TOMADO", status=WORKING, add_attempt=True)  # una ejecución que se cortó

    class Interrupted(ScriptedSimulator):
        def work(self) -> float:
            raise KeyboardInterrupt

    summary = WorkSummary()
    with pytest.raises(KeyboardInterrupt):
        process_items(queue, Interrupted(), summary=summary)
    assert summary.resumed == 1 and summary.touched == [second.item_uid]  # primero el de menos intentos
    assert [entry["event"] for entry in queue.history(first.item_uid)][-1] == "RETOMADO"
    assert [entry["event"] for entry in queue.history(second.item_uid)][-2:] == ["TOMADO", "INTERRUMPIDO"]
    assert {item.status for item in queue.items(request_id=request_id)} == {PENDING}


def test_la_simulacion_respeta_los_porcentajes():
    settings = SimulationSettings(segundos_min=0, segundos_max=0, porcentaje_negocio=100)
    assert {Simulator(settings, rng=random.Random(i)).outcome() for i in range(20)} == {DATA}
    settings = SimulationSettings(segundos_min=0, segundos_max=0, porcentaje_revision=100)
    assert {Simulator(settings, rng=random.Random(i)).outcome() for i in range(20)} == {REVIEW}
    settings = SimulationSettings(segundos_min=0, segundos_max=0, porcentaje_sistema=100)
    assert {Simulator(settings, rng=random.Random(i)).outcome() for i in range(20)} == {TECHNICAL}
    assert {Simulator(SimulationSettings(), rng=random.Random(i)).outcome() for i in range(20)} == {OK}
    waits = []
    Simulator(SimulationSettings(segundos_min=1, segundos_max=2), rng=random.Random(1), sleep=waits.append).work()
    assert 1 <= waits[0] <= 2


def test_los_items_con_resultado_previsto_terminan_asi_sin_fallas_simuladas(tmp_path: Path):
    """La tarea «personales»: filas impares Completado y pares No Completado (EX-N01), aunque la simulación diga
    otra cosa."""
    queue, _other = loaded_queue(tmp_path / "rpa0001.db", 1)
    request_id = load_personal_request(queue, 4, rng=random.Random(2)).request_id
    everything_fails = SimulationSettings(segundos_min=0, segundos_max=0, porcentaje_negocio=50,
                                          porcentaje_revision=50)
    done = []
    summary = process_items(queue, Simulator(everything_fails, rng=random.Random(1)), request_id=request_id,
                            on_item=lambda item, result: done.append((item.row_number, result)))
    assert statuses(queue, request_id) == [(1, COMPLETED, None, None), (2, EXCEPTION, EX_DATA, None),
                                           (3, COMPLETED, None, None), (4, EXCEPTION, EX_DATA, None)]
    assert done == [(1, OK), (2, DATA), (3, OK), (4, DATA)]
    assert (summary.ok, summary.negocio, summary.revision, summary.reintentos) == (2, 2, 0, 0)
    second = queue.items(request_id=request_id)[1]
    assert second.exception_detail == f"{EX_DATA}: {PLANNED_EXCEPTION}: el ítem no se reintenta"
    assert planned_of(second) == DATA and planned_of(queue.items(request_id=request_id)[0]) == OK
    last = queue.history(second.item_uid)[-1]  # el Control Room muestra el evento tal cual, sin tildes
    assert (last["event"], last["detail"]) == ("NO_COMPLETADO_PREVISTO", PLANNED_EXCEPTION)


def test_con_una_solicitud_trabaja_solo_sus_items(tmp_path: Path):
    queue, other = loaded_queue(tmp_path / "rpa0001.db", 2)
    mine = load_personal_request(queue, 2, rng=random.Random(4)).request_id
    assert len(workable(queue)) == 4 and len(workable(queue, mine)) == 2
    summary = process_items(queue, ScriptedSimulator(), request_id=mine)
    assert [status for _, status, _, _ in statuses(queue, other)] == [PENDING, PENDING]
    assert [status for _, status, _, _ in statuses(queue, mine)] == [COMPLETED, EXCEPTION]  # lo previsto manda
    assert summary.done == 2 and planned_of(queue.items(request_id=other)[0]) is None
