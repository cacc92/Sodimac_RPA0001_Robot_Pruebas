"""runtime/control.db: registro de ejecuciones (inicio, avance, fin, interrumpidas, lectura sin escribir),
marca de pausa, diario de comandos del Control Room y plazos de los datos personales."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pytest

from rpa_core.errors import ConfigurationError
from rpa_core.runs import (
    FINISHED,
    INTERRUPTED,
    RUNNING,
    STEP_CLOSING,
    STEP_LOAD,
    STEP_SPF,
    ControlState,
    PauseState,
    PersonalDataState,
    RunReader,
    RunRegistry,
)
from rpa_core.timeutil import FixedClock

CONTRACT_KEYS = {"run_id", "command", "origin", "host", "pid", "started_at", "finished_at", "status", "exit_code",
                 "exit_label", "verdict", "summary", "progress", "updated_at"}


@pytest.fixture
def clock() -> FixedClock:
    return FixedClock(datetime(2026, 12, 7, 12, 40, tzinfo=UTC))


def _registry(tmp_path: Path, clock: FixedClock, host: str = "SRV-RPA01") -> RunRegistry:
    return RunRegistry(tmp_path / "runtime" / "control.db", clock=clock, host=host, pid=5120)


def test_una_ejecucion_completa_queda_terminada_con_su_resultado(tmp_path, clock):
    registry = _registry(tmp_path, clock)
    run = registry.start("ejecutar", "programado")
    assert (run.status, run.started_at, run.finished_at, run.progress) == (RUNNING, "2026-12-07T12:40:00Z", None, {})
    assert registry.current() == run

    clock.advance(seconds=5)
    registry.progress(run.run_id, STEP_LOAD)
    clock.advance(seconds=5)
    registry.progress(run.run_id, STEP_SPF, done=0, total=12)
    registry.progress(run.run_id, STEP_SPF, done=7, total=12)
    assert registry.run(run.run_id).progress == {"step": "spf", "done": 7, "total": 12}
    registry.progress(run.run_id, STEP_SPF, done=12, total=12)

    clock.advance(seconds=52)
    summary = {"files": [], "processed": {"total": 12, "ok": 12, "negocio": 0, "sistema": 0}, "error": None}
    done = registry.finish(run.run_id, exit_code=0, exit_label="OK (código 0)", verdict="OK", summary=summary)

    assert done.status == FINISHED
    assert (done.exit_code, done.exit_label, done.verdict) == (0, "OK (código 0)", "OK")
    assert done.finished_at == done.updated_at == "2026-12-07T12:41:02Z"
    assert done.summary == summary
    assert done.progress == {"step": STEP_CLOSING, "done": 12, "total": 12}  # el cierre conserva el avance
    assert registry.current() is None
    assert set(done.to_contract()) == CONTRACT_KEYS


def test_al_partir_una_ejecucion_la_anterior_en_curso_de_la_misma_maquina_queda_interrumpida(tmp_path, clock):
    registry = _registry(tmp_path, clock)
    other_host = _registry(tmp_path, clock, host="SRV-RPA02")
    dead = registry.start("ejecutar", "programado")
    elsewhere = other_host.start("ejecutar", "programado")
    clock.advance(minutes=10)

    fresh = registry.start("procesar", "manual")

    interrupted = registry.run(dead.run_id)
    assert interrupted.status == INTERRUPTED and interrupted.finished_at is None
    assert interrupted.updated_at == "2026-12-07T12:50:00Z" and "sin cerrar" in interrupted.exit_label
    assert registry.run(elsewhere.run_id).status == RUNNING  # otra máquina: no se toca
    assert registry.current() == registry.run(fresh.run_id)


def test_el_avance_no_cambia_una_ejecucion_que_ya_termino(tmp_path, clock):
    registry = _registry(tmp_path, clock)
    run = registry.start("ejecutar", "manual")
    finished = registry.finish(run.run_id, exit_code=3, exit_label="x", verdict="con errores", summary=None)
    clock.advance(minutes=1)

    registry.progress(run.run_id, STEP_SPF, done=1, total=2)

    assert registry.run(run.run_id) == finished


def test_updated_at_nunca_retrocede_aunque_el_reloj_se_atrase(tmp_path, clock):
    registry = _registry(tmp_path, clock)
    run = registry.start("ejecutar", "programado")
    clock.advance(minutes=-30)  # la máquina corrigió la hora hacia atrás

    registry.progress(run.run_id, STEP_LOAD)

    assert registry.run(run.run_id).updated_at == "2026-12-07T12:40:00Z"


def test_changed_since_entrega_desde_la_marca_inclusive_en_orden(tmp_path, clock):
    registry = _registry(tmp_path, clock)
    first = registry.start("ejecutar", "programado")
    registry.finish(first.run_id, exit_code=0, exit_label="OK", verdict="OK", summary=None)
    clock.advance(minutes=10)
    second = registry.start("ejecutar", "programado")

    assert [run.run_id for run in registry.changed_since("")] == [first.run_id, second.run_id]
    assert [run.run_id for run in registry.changed_since("2026-12-07T12:50:00Z")] == [second.run_id]
    assert [run.run_id for run in registry.changed_since("2026-12-07T12:40:00Z", limit=1)] == [first.run_id]


@pytest.mark.parametrize(("command", "origin"), [("", "manual"), ("ejecutar", "  ")])
def test_comando_y_origen_son_obligatorios(tmp_path, clock, command, origin):
    with pytest.raises(ConfigurationError):
        _registry(tmp_path, clock).start(command, origin)


def test_un_paso_desconocido_es_un_error(tmp_path, clock):
    registry = _registry(tmp_path, clock)
    run = registry.start("ejecutar", "manual")
    with pytest.raises(ConfigurationError, match="Paso"):
        registry.progress(run.run_id, "publicar")


def test_una_base_de_una_version_mas_nueva_se_rechaza(tmp_path, clock):
    import sqlite3

    path = tmp_path / "control.db"
    with sqlite3.connect(path) as connection:
        connection.execute("PRAGMA user_version = 99")
    with pytest.raises(ConfigurationError, match="más nueva"):
        RunRegistry(path, clock=clock)


def test_el_lector_no_crea_la_base_si_el_robot_nunca_corrio(tmp_path):
    reader = RunReader(tmp_path / "runtime" / "control.db")

    assert reader.changed_since("") == [] and reader.current("SRV-RPA01") is None
    assert not (tmp_path / "runtime").exists()


def test_el_lector_ve_lo_mismo_que_el_registro_y_no_escribe(tmp_path, clock):
    registry = _registry(tmp_path, clock)
    run = registry.start("ejecutar", "programado")
    registry.progress(run.run_id, STEP_SPF, done=1, total=3)
    reader = RunReader(registry.db_path)
    before = registry.db_path.read_bytes()

    assert reader.current("SRV-RPA01") == registry.run(run.run_id)
    assert reader.changed_since("") == [registry.run(run.run_id)]
    assert reader.current("OTRA") is None
    assert registry.db_path.read_bytes() == before


def test_la_pausa_se_pone_una_vez_y_se_quita(tmp_path, clock):
    control = ControlState(tmp_path / "runtime" / "control.db", clock=clock)
    assert control.pause() is None

    assert control.set_pause("ana.perez", "  Mantención del SPF  ") is True
    assert control.pause() == PauseState(since="2026-12-07T12:40:00Z", by="ana.perez", reason="Mantención del SPF")
    clock.advance(minutes=5)
    assert control.set_pause("otro", "otro motivo") is False  # ya estaba: no cambia quién ni desde cuándo
    assert control.pause().by == "ana.perez"

    assert control.clear_pause() is True
    assert control.pause() is None
    assert control.clear_pause() is False


def test_la_pausa_necesita_quien_la_pide(tmp_path, clock):
    with pytest.raises(ConfigurationError, match="quién"):
        ControlState(tmp_path / "control.db", clock=clock).set_pause("  ", "motivo")


def test_el_diario_conserva_el_primer_resultado_de_cada_comando(tmp_path, clock):
    control = ControlState(tmp_path / "control.db", clock=clock)
    assert control.command_result("c1") is None

    first = control.record_command("c1", "retry_item", "ok", "fila 7 de vuelta a Pendiente")
    again = control.record_command("c1", "retry_item", "error", "otro resultado")

    assert first == again == control.command_result("c1")
    assert (first.status, first.detail, first.applied_at) == ("ok", "fila 7 de vuelta a Pendiente",
                                                              "2026-12-07T12:40:00Z")


def test_una_base_de_la_fase_1_se_migra_sin_perder_las_ejecuciones(tmp_path, clock):
    import sqlite3

    path = tmp_path / "control.db"
    registry = _registry(tmp_path, clock)
    run = registry.start("ejecutar", "programado")
    with sqlite3.connect(registry.db_path) as connection:  # como quedó una base de la fase 1
        connection.execute("DROP TABLE pause")
        connection.execute("DROP TABLE command_journal")
        connection.execute("DROP TABLE personal_data")
        connection.execute("PRAGMA user_version = 1")
    path = registry.db_path
    reader = RunReader(path)
    assert reader.pause() is None  # el lector no migra: sin tabla, sin pausa

    control = ControlState(path, clock=clock)
    control.set_pause("ana.perez", "prueba")
    assert RunRegistry(path, clock=clock).run(run.run_id).status == RUNNING
    assert reader.pause().by == "ana.perez"


def test_el_lector_ve_la_pausa_sin_escribir(tmp_path, clock):
    control = ControlState(tmp_path / "control.db", clock=clock)
    control.set_pause("ana.perez", "Mantención")
    before = control.db_path.read_bytes()

    pause = RunReader(control.db_path).pause()

    assert pause.to_contract() == {"since": "2026-12-07T12:40:00Z", "by": "ana.perez", "reason": "Mantención"}
    assert control.db_path.read_bytes() == before
    assert RunReader(tmp_path / "no-existe.db").pause() is None


def test_los_plazos_de_los_datos_personales_quedan_en_control_db(tmp_path, clock):
    path = tmp_path / "runtime" / "control.db"
    control = ControlState(path, clock=clock)
    assert control.personal_data() == PersonalDataState()  # nunca llegaron ni se aplicaron

    control.mark_personal_data_applied(clock.now())
    control.save_personal_data(30, 60)
    control.save_personal_data(45, 400)

    assert ControlState(path, clock=clock).personal_data() == PersonalDataState(45, 400, "2026-12-07T12:40:00Z")


def test_una_base_de_la_fase_2_suma_los_plazos_sin_perder_la_pausa_ni_el_diario(tmp_path, clock):
    import sqlite3

    path = tmp_path / "control.db"
    control = ControlState(path, clock=clock)
    control.set_pause("ana.perez", "prueba")
    control.record_command("c1", "pause", "ok", "en pausa")
    with sqlite3.connect(path) as connection:  # como quedó una base de la fase 2
        connection.execute("DROP TABLE personal_data")
        connection.execute("PRAGMA user_version = 2")

    migrated = ControlState(path, clock=clock)

    assert migrated.pause().by == "ana.perez" and migrated.command_result("c1").status == "ok"
    assert migrated.personal_data() == PersonalDataState()
    migrated.save_personal_data(90, 365)
    assert migrated.personal_data().delete_after_days == 365
