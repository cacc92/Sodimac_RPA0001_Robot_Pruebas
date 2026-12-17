"""La consola de RPA0001 de punta a punta, con la configuración en una carpeta temporal."""

from __future__ import annotations

import sqlite3
from contextlib import closing
from pathlib import Path

from rpa0001 import control_room
from rpa0001.cli import PLANNED_DETAIL, main
from rpa0001.loader import QUEUE_NAME, RUT
from rpa0001.settings import load
from rpa_core.queue import COMPLETED, EXCEPTION, PENDING, WorkQueue
from rpa_core.runs import ControlState, RunReader, RunRegistry
from tests.rpa0001_support import write_config


def run(config: Path, *args: str) -> int:
    return main(["--config-dir", str(config), *args])


def runs_of(config: Path) -> list[dict]:
    settings = load("dev", config)
    return [record.to_contract() for record in RunReader(settings.control_db).changed_since("")]


def test_cargar_y_ejecutar_dejan_la_cola_completa_y_el_registro(tmp_path: Path, capsys):
    config = write_config(tmp_path)
    assert run(config, "cargar", "--items", "3") == 0
    assert run(config, "ejecutar", "--items", "2", "--origen", "control_room:ana") == 0
    out = capsys.readouterr().out
    assert "cargada con 3 ítems ficticios" in out and "Terminado: 5 completado(s)" in out
    (record,) = runs_of(config)
    assert (record["command"], record["origin"], record["status"], record["exit_code"]) == (
        "ejecutar", "control_room:ana", "TERMINADA", 0)
    assert record["verdict"] == "OK" and record["progress"]["step"] == "cierre"
    summary = record["summary"]
    assert summary["processed"] == {"total": 5, "ok": 5, "negocio": 0, "sistema": 0}
    assert summary["totals"] == {"Completado": 5} and summary["files"][0]["rows"] == 2
    assert summary["details"] == [
        {"label": "Fallas simuladas", "value": "dato inválido 0 %, falla técnica 0 %, revisión manual 0 %"},
        {"label": "Reintentos por fallas técnicas", "value": "0"}]
    assert run(config, "cola") == 0
    assert "2 Completado" in capsys.readouterr().out


def test_las_tareas_del_control_room_eligen_cargar_trabajar_o_las_dos(tmp_path: Path, capsys, monkeypatch):
    config = write_config(tmp_path)
    monkeypatch.setenv("RPA_TAREAS", "cargar")
    assert run(config, "ejecutar", "--items", "2", "--sin-cargar") == 0  # la tarea manda sobre --sin-cargar
    assert "pidió solo cargar" in capsys.readouterr().out
    monkeypatch.setenv("RPA_TAREAS", "trabajar")
    assert run(config, "ejecutar", "--items", "4") == 0  # solo trabaja: no carga los 4
    monkeypatch.setenv("RPA_TAREAS", "trabajar,cargar")
    assert run(config, "ejecutar", "--items", "1") == 0
    by_tasks = {record["summary"]["details"][0]["value"]: record["summary"] for record in runs_of(config)}
    load, work = "Cargar una solicitud ficticia", "Trabajar los ítems pendientes"
    assert {"label": "Tareas", "value": load} in by_tasks[load]["details"]
    assert (by_tasks[load]["files"][0]["rows"], by_tasks[load]["processed"]["total"]) == (2, 0)
    assert (by_tasks[work]["files"], by_tasks[work]["processed"]["total"]) == ([], 2)
    both = by_tasks[f"{load}, {work}"]  # en el orden del catálogo, aunque llegaron al revés
    assert (both["files"][0]["rows"], both["processed"]["total"]) == (1, 1)

    monkeypatch.setenv("RPA_TAREAS", "cargar,borrar_todo")
    assert run(config, "ejecutar") == 1
    assert "La tarea «borrar_todo» no existe en este robot" in capsys.readouterr().out
    assert len(runs_of(config)) == 3  # no trabajó ni registró otra ejecución


def test_la_tarea_personales_deja_la_mitad_completado_y_la_otra_en_excepcion(tmp_path: Path, capsys,
                                                                             monkeypatch):
    config = write_config(tmp_path)
    assert run(config, "cargar", "--items", "2") == 0  # otra solicitud: esta tarea no la toca
    monkeypatch.setenv("RPA_TAREAS", "personales")
    assert run(config, "ejecutar", "--items", "4", "--sistema", "100") == 5  # quedaron ítems No Completado
    out = capsys.readouterr().out
    assert "4 ítems ficticios con datos personales" in out and "No Completado (EX-N01, excepción prevista)" in out
    (record,) = runs_of(config)
    assert (record["exit_code"], record["verdict"]) == (5, "con observaciones")
    summary = record["summary"]
    assert summary["files"][0]["name"] == "Cola ficticia con datos personales de 4 ítems"
    assert summary["totals"] == {"Completado": 2, "No Completado": 2} and summary["retries"] == 0
    assert summary["processed"] == {"total": 4, "ok": 2, "negocio": 2, "sistema": 0}
    assert summary["details"][0] == {"label": "Tareas", "value": control_room.TASKS["personales"]}
    assert summary["details"][-1] == PLANNED_DETAIL
    queue = WorkQueue(load("dev", config).queue_db, QUEUE_NAME)
    mine, other = queue.requests()
    assert [item.status for item in queue.items(request_id=other.request_id)] == [PENDING, PENDING]
    items = queue.items(request_id=mine.request_id)
    assert [item.status for item in items] == [COMPLETED, EXCEPTION, COMPLETED, EXCEPTION]
    assert all(item.personal and item.personal[RUT].startswith("00.000.") for item in items)


def test_la_tarea_personales_con_cargar_y_trabajar_trabaja_toda_la_cola(tmp_path: Path, monkeypatch):
    config = write_config(tmp_path)
    monkeypatch.setenv("RPA_TAREAS", "personales,trabajar,cargar")
    assert run(config, "ejecutar", "--items", "2") == 5
    (record,) = runs_of(config)
    summary = record["summary"]
    assert [file["name"] for file in summary["files"]] == ["Cola ficticia de 2 ítems",
                                                          "Cola ficticia con datos personales de 2 ítems"]
    assert summary["totals"] == {"Completado": 3, "No Completado": 1}
    assert summary["details"][0]["value"] == ", ".join(control_room.TASKS.values())  # en el orden del catálogo


def test_las_fallas_cambian_el_codigo_de_salida_y_el_veredicto(tmp_path: Path):
    config = write_config(tmp_path)
    assert run(config, "ejecutar", "--negocio", "100") == 5
    assert run(config, "ejecutar", "--revision", "100") == 3
    by_code = {record["exit_code"]: record for record in runs_of(config)}
    assert by_code[5]["verdict"] == "con observaciones" and by_code[5]["summary"]["totals"] == {"No Completado": 5}
    assert by_code[3]["verdict"] == "con errores" and by_code[3]["summary"]["totals"] == {"En revisión manual": 5}
    assert run(config, "procesar") == 0  # lo que está en revisión manual no se toma solo


def test_con_pausa_no_trabaja(tmp_path: Path, capsys):
    config = write_config(tmp_path)
    settings = load("dev", config)
    ControlState(settings.control_db).set_pause("ana.perez", "mantención")
    assert run(config, "ejecutar") == 0
    assert "El robot está en pausa" in capsys.readouterr().out
    assert not settings.queue_db.exists()  # ni siquiera cargó


def test_cola_muestra_los_items_de_una_solicitud(tmp_path: Path, capsys):
    config = write_config(tmp_path)
    assert run(config, "cola") == 0
    assert "todavía no existe" in capsys.readouterr().out
    run(config, "cargar", "--items", "2")
    ref = capsys.readouterr().out.split()[1]
    assert run(config, "cola", "--solicitud", ref) == 0
    assert "fila    1" in capsys.readouterr().out
    assert run(config, "cola", "--solicitud", "R-19990101-0001") == 5


def test_el_agente_sin_direccion_queda_desactivado(tmp_path: Path, capsys):
    config = write_config(tmp_path)
    assert run(config, "agente", "--una-vez") == 0
    assert "falta control_room.url" in capsys.readouterr().out


def test_opciones_invalidas(tmp_path: Path, capsys):
    config = write_config(tmp_path)
    assert run(config, "ejecutar", "--negocio", "70", "--revision", "40") == 2  # configuración: EXPCLASS01
    assert "Las opciones de la simulación no son válidas" in capsys.readouterr().err
    assert run(config, "secrets", "check", "SPF") == 2
    assert "la única de este robot es CONTROL_ROOM" in capsys.readouterr().err


def test_una_ejecucion_cortada_queda_interrumpida_y_sus_items_se_retoman(tmp_path: Path):
    config = write_config(tmp_path)
    run(config, "cargar", "--items", "1")
    settings = load("dev", config)
    with closing(sqlite3.connect(settings.queue_db)) as db, db:
        db.execute("UPDATE queue_item SET status = 'Procesando'")  # la ejecución anterior murió a mitad
    old = RunRegistry(settings.control_db, pid=1).start("ejecutar", "manual").run_id
    assert run(config, "procesar") == 0
    records = {record["run_id"]: record for record in runs_of(config)}
    assert records[old]["status"] == "INTERRUMPIDA"
    assert [record["summary"]["processed"]["ok"] for record in records.values() if record["run_id"] != old] == [1]
