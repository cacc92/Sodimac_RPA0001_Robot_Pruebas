"""La consola de RPA0001 de punta a punta, con la cola en un Control Room falso (``FakeCentralRoom``)."""

from __future__ import annotations

import io
import json
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

from rpa0001.cli import PLANNED_DETAIL, main
from rpa0001.loader import QUEUE_NAME, RUT
from rpa_core.queue import COMPLETED, EXCEPTION, PENDING, WORKING, NewItem, WorkQueue
from tests.fake_central import FakeCentralRoom
from tests.rpa0001_support import TEST_VARIABLES, start_line


@pytest.fixture
def room() -> Iterator[FakeCentralRoom]:
    with FakeCentralRoom() as fake:
        fake.variables.update(TEST_VARIABLES)
        yield fake


@dataclass
class Launch:
    """Lo que le entrega el agente de escritorio al robot al partir (en las pruebas, las tareas cambian)."""

    url: str
    tasks: list[str] | None = None
    credentials: dict[str, dict[str, Any]] | None = None


@pytest.fixture
def config(tmp_path: Path, room: FakeCentralRoom, monkeypatch: pytest.MonkeyPatch) -> Launch:
    monkeypatch.chdir(tmp_path)  # el agente de escritorio lo inicia en la carpeta del robot
    return Launch(room.url)


def run(config: Launch, *args: str) -> int:
    line = start_line(config.url, tasks=config.tasks, credentials=config.credentials)
    return main(list(args), stdin=io.StringIO(line))


def runs_of(room: FakeCentralRoom) -> list[dict]:
    return list(room.c_runs.values())


def test_con_otra_cola_en_la_maquina_no_trabaja(config: Launch, room: FakeCentralRoom, tmp_path: Path, capsys):
    """La usó una versión anterior después del paso: el Control Room no sabe lo que hizo, y se haría dos veces."""
    assert run(config, "cargar", "--items", "2") == 0
    (tmp_path / "runtime").mkdir(exist_ok=True)
    left = WorkQueue(tmp_path / "runtime" / "rpa0001.db", QUEUE_NAME)
    left.add_request(source="archivo", source_name="otra.xlsx", content_sha256="h1",
                     items=[NewItem(row_number=1, key="K1", payload={})])
    capsys.readouterr()
    assert run(config, "ejecutar", "--sin-cargar") == 1
    assert "En esta máquina hay otra cola, en rpa0001.db" in capsys.readouterr().out
    assert runs_of(room) == [] and {item["status"] for item in room.c_items.values()} == {PENDING}  # ni se registró
    (tmp_path / "runtime" / "rpa0001.db").unlink()
    assert run(config, "ejecutar", "--sin-cargar") == 0
    assert {item["status"] for item in room.c_items.values()} == {COMPLETED}


def test_cargar_y_ejecutar_dejan_la_cola_completa_y_el_registro(config: Launch, room: FakeCentralRoom, capsys):
    assert run(config, "cargar", "--items", "3") == 0
    assert run(config, "ejecutar", "--items", "2", "--origen", "control_room:ana") == 0
    out = capsys.readouterr().out
    assert "cargada con 3 ítems ficticios" in out and "Terminado: 5 completado(s)" in out
    (record,) = runs_of(room)
    assert (record["command"], record["origin"], record["status"], record["exit_code"]) == (
        "ejecutar", "control_room:ana", "TERMINADA", 0)
    assert record["verdict"] == "OK" and record["progress"]["step"] == "cierre"
    summary = record["summary"]
    assert summary["processed"] == {"total": 5, "ok": 5, "negocio": 0, "sistema": 0}
    assert summary["totals"] == {"Completado": 5} and summary["files"][0]["rows"] == 2
    assert summary["details"] == [
        {"label": "Fallas simuladas", "value": "dato inválido 0 %, falla técnica 0 %, revisión manual 0 %"},
        {"label": "Reintentos por fallas técnicas", "value": "0"}]
    assert all(room.events(uid)[:2] == ["CREADO", "TOMADO"] for uid in room.c_items)  # cada uno, prestado
    assert any(batch["run_id"] == record["run_id"] for batch in room.logs.values())  # su registro, allá
    assert run(config, "cola") == 0
    assert "2 Completado" in capsys.readouterr().out
    assert not (Path.cwd() / "runtime" / "rpa0001.db").exists()  # la cola ya no vive en la máquina


def test_las_tareas_del_control_room_eligen_cargar_trabajar_o_las_dos(config: Launch, room: FakeCentralRoom, capsys,
                                                                      monkeypatch):
    config.tasks = ["cargar"]
    assert run(config, "ejecutar", "--items", "2", "--sin-cargar") == 0  # la tarea manda sobre --sin-cargar
    assert "pidió solo cargar" in capsys.readouterr().out
    config.tasks = ["trabajar"]
    assert run(config, "ejecutar", "--items", "4") == 0  # solo trabaja: no carga los 4
    config.tasks = ["trabajar", "cargar"]
    assert run(config, "ejecutar", "--items", "1") == 0
    by_tasks = {record["summary"]["details"][0]["value"]: record["summary"] for record in runs_of(room)}
    load, work = "Cargar una solicitud ficticia", "Trabajar los ítems pendientes"
    assert (by_tasks[load]["files"][0]["rows"], by_tasks[load]["processed"]["total"]) == (2, 0)
    assert (by_tasks[work]["files"], by_tasks[work]["processed"]["total"]) == ([], 2)
    both = by_tasks[f"{load}, {work}"]
    assert (both["files"][0]["rows"], both["processed"]["total"]) == (1, 1)
    config.tasks = ["cargar", "borrar_todo"]
    assert run(config, "ejecutar") == 1
    assert "La tarea «borrar_todo» no existe en este robot" in capsys.readouterr().out
    assert len(runs_of(room)) == 3  # no trabajó ni registró otra ejecución


def test_la_tarea_personales_deja_la_mitad_completado_y_la_otra_en_excepcion(config: Launch, room: FakeCentralRoom,
                                                                             capsys, monkeypatch):
    assert run(config, "cargar", "--items", "2") == 0  # otra solicitud: esta tarea no la toca
    config.tasks = ["personales"]
    assert run(config, "ejecutar", "--items", "4", "--sistema", "100") == 5
    out = capsys.readouterr().out
    assert "4 ítems ficticios con datos personales" in out and "No Completado (EX-N01, excepción prevista)" in out
    (record,) = runs_of(room)
    assert (record["exit_code"], record["verdict"]) == (5, "con observaciones")
    summary = record["summary"]
    assert summary["totals"] == {"Completado": 2, "No Completado": 2} and summary["retries"] == 0
    assert summary["details"][-1] == PLANNED_DETAIL
    other, mine = list(room.c_requests)
    statuses = {uid: item["status"] for uid, item in room.c_items.items()}
    assert [status for uid, status in statuses.items() if uid.startswith(other)] == [PENDING, PENDING]
    assert [status for uid, status in statuses.items() if uid.startswith(mine)] == [COMPLETED, EXCEPTION, COMPLETED,
                                                                                    EXCEPTION]
    assert all(item["personal"][RUT].startswith("00.000.") for uid, item in room.c_items.items()
               if uid.startswith(mine))


def test_las_fallas_cambian_el_codigo_de_salida_y_el_veredicto(config: Launch, room: FakeCentralRoom):
    assert run(config, "ejecutar", "--negocio", "100") == 5
    assert run(config, "ejecutar", "--revision", "100") == 3
    by_code = {record["exit_code"]: record for record in runs_of(room)}
    assert by_code[5]["verdict"] == "con observaciones" and by_code[5]["summary"]["totals"] == {"No Completado": 5}
    assert by_code[3]["verdict"] == "con errores" and by_code[3]["summary"]["totals"] == {"En revisión manual": 5}
    assert run(config, "procesar") == 0  # lo que está en revisión manual no se toma solo


def test_con_pausa_en_el_control_room_no_trabaja(config: Launch, room: FakeCentralRoom, capsys):
    room.paused = {"since": "2026-12-18T11:00:00Z", "by": "ana.perez", "reason": "mantención"}
    assert run(config, "ejecutar") == 0
    out = capsys.readouterr().out
    assert "El robot está en pausa" in out and "ana.perez" in out and "mantención" in out
    assert room.c_requests == {} and room.c_runs == {}  # ni siquiera cargó


def test_una_ejecucion_a_la_vez_aunque_sea_en_otra_maquina(config: Launch, room: FakeCentralRoom, capsys):
    room.c_runs["otra"] = {"run_id": "otra", "host": "SRV-RPA02", "status": "EN_CURSO"}
    assert run(config, "ejecutar") == 1
    assert "ya tiene una ejecución en curso en SRV-RPA02" in capsys.readouterr().out


def test_sin_control_room_no_se_trabaja(config: Launch, room: FakeCentralRoom, capsys):
    room.down = True
    assert run(config, "ejecutar") == 3  # desde la 3.0.0 no parte: sus variables viven allá (EXPCLASS02)
    assert "variables, HTTP 503" in capsys.readouterr().err


def test_cola_muestra_los_items_de_una_solicitud(config: Launch, room: FakeCentralRoom, capsys):
    assert run(config, "cola") == 0
    assert "no tiene solicitudes" in capsys.readouterr().out
    run(config, "cargar", "--items", "2")
    ref = capsys.readouterr().out.split()[1]
    assert run(config, "cola", "--solicitud", ref) == 0
    assert "fila    1" in capsys.readouterr().out
    assert run(config, "cola", "--solicitud", "R-19990101-0001") == 5


def test_iniciado_sin_el_agente_de_escritorio_no_trabaja(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys):
    """Desde el agente 3.0.0 el robot no lee su configuración de archivos: sin la línea de arranque, lo dice."""
    monkeypatch.chdir(tmp_path)
    assert main(["ejecutar"], stdin=io.StringIO("")) == 2
    assert "se inicia desde el agente de escritorio" in capsys.readouterr().err
    assert main(["agente", "--una-vez"], stdin=io.StringIO("{}\n")) == 2
    assert not (tmp_path / "runtime").exists() and not (tmp_path / "config").exists()


def test_usa_las_variables_del_control_room_y_dice_cual_no_sirve(config: Launch, room: FakeCentralRoom, capsys):
    room.variables["ITEMS_POR_CARGA"] = "3"
    assert run(config, "cargar") == 0
    assert "cargada con 3 ítems" in capsys.readouterr().out
    declared = room.declared[-1]
    assert declared["config_hash"] and set(declared["config"]["variables"]) >= {"ITEMS_POR_CARGA", "MAX_INTENTOS"}
    room.variables["MAX_INTENTOS"] = "tres"
    assert run(config, "ejecutar") == 2
    assert "no cumplen su tipo MAX_INTENTOS" in capsys.readouterr().err


def test_la_cuenta_ficticia_llega_y_su_clave_no_se_escribe(config: Launch, room: FakeCentralRoom):
    secret = "clave-de-prueba-Zq7"  # inventada para las pruebas
    config.credentials = {"SISTEMA_FICTICIO": {"user": "rpa.ficticio", "secret": secret}}
    assert run(config, "ejecutar", "--items", "1") == 0
    sent = json.dumps([body for _resource, body, _headers in room.calls], ensure_ascii=False)
    assert "rpa.ficticio" in sent and secret not in sent  # el registro técnico dice el usuario, nunca la clave
    log = (Path.cwd() / "logs").rglob("*.jsonl")
    assert all(secret not in path.read_text(encoding="utf-8") for path in log)


def test_opciones_invalidas(config: Launch, capsys):
    assert run(config, "ejecutar", "--negocio", "70", "--revision", "40") == 2  # configuración: EXPCLASS01
    assert "Las opciones de la simulación no son válidas" in capsys.readouterr().err


def test_una_ejecucion_cortada_queda_interrumpida_y_su_item_vuelve(config: Launch, room: FakeCentralRoom):
    import socket

    run(config, "cargar", "--items", "1")
    (uid,) = room.c_items
    room.c_runs["vieja"] = {"run_id": "vieja", "host": socket.gethostname(), "status": "EN_CURSO"}
    room.c_items[uid].update(status=WORKING, lease={"run_id": "vieja", "host": socket.gethostname(), "until": "x"})
    assert run(config, "procesar") == 0
    assert room.c_runs["vieja"]["status"] == "INTERRUMPIDA"
    assert room.c_items[uid]["status"] == COMPLETED and "RETOMADO" in room.events(uid)
