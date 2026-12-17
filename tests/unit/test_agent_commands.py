"""Comandos del Control Room en el agente: diario (una sola vez), pausa, candado, respaldo y retención,
cada estado del resultado, y el ciclo del agente con la espera larga contra el Control Room falso."""

from __future__ import annotations

import contextlib
import sqlite3
import threading
import time
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

import pytest

from rpa_core.agent import (
    ERROR,
    NO_CHANGE,
    OK,
    REJECTED,
    WAITING,
    Agent,
    Command,
    CommandExecutor,
    ControlRoomClient,
    Outcome,
    ProcessInfo,
)
from rpa_core.locks import AlreadyRunningError
from rpa_core.queue import EXCEPTION, PENDING, NewItem, QueueReader, WorkQueue
from rpa_core.runs import ControlState, RunReader
from rpa_core.timeutil import FixedClock
from tests.fake_control_room import TOKEN, FakeControlRoom

QUEUE = "Q_Carga_Promociones_(RPA00166)"
PROCESS = ProcessInfo(code="RPA00166", name="Carga Promociones Pangui", queue=QUEUE, version="0.1.0")


@pytest.fixture
def clock() -> FixedClock:
    return FixedClock(datetime(2026, 12, 7, 16, 5, 12, tzinfo=UTC))  # 13:05:12 en Chile


@contextlib.contextmanager
def free_lock(path: Path, *, what: str = "") -> Iterator[None]:
    yield


@contextlib.contextmanager
def busy_lock(path: Path, *, what: str = "") -> Iterator[None]:
    raise AlreadyRunningError(f"Ya hay otra ejecución de {what} en curso")
    yield  # pragma: no cover


@pytest.fixture
def robot(tmp_path: Path, clock: FixedClock) -> SimpleNamespace:
    runtime = tmp_path / "runtime"
    queue = WorkQueue(runtime / "rpa00166.db", QUEUE, clock=clock)
    request = queue.add_request(source="carpeta", source_name="a.xlsx", content_sha256="a",
                                items=[NewItem(row, f"SKU{row}", {}, action="CREAR") for row in (2, 3)])
    calls: list[str] = []

    def close(command: Command, work: WorkQueue) -> Outcome:
        calls.append(command.command_id)
        uid = command.target["item_uid"]
        if work.item(uid).status != PENDING:
            return Outcome(REJECTED, "ya terminó")
        work.update_item(uid, event="CERRADO_CONTROL_ROOM", status=EXCEPTION, actor=command.actor,
                         detail=command.reason)
        return Outcome(OK, "cerrado")

    def boom(command: Command, work: WorkQueue) -> Outcome:
        raise RuntimeError("falló el manejador")

    return SimpleNamespace(runtime=runtime, queue=queue, items=queue.items(request_id=request.request_id),
                           control=ControlState(runtime / "control.db", clock=clock), calls=calls,
                           handlers={"close_item": close, "boom": boom}, clock=clock)


def _executor(robot: SimpleNamespace, *, lock=free_lock, keep_days: int = 30) -> CommandExecutor:
    return CommandExecutor(robot.control, queue_db=robot.runtime / "rpa00166.db", queue_name=QUEUE,
                           lock_path=robot.runtime / "carga_spf.lock", backups_dir=robot.runtime / "respaldos",
                           handlers=robot.handlers, lock=lock, clock=robot.clock, keep_days=keep_days)


def _command(kind: str, command_id: str = "c4f1a2b3c4d5e6f7", reason: str | None = "motivo",
             **target: str) -> dict:
    return {"command_id": command_id, "kind": kind, "target": target, "reason": reason, "requested_by": "ana.perez",
            "requested_at": "2026-12-07T16:05:00Z"}


# --- pausa ---------------------------------------------------------------------------------------------

def test_pausar_y_reanudar_con_sus_estados(robot):
    executor = _executor(robot)

    assert executor.execute(_command("pause", "p1", reason="Mantención del SPF"))[1].status == OK
    assert robot.control.pause().reason == "Mantención del SPF"
    assert executor.execute(_command("pause", "p2"))[1].status == NO_CHANGE
    assert executor.execute(_command("resume", "r1", reason=None))[1].status == OK
    assert robot.control.pause() is None
    assert executor.execute(_command("resume", "r2"))[1].status == NO_CHANGE


def test_pausar_sin_motivo_se_rechaza(robot):
    command_id, outcome = _executor(robot).execute(_command("pause", reason="   "))
    assert (command_id, outcome.status) == ("c4f1a2b3c4d5e6f7", REJECTED)
    assert robot.control.pause() is None


# --- una sola vez -----------------------------------------------------------------------------------------

def test_un_comando_repetido_no_se_aplica_dos_veces_y_reenvia_su_resultado(robot):
    executor = _executor(robot)
    command = _command("close_item", item_uid=robot.items[0].item_uid)

    first = executor.execute(command)[1]
    second = executor.execute(command)[1]

    assert first == second and first.status == OK
    assert robot.calls == ["c4f1a2b3c4d5e6f7"]
    assert robot.control.command_result("c4f1a2b3c4d5e6f7").status == OK


def test_con_el_robot_ejecutando_queda_esperando_y_se_aplica_despues(robot):
    command = _command("close_item", item_uid=robot.items[0].item_uid)

    waiting = _executor(robot, lock=busy_lock).execute(command)[1]

    assert waiting.status == WAITING and "ejecutando" in waiting.detail
    assert robot.control.command_result("c4f1a2b3c4d5e6f7") is None  # esperando no se anota
    assert robot.queue.item(robot.items[0].item_uid).status == PENDING
    assert not (robot.runtime / "respaldos").exists()
    assert _executor(robot).execute(command)[1].status == OK


# --- respaldo y retención -----------------------------------------------------------------------------------

def test_antes_de_cambiar_la_cola_se_respalda_con_la_api_de_backup(robot):
    uid = robot.items[0].item_uid
    outcome = _executor(robot).execute(_command("close_item", item_uid=uid))[1]

    (folder,) = (robot.runtime / "respaldos").iterdir()
    assert folder.name == "20261207-130512 control-room close_item c4f1a2b3"
    assert folder.name in outcome.detail
    with contextlib.closing(sqlite3.connect(folder / "rpa00166.db")) as backup:
        status = backup.execute("SELECT status FROM queue_item WHERE item_uid = ?", (uid,)).fetchone()[0]
    assert status == PENDING  # la copia es de antes del cambio
    assert robot.queue.item(uid).status == EXCEPTION
    history = robot.queue.history(uid)[-1]
    assert (history["actor"], history["detail"]) == ("CONTROL_ROOM:ana.perez", "motivo")


def test_si_el_manejador_no_cambia_nada_el_respaldo_se_borra(robot):
    uid = robot.items[0].item_uid
    robot.queue.update_item(uid, event="LISTO", status="Completado")

    outcome = _executor(robot).execute(_command("close_item", item_uid=uid))[1]

    assert outcome.status == REJECTED
    assert list((robot.runtime / "respaldos").iterdir()) == []


def test_solo_se_borran_los_respaldos_del_control_room_de_mas_de_30_dias(robot):
    backups = robot.runtime / "respaldos"
    old = backups / "20261101-090000 control-room close_item aaaaaaaa"
    recent = backups / "20261120-090000 control-room close_item bbbbbbbb"
    manual = backups / "20261001-150825 antes de borrar R-20261001-0001"
    for folder in (old, recent, manual):
        folder.mkdir(parents=True)

    _executor(robot).execute(_command("close_item", item_uid=robot.items[0].item_uid))

    assert not old.exists()
    assert recent.exists() and manual.exists()


# --- rechazos y errores ----------------------------------------------------------------------------------------

def test_un_cambio_a_la_cola_sin_motivo_se_rechaza_sin_respaldo(robot):
    outcome = _executor(robot).execute(_command("close_item", reason=None, item_uid=robot.items[0].item_uid))[1]
    assert outcome.status == REJECTED and "motivo" in outcome.detail
    assert not (robot.runtime / "respaldos").exists()


def test_un_comando_desconocido_se_rechaza_y_se_anota(robot):
    outcome = _executor(robot).execute(_command("run_now"))[1]
    assert outcome.status == REJECTED and "run_now" in outcome.detail
    assert robot.control.command_result("c4f1a2b3c4d5e6f7").status == REJECTED


def test_un_comando_invalido_se_rechaza(robot):
    command_id, outcome = _executor(robot).execute({"kind": "pause", "requested_by": "ana"})
    assert (command_id, outcome.status) == (None, REJECTED)
    command_id, outcome = _executor(robot).execute({"command_id": "c1", "kind": "pause", "target": [1],
                                                    "requested_by": "ana"})
    assert (command_id, outcome.status) == ("c1", REJECTED)


def test_una_falla_del_manejador_es_error_y_se_anota(robot):
    outcome = _executor(robot).execute(_command("boom"))[1]
    assert outcome.status == ERROR and outcome.detail.startswith("RuntimeError: falló el manejador")
    assert robot.control.command_result("c4f1a2b3c4d5e6f7").status == ERROR


def test_sin_la_cola_no_hay_nada_que_cambiar(tmp_path, robot):
    executor = CommandExecutor(robot.control, queue_db=tmp_path / "no-existe.db", queue_name=QUEUE,
                               lock_path=tmp_path / "x.lock", backups_dir=tmp_path / "respaldos",
                               handlers=robot.handlers, lock=free_lock, clock=robot.clock)
    assert executor.execute(_command("close_item", item_uid="R1:2"))[1].status == REJECTED


def test_el_motivo_queda_en_una_linea_y_acotado():
    command = Command.from_contract({"command_id": "c1", "kind": "close_item", "requested_by": " ana ",
                                     "reason": "línea uno\nlínea   dos" + "x" * 600})
    assert command.reason.startswith("línea uno línea dos") and len(command.reason) == 500
    assert command.requested_by == "ana" and command.actor == "CONTROL_ROOM:ana"


# --- el agente con la espera larga -----------------------------------------------------------------------

@pytest.fixture
def room() -> Iterator[FakeControlRoom]:
    with FakeControlRoom() as fake:
        yield fake


def _agent(robot: SimpleNamespace, room: FakeControlRoom, *, interval_s: float = 15, sleep=None) -> Agent:
    client = ControlRoomClient(room.url, TOKEN, timeout_s=5)
    return Agent(client, QueueReader(robot.runtime / "rpa00166.db", QUEUE), RunReader(robot.runtime / "control.db"),
                 PROCESS, clock=robot.clock, host="SRV-RPA01", pid=4321, interval_s=interval_s, sleep=sleep,
                 executor=_executor(robot))


def test_el_agente_aplica_un_comando_e_informa_su_resultado(robot, room):
    agent = _agent(robot, room)
    room.queue_command("pause", command_id="cpausa01", reason="Mantención del SPF")

    assert agent.process_commands(0) == 1

    (result,) = room.results["cpausa01"]
    assert result["status"] == OK and "Mantención del SPF" in result["detail"]
    assert result["at"] == "2026-12-07T16:05:12Z"
    agent.cycle()
    state = room.heartbeats[-1]["state"]
    assert state["paused"] is True
    assert state["pause"] == {"since": "2026-12-07T16:05:12Z", "by": "ana.perez", "reason": "Mantención del SPF"}


def test_si_el_informe_se_pierde_el_comando_llega_de_nuevo_y_no_se_aplica_dos_veces(robot, room):
    agent = _agent(robot, room)
    uid = robot.items[0].item_uid
    room.queue_command("close_item", command_id="ccierre1", target={"item_uid": uid})
    room.fail_next("commands/ccierre1/result", 503)

    agent.process_commands(0)  # se aplica, pero el informe falla
    assert "ccierre1" not in room.results
    room.queue_command("close_item", command_id="ccierre1", target={"item_uid": uid})  # el Control Room lo reentrega
    agent.process_commands(0)

    assert robot.calls == ["ccierre1"]
    assert [result["status"] for result in room.results["ccierre1"]] == [OK]
    assert len([folder for folder in (robot.runtime / "respaldos").iterdir()]) == 1


def test_entre_ciclos_la_espera_larga_entrega_los_comandos_al_momento(robot, room):
    agent = _agent(robot, room, interval_s=4)
    thread = threading.Thread(target=agent.run_forever, daemon=True)
    thread.start()
    try:
        deadline = time.monotonic() + 3
        while not room.heartbeats and time.monotonic() < deadline:
            time.sleep(0.02)
        room.queue_command("pause", command_id="cespera1", reason="prueba")
        deadline = time.monotonic() + 3
        while "cespera1" not in room.results and time.monotonic() < deadline:
            time.sleep(0.02)
        assert room.results["cespera1"][0]["status"] == OK
        assert len(room.heartbeats) == 1  # llegó durante la espera, antes del próximo ciclo
        waits = [call["query"]["wait"][0] for path, call, _ in room.calls if path == "commands"]
        assert waits and int(waits[0]) in (3, 4)
    finally:
        agent.stop()
        thread.join(timeout=10)


def test_un_control_room_sin_comandos_no_detiene_al_agente(robot, room):
    room.commands_supported = False
    delays: list[float] = []

    def sleep(seconds: float) -> bool:
        delays.append(seconds)
        return len(delays) >= 2

    agent = _agent(robot, room, interval_s=5, sleep=sleep)
    agent.run_forever()

    assert len(room.calls_to("heartbeat")) == 2
    assert len([1 for path, *_ in room.calls if path == "commands"]) == 1  # no insiste hasta 30 min después
    assert all(4 <= delay <= 5 for delay in delays)


def test_sin_ejecutor_el_agente_duerme_como_antes(robot, room):
    delays: list[float] = []

    def sleep(seconds: float) -> bool:
        delays.append(seconds)
        return True

    client = ControlRoomClient(room.url, TOKEN, timeout_s=5)
    agent = Agent(client, QueueReader(robot.runtime / "rpa00166.db", QUEUE), RunReader(robot.runtime / "control.db"),
                  PROCESS, clock=robot.clock, host="SRV-RPA01", pid=4321, sleep=sleep)
    agent.run_forever()

    assert delays == [15]
    assert agent.process_commands(0) == 0
    assert not [1 for path, *_ in room.calls if path == "commands"]


def test_con_ejecutor_el_agente_aplica_los_plazos_con_su_control_db(robot, room):
    """Sin pasarle ``control``: usa el ``ControlState`` del ejecutor, que ya escribe en ``control.db``."""
    agent = _agent(robot, room)

    result = agent.cycle()

    assert agent.control is robot.control and result.retention is not None
    assert robot.control.personal_data().applied_at == "2026-12-07T16:05:12Z"


# --- «Cambiar estado» sin que el proceso lo arme -------------------------------------------------------------

def _bare_agent(executor: CommandExecutor) -> None:
    from rpa_core.agent import Agent, ProcessInfo

    process = ProcessInfo(code="RPA9999", name="Proceso cualquiera", queue=QUEUE, version="1.0.0")
    Agent(SimpleNamespace(), SimpleNamespace(), SimpleNamespace(), process, executor=executor, host="SRV", pid=1)


def test_el_agente_aplica_cambiar_estado_aunque_el_proceso_no_lo_arme(robot):
    executor = _executor(robot)
    assert "change_status" not in executor.handlers
    _bare_agent(executor)
    uid = robot.items[0].item_uid
    robot.queue.update_item(uid, event="X", progress={"revision_manual": "EX-S02: revisar"})
    _, outcome = executor.execute(_command("change_status", "s1", items=[uid], to="Pendiente"))
    assert outcome.status == OK and outcome.detail.startswith("1 ítem a Pendiente")
    item = robot.queue.item(uid)
    assert item.status == PENDING and "revision_manual" not in item.progress
    assert robot.queue.history(uid)[-1]["actor"] == "CONTROL_ROOM:ana.perez"


def test_el_agente_no_reemplaza_el_cambiar_estado_del_proceso(robot):
    def own(command: Command, work: WorkQueue) -> Outcome:
        return Outcome(OK, "con las reglas del proceso")

    robot.handlers["change_status"] = own
    executor = _executor(robot)
    _bare_agent(executor)
    assert executor.handlers["change_status"] is own
