"""El agente 2.0 pasa la cola al Control Room solo, una vez, y desde ahí trabaja contra ella."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path

import pytest

from rpa_core.agent import Agent, CommandExecutor, ControlRoomClient, ProcessInfo
from rpa_core.central import Adoption, ControlRoomQueue, Outbox
from rpa_core.queue import NewItem, QueueReader, WorkQueue
from rpa_core.runs import ControlState, RunReader, RunRegistry
from tests.fake_central import FakeCentralRoom
from tests.fake_control_room import TOKEN

QUEUE = "Q_PRUEBA"


class Clock:
    def __init__(self, moment: datetime) -> None:
        self.moment = moment

    def now(self) -> datetime:
        return self.moment


@pytest.fixture
def runtime(tmp_path: Path) -> Path:
    folder = tmp_path / "runtime"
    folder.mkdir()
    queue = WorkQueue(folder / "robot.db", QUEUE)
    queue.add_request(source="archivo", source_name="a.xlsx", content_sha256="h1",
                      items=[NewItem(row_number=row, key=f"K{row}", payload={}) for row in (1, 2)])
    RunRegistry(folder / "control.db", pid=1).start("ejecutar", "manual")
    return folder


def agent_for(room: FakeCentralRoom, runtime: Path, clock: Clock | None = None) -> Agent:
    client = ControlRoomClient(room.url, TOKEN)
    executor = CommandExecutor(ControlState(runtime / "control.db"), queue_db=runtime / "robot.db", queue_name=QUEUE,
                               lock_path=runtime / "trabajo.lock", backups_dir=runtime / "respaldos", handlers={})
    outbox = Outbox(runtime / "buzon-agente.db", client, sleep=lambda _: None)

    def for_command(actor: str, command_id: str) -> ControlRoomQueue:
        queue = ControlRoomQueue(client, QUEUE, outbox=outbox, actor=actor)
        queue.key_seed = command_id
        return queue

    agent = Agent(client, QueueReader(runtime / "robot.db", QUEUE), RunReader(runtime / "control.db"),
                  ProcessInfo(code="RPA9999", name="Prueba", queue=QUEUE, version="1.0.0"), executor=executor,
                  central_queue=for_command, host="SRV-A", pid=4321)
    agent.adoption = Adoption(client=client, queue_db=runtime / "robot.db", queue_name=QUEUE,
                              control_db=runtime / "control.db", lock_path=runtime / "trabajo.lock",
                              sync=agent.copy_cycle, **({"clock": clock} if clock else {}))
    return agent


@pytest.fixture
def room() -> Iterator[FakeCentralRoom]:
    with FakeCentralRoom(central=False) as fake:
        yield fake


def test_el_agente_manda_lo_ultimo_pasa_la_cola_y_deja_la_maquina_sin_bases(room: FakeCentralRoom, runtime: Path):
    agent = agent_for(room, runtime)
    result = agent.cycle()
    assert result.central and agent.central and room.central
    assert room.adopted == [{"up_to_hist_id": 2, "db_id": room.queue_db_id}]  # la copia llegó completa antes
    assert len(room.items) == 2  # lo último de la copia, que el Control Room adopta como su cola
    assert not (runtime / "robot.db").exists() and not (runtime / "control.db").exists()
    assert len(list(runtime.glob("robot.db.migrada-*"))) == 1 and len(list(runtime.glob("control.db.migrada-*"))) == 1
    sent = len(room.calls_to("queue"))
    agent.cycle()  # desde ahora, solo el latido
    assert len(room.calls_to("queue")) == sent
    assert room.heartbeats[-1]["agent"]["version"] == "3.0.1"


def test_un_item_largo_no_impide_pasar_la_cola(room: FakeCentralRoom, runtime: Path):
    """Si el Control Room rechaza un solo ítem, rechaza la copia entera: el robot quedaría sin su cola."""
    queue = WorkQueue(runtime / "robot.db", QUEUE)
    skus = [9_000_000 + number for number in range(5000)]
    request = queue.add_request(
        source="archivo", source_name="largo.xlsx", content_sha256="h2", detail="d" * 12_000,
        items=[NewItem(row_number=1, key=",".join(str(sku) for sku in skus), payload={"skus": skus, "fila": 1}),
               NewItem(row_number=2, key="9000001", payload={"skus": [9000001]})])
    queue.update_item(f"{request.request_id}:1", event="REVISION", detail="x" * 12_000, exception_code="EX-S10",
                      exception_detail="y" * 12_000, progress={"etapa": "reglas", "revision_manual": "z" * 9000})
    agent = agent_for(room, runtime)
    assert agent.cycle().central and room.adopted
    long, short = (room.items[f"{request.request_id}:{row}"] for row in (1, 2))
    assert long["key"].startswith("9000000,9000001,") and len(long["key"]) == 200
    assert long["payload"]["fila"] == 1 and long["payload"]["skus"][:2] == skus[:2]
    assert long["progress"]["etapa"] == "reglas" and long["progress"]["revision_manual"].startswith("zzz")
    assert short["key"] == "9000001" and short["payload"] == {"skus": [9000001]}  # los que caben van tal cual


def test_con_un_control_room_anterior_sigue_con_la_copia(runtime: Path):
    with FakeCentralRoom(central=False, supported=False) as old:
        agent = agent_for(old, runtime)
        result = agent.cycle()
        assert not result.central and not agent.central
        assert (runtime / "robot.db").exists() and old.calls_to("queue")


def test_si_la_copia_no_llega_completa_no_pasa_y_lo_reintenta(room: FakeCentralRoom, runtime: Path):
    agent = agent_for(room, runtime)
    room.fail_next("queue", 500)  # el último lote de la copia no llegó
    agent.cycle()
    assert not agent.central and (runtime / "robot.db").exists() and room.adopted == []
    agent.cycle()
    assert agent.central and room.adopted


def test_las_bases_renombradas_se_borran_a_los_30_dias(room: FakeCentralRoom, runtime: Path):
    agent_for(room, runtime, Clock(datetime(2026, 12, 18, 15, tzinfo=UTC))).cycle()
    (renamed,) = runtime.glob("robot.db.migrada-*")
    later = agent_for(room, runtime, Clock(datetime(2027, 1, 20, 15, tzinfo=UTC)))
    later.central = False  # un agente que parte de nuevo pregunta otra vez
    later.cycle()
    assert not renamed.exists()


def test_cambiar_estado_se_aplica_en_la_cola_del_control_room_una_sola_vez(room: FakeCentralRoom, runtime: Path):
    agent = agent_for(room, runtime)
    agent.cycle()
    uid = next(iter(room.c_items))  # la copia ya es la cola
    for _ in range(2):  # el mismo comando entregado dos veces (por ejemplo, se perdió su resultado)
        room.queue_command("change_status", command_id="c0123456789abcdef",
                           target={"items": [uid], "to": "No Completado"}, reason="No corresponde")
        agent.process_commands(0)
    assert room.c_items[uid]["status"] == "No Completado"
    assert room.events(uid).count("CAMBIO_DE_ESTADO") == 1
    assert [result["status"] for result in room.results["c0123456789abcdef"]] == ["ok", "sin_cambios"]
    assert not (runtime / "control.db").exists()  # aplicar comandos no vuelve a crear bases en la máquina
