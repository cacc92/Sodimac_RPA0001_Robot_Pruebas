"""El agente 2.0 pasa la cola al Control Room solo, una vez, y desde ahí trabaja contra ella."""

from __future__ import annotations

import sqlite3
from collections.abc import Iterator
from datetime import UTC, datetime
from functools import partial
from pathlib import Path

import pytest

from rpa_core import dbutil
from rpa_core.agent import Agent, CommandExecutor, ControlRoomClient, ProcessInfo, service
from rpa_core.central import Adoption, ControlRoomQueue, Outbox, adopt, queue_left_here
from rpa_core.queue import COMPLETED, NewItem, QueueReader, WorkQueue, reader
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
    assert room.heartbeats[-1]["agent"]["version"] == "3.1.0"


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


def test_mientras_espera_pasar_la_base_no_se_toca(room: FakeCentralRoom, runtime: Path,
                                                 monkeypatch: pytest.MonkeyPatch):
    """Una ejecución de la versión anterior puede estar trabajando con ella, y el respaldo tiene que servirle a esa
    versión si hay que volver atrás. Antes, los plazos de los datos personales la abrían para escribir y la pasaban al
    formato nuevo."""
    opened: list[object] = []
    monkeypatch.setattr(service, "WorkQueue", lambda *args, **options: opened.append(args))
    room.personal_data = {"anonymize_after_days": 90, "delete_after_days": 365}
    before = (runtime / "robot.db").read_bytes()
    agent = agent_for(room, runtime)
    room.fail_next("queue", 500)  # este ciclo todavía no la pasa
    agent.cycle()
    assert not agent.central and opened == [] and (runtime / "robot.db").read_bytes() == before
    agent.cycle()
    assert agent.central and opened == []
    with FakeCentralRoom(central=False, supported=False) as old:  # uno anterior no la recibe: ahí se aplican
        (runtime / "robot.db").write_bytes(before)
        agent_for(old, runtime).cycle()
    assert len(opened) == 1


def test_una_cola_creada_al_volver_a_la_version_anterior_no_se_pierde(room: FakeCentralRoom, runtime: Path):
    """La cola ya vive en el Control Room, alguien volvió a la versión anterior y siguió trabajando: esa cola nueva no
    se renombra como respaldo (se borraría a los 30 días). Queda donde está y el Control Room lo muestra."""
    agent_for(room, runtime).cycle()
    known = next(iter(room.c_requests))
    WorkQueue(runtime / "robot.db", QUEUE).add_request(
        source="archivo", source_name="nuevo.xlsx", content_sha256="h9", items=[NewItem(row_number=1, key="K9",
                                                                                        payload={})])
    agent = agent_for(room, runtime)
    assert agent.cycle().central
    assert (runtime / "robot.db").is_file() and len(list(runtime.glob("robot.db.migrada-*"))) == 1
    state = room.heartbeats[-1]["state"]
    assert state["queue_ok"] is False and "tiene 1 solicitud(es) que el Control Room no conoce" in state["error"]
    assert list(room.c_requests) == [known]
    agent.cycle()
    assert room.heartbeats[-1]["state"]["queue_ok"] is False  # lo sigue diciendo

    (runtime / "robot.db").rename(runtime / "revisada.db")  # una persona la sacó: el aviso se va solo
    agent.cycle()
    assert room.heartbeats[-1]["state"] == {"paused": False, "queue_ok": True}
    assert (runtime / "revisada.db").is_file()


def put_back(runtime: Path, content: bytes) -> Path:
    """La base como estaba al pasar, otra vez en su lugar: el paso se cortó antes de renombrarla o alguien la repuso."""
    for path in runtime.glob("robot.db.migrada-*"):
        path.unlink()
    (runtime / "robot.db").write_bytes(content)
    return runtime / "robot.db"


@pytest.mark.parametrize("tells_db", [True, False], ids=["0.30.0", "anterior"])
def test_si_el_paso_se_corto_antes_de_renombrar_la_base_lo_termina(room: FakeCentralRoom, runtime: Path,
                                                                   tells_db: bool):
    """La cola pasó y la app se cerró antes de renombrar la base: es la misma, y llega justo hasta donde llegaba."""
    room.tells_db = tells_db
    copy = (runtime / "robot.db").read_bytes()
    agent_for(room, runtime).cycle()
    base = put_back(runtime, copy)
    if tells_db:
        room.c_requests.clear()  # el Control Room ya borró esa solicitud por su plazo: la base sigue siendo la que pasó
    assert queue_left_here(ControlRoomClient(room.url, TOKEN), base, QUEUE) is None  # así el robot puede trabajar
    agent_for(room, runtime).cycle()
    assert not base.exists() and len(list(runtime.glob("robot.db.migrada-*"))) == 1
    assert room.heartbeats[-1]["state"]["queue_ok"] is True


@pytest.mark.parametrize("tells_db", [True, False], ids=["0.30.0", "anterior"])
def test_si_la_version_anterior_siguio_con_la_misma_cola_no_se_trabaja(room: FakeCentralRoom, runtime: Path,
                                                                       tells_db: bool):
    """Alguien repuso la base y volvió a la versión anterior, que terminó los ítems. En el Control Room siguen
    Pendiente: guardar esa base como respaldo y trabajar los haría dos veces en el sistema de destino."""
    room.tells_db = tells_db
    copy = (runtime / "robot.db").read_bytes()
    agent_for(room, runtime).cycle()
    base = put_back(runtime, copy)
    old = WorkQueue(base, QUEUE)
    for item in old.items():
        old.update_item(item.item_uid, event="COMPLETADO", actor="robot", status=COMPLETED)
    agent = agent_for(room, runtime)
    assert agent.cycle().central
    state = room.heartbeats[-1]["state"]
    assert state["queue_ok"] is False and "siguió cambiando después de pasar al Control Room" in state["error"]
    assert base.is_file() and list(runtime.glob("robot.db.migrada-*")) == []
    reason = queue_left_here(ControlRoomClient(room.url, TOKEN), base, QUEUE)
    assert reason == state["error"] and "se haría otra vez" in reason


def test_el_aviso_no_pregunta_solicitud_por_solicitud(room: FakeCentralRoom, runtime: Path,
                                                      monkeypatch: pytest.MonkeyPatch):
    """El agente mira en cada ciclo: con cientos de solicitudes, preguntar por cada una demoraría su latido."""
    queue = WorkQueue(runtime / "robot.db", QUEUE)
    for number in range(4):
        queue.add_request(source="archivo", source_name=f"{number}.xlsx", content_sha256=f"otro-{number}",
                          items=[NewItem(row_number=1, key=f"K{number}", payload={})])
    copy = (runtime / "robot.db").read_bytes()
    agent_for(room, runtime).cycle()
    base = put_back(runtime, copy)
    WorkQueue(base, QUEUE).add_request(source="archivo", source_name="nuevo.xlsx", content_sha256="h9", items=[
        NewItem(row_number=1, key="K9", payload={})])
    del room.calls[:]
    client = ControlRoomClient(room.url, TOKEN)
    reason = queue_left_here(client, base, QUEUE)
    assert reason is not None and "tiene 1 solicitud(es) que el Control Room no conoce" in reason
    assert [path for path, *_ in room.calls] == ["queue/state", "queue/requests"]
    monkeypatch.setattr(adopt, "LISTED", 2)  # si no caben todas, pregunta por las que no salieron
    assert queue_left_here(client, base, QUEUE) == reason


def test_si_el_agente_la_renombra_mientras_otro_la_mira_era_la_que_paso(room: FakeCentralRoom, runtime: Path,
                                                                        monkeypatch: pytest.MonkeyPatch):
    """El agente y una ejecución que parte pueden mirar a la vez: la ejecución no se pierde por eso."""
    copy = (runtime / "robot.db").read_bytes()
    agent_for(room, runtime).cycle()
    base = put_back(runtime, copy)

    def renamed(_reader: QueueReader) -> None:
        base.rename(base.with_name("robot.db.migrada-20261230"))
        raise sqlite3.OperationalError("unable to open database file")

    monkeypatch.setattr(QueueReader, "snapshot", renamed)
    assert queue_left_here(ControlRoomClient(room.url, TOKEN), base, QUEUE) is None


def test_una_base_que_no_se_puede_leer_se_dice_y_el_agente_sigue(room: FakeCentralRoom, runtime: Path,
                                                                 monkeypatch: pytest.MonkeyPatch):
    """Con la cola en el Control Room, una base dañada no lo devuelve a mandar la copia. Una que tiene tomada otro
    programa se mira de nuevo en el ciclo siguiente."""
    monkeypatch.setattr(reader, "open_read_only", partial(dbutil.open_read_only, timeout_s=0.1))  # sin esperar 10 s
    copy = (runtime / "robot.db").read_bytes()
    agent_for(room, runtime).cycle()
    base = put_back(runtime, b"esto no es una base" * 100)
    agent = agent_for(room, runtime)
    assert agent.cycle().central
    assert "No se pudo leer la cola que hay en esta máquina" in room.heartbeats[-1]["state"]["error"]
    assert base.read_bytes().startswith(b"esto no es una base")

    base.write_bytes(copy)
    busy = sqlite3.connect(base, isolation_level=None)
    busy.execute("PRAGMA locking_mode = EXCLUSIVE")
    busy.execute("BEGIN EXCLUSIVE")
    assert agent.cycle().central and "is locked" in room.heartbeats[-1]["state"]["error"]
    busy.execute("ROLLBACK")
    busy.close()
    agent.cycle()
    assert room.heartbeats[-1]["state"]["queue_ok"] is True and not base.exists()  # era la que pasó


def test_sin_base_no_pregunta_nada_y_sin_paso_tampoco_estorba(room: FakeCentralRoom, runtime: Path):
    client = ControlRoomClient(room.url, TOKEN)
    assert queue_left_here(client, runtime / "no-esta.db", QUEUE) is None
    assert queue_left_here(client, runtime / "robot.db", QUEUE) is None  # todavía no pasa: lo dice el Control Room
    room.central = True
    WorkQueue(runtime / "vacia.db", QUEUE)  # una base sin solicitudes no trae nada que perder
    assert queue_left_here(client, runtime / "vacia.db", QUEUE) is None


def test_un_respaldo_que_no_se_deja_borrar_no_detiene_al_agente(room: FakeCentralRoom, runtime: Path,
                                                               monkeypatch: pytest.MonkeyPatch):
    old = runtime / "robot.db.migrada-20260101"
    old.write_bytes(b"")
    unlink = Path.unlink

    def in_use(self: Path, missing_ok: bool = False) -> None:
        if self == old:
            raise PermissionError(13, "El proceso no puede obtener acceso al archivo")
        unlink(self, missing_ok=missing_ok)

    monkeypatch.setattr(Path, "unlink", in_use)
    agent = agent_for(room, runtime)
    assert agent.cycle().central and old.exists()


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
