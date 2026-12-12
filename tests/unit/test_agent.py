"""Agente del Control Room contra un Control Room falso que cumple el contrato v1.

Cubre el latido, la sincronización de la cola por marcas de agua (lotes, solo lo nuevo, solicitudes
cambiadas o borradas), las ejecuciones, cada respuesta de error del contrato, los datos que no deben
salir de la máquina y la garantía de que el agente nunca escribe en las bases del robot.
"""

from __future__ import annotations

import dataclasses
import re
import sqlite3
from collections.abc import Iterator
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace

import pytest

from rpa_core.agent import (
    Agent,
    ControlRoomAuthError,
    ControlRoomClient,
    ControlRoomUnavailableError,
    PayloadRejectedError,
    ProcessInfo,
    backoff_delay,
    check_url,
)
from rpa_core.errors import ConfigurationError
from rpa_core.logs import mask
from rpa_core.queue import PENDING, NewItem, QueueReader, WorkQueue
from rpa_core.runs import STEP_SPF, RunReader, RunRegistry
from tests.fake_control_room import TOKEN, FakeControlRoom
from tests.support import PAYLOAD

QUEUE = "Q_Carga_Promociones_(RPA00166)"
HOST = "SRV-RPA01"
PROCESS = ProcessInfo(code="RPA00166", name="Carga Promociones Pangui", queue=QUEUE, version="0.1.0")
ISO = re.compile(r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$")


@pytest.fixture
def room() -> Iterator[FakeControlRoom]:
    with FakeControlRoom() as fake:
        yield fake


@pytest.fixture
def robot(tmp_path: Path, clock) -> SimpleNamespace:
    runtime = tmp_path / "runtime con espacios"
    return SimpleNamespace(
        queue=WorkQueue(runtime / "rpa00166.db", QUEUE, clock=clock),
        runs=RunRegistry(runtime / "control.db", clock=clock, host=HOST, pid=5120),
        clock=clock,
    )


def _agent(robot: SimpleNamespace, room: FakeControlRoom, *, batch: int = 500, token: str = TOKEN,
           sleep=None, manual_review=None) -> Agent:
    client = ControlRoomClient(room.url, token, timeout_s=5)
    return Agent(client, QueueReader(robot.queue.db_path, QUEUE), RunReader(robot.runs.db_path), PROCESS,
                 manual_review=manual_review, batch=batch, clock=robot.clock, sleep=sleep, host=HOST, pid=4321)


def _load(queue: WorkQueue, name: str, rows: int, *, meta: dict | None = None) -> str:
    request = queue.add_request(source="carpeta", source_name=name, content_sha256=name,
                                original_path=f"C:\\RPA\\runtime\\solicitudes\\{name}",
                                items=[NewItem(row, f"SKU{row}", PAYLOAD, action="CREAR")
                                       for row in range(2, 2 + rows)])
    if meta:
        queue.update_request(request.request_id, meta=meta)
    return request.request_id


def _recorder(stop_after: int) -> tuple[list[float], object]:
    delays: list[float] = []

    def sleep(seconds: float) -> bool:
        delays.append(seconds)
        return len(delays) >= stop_after  # True = detener el ciclo

    return delays, sleep


# --- latido ------------------------------------------------------------------------------------------


def test_el_latido_lleva_el_estado_del_robot_con_el_formato_del_contrato(robot, room):
    _load(robot.queue, "a.xlsx", 1)
    run = robot.runs.start("ejecutar", "programado")
    robot.runs.progress(run.run_id, STEP_SPF, done=1, total=3)

    _agent(robot, room).cycle()

    (beat,) = room.heartbeats
    assert set(beat) == {"agent", "process", "state", "sent_at"}
    assert beat["agent"] == {"version": "1.0.0", "host": HOST, "pid": 4321, "started_at": "2026-11-19T12:00:00Z"}
    assert beat["process"] == {"code": "RPA00166", "name": "Carga Promociones Pangui", "queue": QUEUE,
                               "version": "0.1.0"}
    state = beat["state"]
    assert (state["paused"], state["queue_schema"], state["queue_ok"], state["error"]) == (False, 2, True, None)
    assert state["queue_last_hist_id"] == 1 and re.fullmatch(r"[0-9a-f]{64}", state["queue_db_id"])
    assert state["current_run"]["run_id"] == run.run_id
    assert state["current_run"]["progress"] == {"step": "spf", "done": 1, "total": 3}
    assert ISO.match(beat["sent_at"])
    headers = room.calls[0][2]
    assert headers["authorization"] == f"Bearer {TOKEN}" and headers["content-type"].startswith("application/json")


def test_sin_base_de_cola_el_latido_lo_informa_y_no_envia_la_cola(tmp_path, robot, room, clock):
    client = ControlRoomClient(room.url, TOKEN)
    agent = Agent(client, QueueReader(tmp_path / "no" / "rpa00166.db", QUEUE), RunReader(tmp_path / "no" / "c.db"),
                  PROCESS, clock=clock, host=HOST)

    result = agent.cycle()

    state = room.heartbeats[0]["state"]
    assert state["queue_ok"] is False and "no existe todavía" in state["error"]
    assert state["queue_last_hist_id"] is None and state["queue_db_id"] is None
    assert str(tmp_path) not in state["error"]
    assert room.calls_to("queue") == [] and result.queue_ok is False
    assert not (tmp_path / "no").exists()  # ni la cola ni el registro se crean


# --- cola --------------------------------------------------------------------------------------------


def test_la_primera_sincronizacion_envia_todo_en_lotes_encadenados(robot, room):
    first = _load(robot.queue, "a.xlsx", 5)
    second = _load(robot.queue, "b.xlsx", 4)
    robot.queue.update_item(f"{first}:2", event="CODIGO_LEIDO", progress={"codigo": 215001})  # 10 filas de bitácora

    result = _agent(robot, room, batch=4).cycle()

    calls = room.calls_to("queue")
    assert len(calls) == 3
    assert [call["after_hist_id"] for call in calls] == [0, 4, 8]
    assert [call["up_to_hist_id"] for call in calls] == [4, 8, 10]
    assert [len(call["history"]) for call in calls] == [4, 4, 2]
    assert calls[0]["request_ids"] == [first, second] and calls[1]["request_ids"] is None
    assert [request["request_id"] for request in calls[0]["requests"]] == [first, second]
    assert calls[1]["requests"] == [] and calls[2]["requests"] == []
    assert room.queue_hist_id == 10 and len(room.history) == 10 and len(room.items) == 9
    assert room.items[f"{first}:2"]["progress"] == {"codigo": 215001}
    assert (result.queue_batches, result.history_sent, result.requests_sent) == (3, 10, 2)
    assert set(calls[0]) == {"queue", "schema", "after_hist_id", "up_to_hist_id", "requests", "request_ids",
                             "items", "history"}
    assert calls[0]["queue"] == QUEUE and calls[0]["schema"] == 2


def test_despues_solo_envia_lo_nuevo_y_la_lista_de_solicitudes_en_cada_ciclo(robot, room):
    request_id = _load(robot.queue, "a.xlsx", 3)
    agent = _agent(robot, room)
    agent.cycle()
    robot.queue.update_item(f"{request_id}:3", event="REVISION_MANUAL", detail="EX-S09: incierto",
                            progress={"revision_manual": "EX-S09: incierto"})

    agent.cycle()
    agent.cycle()

    calls = room.calls_to("queue")
    assert len(calls) == 3
    assert [row["event"] for row in calls[1]["history"]] == ["REVISION_MANUAL"]
    assert [item["item_uid"] for item in calls[1]["items"]] == [f"{request_id}:3"]
    assert calls[1]["requests"] == [] and calls[1]["request_ids"] == [request_id]
    assert calls[2]["history"] == [] and calls[2]["items"] == [] and calls[2]["request_ids"] == [request_id]


def test_una_solicitud_que_cambia_sin_bitacora_se_vuelve_a_enviar(robot, room):
    request_id = _load(robot.queue, "a.xlsx", 1)
    agent = _agent(robot, room)
    agent.cycle()
    robot.queue.update_request(request_id, status="TERMINADA", meta={"correo_resultado": {"estado": "enviado"}})

    agent.cycle()

    (changed,) = room.calls_to("queue")[1]["requests"]
    assert changed["status"] == "TERMINADA" and changed["meta"]["correo_resultado"] == {"estado": "enviado"}
    assert room.requests[request_id]["status"] == "TERMINADA"


def test_no_salen_rutas_completas_ni_el_usuario_de_windows(robot, room):
    salida = "C:\\Users\\juan.perez\\RPA00166 - Carga Promociones Pangui\\input\\procesados\\a Glosa Pangui.xlsx"
    request_id = _load(robot.queue, "a Glosa Pangui.xlsx", 1, meta={"salida": salida, "avisar_al_terminar": True})
    robot.queue.update_item(f"{request_id}:2", event="ERROR_CARGA", status="No Completado", exception_code="EX-N08",
                            exception_detail="EX-N08: ver C:\\Users\\juan.perez\\evidence\\crear-fila2.png")

    _agent(robot, room).cycle()

    call = room.calls_to("queue")[0]
    (request,) = call["requests"]
    assert request["meta"] == {"salida": "a Glosa Pangui.xlsx", "avisar_al_terminar": True}
    assert "original_path" not in request and "queue" not in request
    assert set(request) == {"request_id", "request_ref", "source", "source_name", "content_sha256", "received_at",
                            "status", "detail", "meta"}
    item = room.items[f"{request_id}:2"]
    assert item["exception_detail"] == "EX-N08: ver C:\\Users\\…\\evidence\\crear-fila2.png"
    assert "juan.perez" not in str(call)


def test_una_solicitud_borrada_a_mano_en_el_robot_se_borra_del_control_room(robot, room):
    keep = _load(robot.queue, "a.xlsx", 1)
    gone = _load(robot.queue, "b.xlsx", 2)
    agent = _agent(robot, room)
    agent.cycle()
    with sqlite3.connect(robot.queue.db_path) as connection:  # como el borrado autorizado con respaldo
        connection.execute("DELETE FROM queue_item WHERE request_id = ?", (gone,))
        connection.execute("DELETE FROM request WHERE request_id = ?", (gone,))

    agent.cycle()

    assert room.calls_to("queue")[1]["request_ids"] == [keep]
    assert list(room.requests) == [keep] and list(room.items) == [f"{keep}:2"]


def test_la_revision_manual_la_decide_el_proceso(robot, room):
    request_id = _load(robot.queue, "a.xlsx", 2)
    robot.queue.update_item(f"{request_id}:3", event="REVISION_MANUAL", progress={"revision_manual": "EX-S10: ajena"})

    def manual_review(item):
        return item["progress"].get("revision_manual") if item["status"] == PENDING else None

    _agent(robot, room, manual_review=manual_review).cycle()

    assert room.items[f"{request_id}:2"]["manual_review"] is None
    assert room.items[f"{request_id}:3"]["manual_review"] == "EX-S10: ajena"


def test_con_409_el_agente_toma_la_marca_del_control_room_y_se_pone_al_dia(robot, room):
    _load(robot.queue, "a.xlsx", 3)
    room.fail_next("queue", 409, {"error": "watermark", "queue_hist_id": 2})

    _agent(robot, room).cycle()

    # 0 (rechazado: «desde 2») → 2 (rechazado de verdad: el Control Room está en 0) → 0 (aceptado)
    assert [call["after_hist_id"] for call in room.calls_to("queue")] == [0, 2, 0]
    assert room.queue_hist_id == 3 and len(room.history) == 3


def test_con_413_el_lote_se_reduce_a_la_mitad(robot, room):
    _load(robot.queue, "a.xlsx", 3)
    room.fail_next("queue", 413)
    agent = _agent(robot, room, batch=8)

    agent.cycle()

    assert agent.batch == 4
    assert room.queue_hist_id == 3


def test_un_control_room_vaciado_recibe_todo_otra_vez(robot, room):
    request_id = _load(robot.queue, "a.xlsx", 2)
    run = robot.runs.start("ejecutar", "programado")
    robot.runs.finish(run.run_id, exit_code=0, exit_label="OK", verdict="OK", summary=None)
    agent = _agent(robot, room)
    agent.cycle()
    room.reset()

    agent.cycle()

    assert room.queue_hist_id == 2 and set(room.items) == {f"{request_id}:2", f"{request_id}:3"}
    assert list(room.requests) == [request_id] and list(room.runs) == [run.run_id]


def _recreate(robot: SimpleNamespace) -> WorkQueue:
    """La base de la cola se borra y el robot la crea de nuevo (una instalación nueva sin copiar ``runtime``)."""
    for path in robot.queue.db_path.parent.glob(f"{robot.queue.db_path.name}*"):
        path.unlink()
    robot.queue = WorkQueue(robot.queue.db_path, QUEUE, clock=robot.clock)
    return robot.queue


def test_con_la_base_recreada_el_control_room_vuelve_a_tener_todos_los_items(robot, room):
    """El caso del 2026-12-11: la copia seguía en la marca de la base vieja y mostraba la solicitud sin ítems."""
    _load(robot.queue, "a.xlsx", 6)
    agent = _agent(robot, room)
    agent.cycle()
    assert room.queue_hist_id == 6
    new = _load(_recreate(robot), "b.xlsx", 3)  # la base nueva llega hasta hist_id 3

    result = agent.cycle()

    assert room.queue_resets == 1
    assert list(room.requests) == [new] and set(room.items) == {f"{new}:2", f"{new}:3", f"{new}:4"}
    assert room.queue_hist_id == result.queue_hist_id == 3
    assert [call["after_hist_id"] for call in room.calls_to("queue")] == [0, 0]


def test_una_base_recreada_que_ya_paso_la_marca_tambien_llega_completa(robot, room):
    """Sin la identidad de la base, el agente enviaría solo lo que pasa de la marca y faltarían ítems."""
    _load(robot.queue, "a.xlsx", 2)
    agent = _agent(robot, room)
    agent.cycle()
    new = _load(_recreate(robot), "b.xlsx", 5)  # hasta hist_id 5: ya pasó la marca (2)

    agent.cycle()

    assert room.queue_resets == 1
    assert set(room.items) == {f"{new}:{row}" for row in range(2, 7)} and room.queue_hist_id == 5


def test_la_base_copiada_a_otra_maquina_sigue_desde_la_marca(robot, room, tmp_path):
    """Una copia de la base es la misma base: el Control Room no reinicia nada y el agente sigue desde la marca."""
    request_id = _load(robot.queue, "a.xlsx", 3)
    _agent(robot, room).cycle()
    copy = tmp_path / "maquina nueva" / "rpa00166.db"
    copy.parent.mkdir()
    with closing(sqlite3.connect(robot.queue.db_path)) as source, closing(sqlite3.connect(copy)) as target:
        source.backup(target)
    robot.queue = WorkQueue(copy, QUEUE, clock=robot.clock)
    robot.queue.update_item(f"{request_id}:2", event="CODIGO_LEIDO", progress={"codigo": 215001})

    _agent(robot, room).cycle()  # el agente de la máquina nueva

    assert room.queue_resets == 0
    assert [call["after_hist_id"] for call in room.calls_to("queue")] == [0, 3]
    assert room.items[f"{request_id}:2"]["progress"] == {"codigo": 215001}


# --- ejecuciones -------------------------------------------------------------------------------------


def test_las_ejecuciones_van_desde_la_marca_sin_repetir_las_confirmadas(robot, room):
    _load(robot.queue, "a.xlsx", 1)
    first = robot.runs.start("ejecutar", "programado")
    robot.runs.finish(first.run_id, exit_code=0, exit_label="OK (código 0)", verdict="OK",
                      summary={"files": [], "processed": {"total": 0, "ok": 0, "negocio": 0, "sistema": 0}})
    robot.clock.advance(minutes=10)
    second = robot.runs.start("ejecutar", "programado")
    agent = _agent(robot, room)

    agent.cycle()
    agent.cycle()  # nada nuevo: no se envía de nuevo la última confirmada
    robot.clock.advance(seconds=30)
    robot.runs.progress(second.run_id, STEP_SPF, done=2, total=5)
    agent.cycle()

    calls = room.calls_to("runs")
    assert len(calls) == 2
    assert [run["run_id"] for run in calls[0]["runs"]] == [first.run_id, second.run_id]
    assert calls[0]["up_to_updated_at"] == "2026-11-19T12:10:00Z"
    assert [run["run_id"] for run in calls[1]["runs"]] == [second.run_id]
    assert room.runs[second.run_id]["progress"] == {"step": "spf", "done": 2, "total": 5}
    assert room.runs[first.run_id]["summary"]["processed"]["total"] == 0
    assert set(calls[0]["runs"][0]) == {"run_id", "command", "origin", "host", "pid", "started_at", "finished_at",
                                        "status", "exit_code", "exit_label", "verdict", "summary", "progress",
                                        "updated_at"}


# --- errores y esperas -------------------------------------------------------------------------------


def test_las_esperas_crecen_hasta_cinco_minutos():
    assert [backoff_delay(failures, 15) for failures in range(0, 8)] == [15, 15, 30, 60, 120, 240, 300, 300]


def test_un_token_rechazado_detiene_el_envio_y_se_reintenta_cada_cinco_minutos(robot, room):
    _load(robot.queue, "a.xlsx", 1)
    delays, sleep = _recorder(stop_after=2)
    agent = _agent(robot, room, token="otro-token-que-no-sirve", sleep=sleep)

    with pytest.raises(ControlRoomAuthError, match="401"):
        agent.cycle()
    agent.run_forever()

    assert delays == [300, 300]
    assert room.calls_to("queue") == []


def test_las_fallas_pasajeras_esperan_cada_vez_mas_y_el_exito_vuelve_al_intervalo(robot, room):
    _load(robot.queue, "a.xlsx", 1)
    for _ in range(3):
        room.fail_next("heartbeat", 503)
    delays, sleep = _recorder(stop_after=4)

    _agent(robot, room, sleep=sleep).run_forever()

    assert delays == [15, 30, 60, 15]
    assert room.queue_hist_id == 1


def test_un_cuerpo_rechazado_se_anota_y_se_espera_al_proximo_ciclo(robot, room, caplog):
    _load(robot.queue, "a.xlsx", 1)
    room.fail_next("queue", 422, {"error": "contrato", "detail": "falta up_to_hist_id"})
    delays, sleep = _recorder(stop_after=2)
    agent = _agent(robot, room, sleep=sleep)

    with caplog.at_level("ERROR"):
        agent.run_forever()

    assert delays == [15, 15]
    assert "falta up_to_hist_id" in caplog.text
    assert room.queue_hist_id == 1  # el ciclo siguiente lo envió bien


def test_un_error_del_servidor_y_una_respuesta_que_no_es_json(robot, room):
    agent = _agent(robot, room)
    room.fail_next("heartbeat", 500)
    with pytest.raises(ControlRoomUnavailableError, match="HTTP 500"):
        agent.cycle()
    room.fail_next("heartbeat", 400)
    with pytest.raises(PayloadRejectedError):
        agent.cycle()


def test_sin_respuesta_es_una_falla_pasajera(robot):
    client = ControlRoomClient("http://127.0.0.1:9", TOKEN, timeout_s=2)  # puerto sin servidor
    with pytest.raises(ControlRoomUnavailableError, match="no responde"):
        client.heartbeat({})


def test_no_sigue_redirecciones_para_no_entregar_el_token_a_otra_direccion(robot, room):
    with FakeControlRoom() as other:
        room.fail_next("heartbeat", 307, {"error": "movido"},
                       headers={"Location": f"{other.url}/api/agent/v1/heartbeat"})
        with pytest.raises(ControlRoomUnavailableError, match="redirección"):
            _agent(robot, room).cycle()
        assert other.calls == []


# --- dirección, token y solo lectura -----------------------------------------------------------------


@pytest.mark.parametrize("url", ["https://controlroom.empresa.cl:8443", "https://10.0.0.5/cr/", "http://127.0.0.1:8800",
                                 "http://localhost:8800", "http://[::1]:8800"])
def test_direcciones_aceptadas(url):
    assert check_url(url) == url.rstrip("/")


@pytest.mark.parametrize("url", ["http://controlroom.empresa.cl:8800", "http://10.0.0.5", "ftp://x", "",
                                 "servidor:8800", "https://cr.empresa.cl/?a=1"])
def test_direcciones_rechazadas(url):
    with pytest.raises(ConfigurationError):
        check_url(url)


def test_el_token_es_obligatorio_y_nunca_llega_a_un_log(room):
    with pytest.raises(ConfigurationError):
        ControlRoomClient(room.url, "  ")
    ControlRoomClient(room.url, TOKEN)
    assert mask(f"Authorization: Bearer {TOKEN}") == "Authorization: Bearer ***"


def test_el_agente_nunca_escribe_en_las_bases_del_robot(robot, room):
    request_id = _load(robot.queue, "a.xlsx", 3)
    robot.queue.update_item(f"{request_id}:2", event="CODIGO_LEIDO", progress={"codigo": 1})
    run = robot.runs.start("ejecutar", "programado")
    files = [robot.queue.db_path, robot.runs.db_path]
    before = {path: _contents(path) for path in files}
    agent = _agent(robot, room, batch=2)

    for _ in range(3):
        agent.cycle()

    assert {path: _contents(path) for path in files} == before
    assert robot.runs.current().run_id == run.run_id and len(robot.queue.items()) == 3


def _contents(path: Path) -> tuple[bytes, bytes]:
    """La base y su WAL. Al leer, SQLite puede crear un WAL vacío: no tiene datos, cuenta como sin WAL."""
    wal = Path(f"{path}-wal")
    return path.read_bytes(), wal.read_bytes() if wal.exists() else b""


def test_el_latido_lleva_los_textos_del_proceso_si_los_tiene(robot: SimpleNamespace, room: FakeControlRoom):
    """Lo que solo sabe el proceso (contrato, «Textos del robot»): el Control Room no tiene nada escrito de él."""
    texts = {"steps": {"spf": "Trabajando en el SPF"}, "review": "Revíselo en el SPF antes de decidir."}
    client = ControlRoomClient(room.url, TOKEN, timeout_s=5)
    agent = Agent(client, QueueReader(robot.queue.db_path, QUEUE), RunReader(robot.runs.db_path),
                  dataclasses.replace(PROCESS, texts=texts), clock=robot.clock, host=HOST, pid=4321)
    agent.cycle()
    (beat,) = room.heartbeats
    assert beat["process"]["texts"] == texts
