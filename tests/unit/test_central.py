"""La cola en el Control Room desde el robot: buzón, cola, ejecuciones, registro técnico y el paso de la cola."""

from __future__ import annotations

import logging
from collections.abc import Iterator
from pathlib import Path

import pytest

from rpa_core.agent import ControlRoomClient, ControlRoomUnavailableError
from rpa_core.central import (
    CentralRuns,
    ControlRoomLogHandler,
    ControlRoomQueue,
    Outbox,
    QueuedWriteError,
    RobotPausedError,
    RunBusyError,
)
from rpa_core.central import queue as central_queue
from rpa_core.queue import COMPLETED, PENDING, WORKING, DuplicateRequestError, NewItem, StaleItemError
from tests.fake_central import FakeCentralRoom
from tests.fake_control_room import TOKEN


@pytest.fixture
def room() -> Iterator[FakeCentralRoom]:
    with FakeCentralRoom() as fake:
        yield fake


@pytest.fixture
def outbox(room: FakeCentralRoom, tmp_path: Path) -> Outbox:
    return Outbox(tmp_path / "buzon.db", ControlRoomClient(room.url, TOKEN), sleep=lambda _: None)


def queue_of(outbox: Outbox, run_id: str | None = None) -> ControlRoomQueue:
    return ControlRoomQueue(outbox.client, "Q_PRUEBA", outbox=outbox, actor="ROBOT", run_id=run_id)


def items(count: int = 2) -> list[NewItem]:
    return [NewItem(row_number=row, key=f"K{row}", payload={"fila": row}) for row in range(1, count + 1)]


# --- La cola, con las mismas funciones de WorkQueue ------------------------------------------------------------------

def test_la_cola_del_control_room_hace_lo_mismo_que_la_local(outbox: Outbox, room: FakeCentralRoom):
    queue = queue_of(outbox)
    request = queue.add_request(source="archivo", source_name="a.xlsx", content_sha256="h1", items=items(3))
    assert request.request_ref.startswith("R-") and request.queue == "Q_PRUEBA"
    with pytest.raises(DuplicateRequestError) as duplicated:
        queue.add_request(source="archivo", source_name="a.xlsx", content_sha256="h1", items=[], reject_duplicate=True)
    assert duplicated.value.existing.request_id == request.request_id
    uid = f"{request.request_id}:1"
    queue.update_item(uid, event="PASO", progress={"etapa": "uno"})
    with pytest.raises(StaleItemError):
        queue.update_item(uid, event="PASO", progress={"etapa": "dos"}, expect_progress={"etapa": "cero"})
    done = queue.update_item(uid, event="FIN", status=COMPLETED, expect_progress={"etapa": "uno"},
                             progress={"etapa": None, "codigo": 7})
    assert (done.status, done.progress) == (COMPLETED, {"codigo": 7})
    changed = queue.update_items([f"{request.request_id}:1", f"{request.request_id}:2"], event="X", status=PENDING,
                                 only_statuses=(PENDING,), progress=lambda one: {"cual": one[-1]})
    assert [item.item_uid for item in changed] == [f"{request.request_id}:2"] and changed[0].progress == {"cual": "2"}
    assert queue.counts(request_id=request.request_id) == {PENDING: 2, WORKING: 0, COMPLETED: 1, "No Completado": 0}
    assert [row["event"] for row in queue.history(uid)] == ["CREADO", "PASO", "FIN"]
    assert queue.request_by_ref(request.request_ref).request_id == request.request_id
    assert [found.request_id for found in queue.find_requests_by_hash("h1")] == [request.request_id]
    assert queue.item("R-no-existe:1") is None


def test_una_carga_grande_va_en_partes(outbox: Outbox, room: FakeCentralRoom, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(central_queue, "LOAD_ITEMS", 2)
    request = queue_of(outbox).add_request(source="archivo", source_name="b.xlsx", content_sha256="h2",
                                           items=items(5))
    assert len([uid for uid in room.c_items if uid.startswith(request.request_id)]) == 5
    assert room.c_requests[request.request_id]["loading"] is False
    assert len(room.calls_to(f"queue/requests/{request.request_id}/items")) == 2


def test_tomar_presta_cada_item_una_vez_y_respeta_la_pausa(outbox: Outbox, room: FakeCentralRoom):
    runs = CentralRuns(outbox, host="SRV-A")
    run_id = runs.start("ejecutar", "manual")
    queue = queue_of(outbox, run_id)
    queue.add_request(source="archivo", source_name="c.xlsx", content_sha256="h3", items=items(2))
    first, second = queue.take_next(), queue.take_next()
    assert first.item_uid != second.item_uid and first.status == WORKING and first.lease["run_id"] == run_id
    assert queue.take_next() is None
    back = queue.give_back(first.item_uid)
    assert (back.status, back.attempts) == (PENDING, 0)
    room.paused = {"since": "2026-12-18T11:00:00Z", "by": "ana", "reason": "mantención"}
    with pytest.raises(RobotPausedError) as paused:
        queue.take_next()
    assert paused.value.pause["by"] == "ana"
    runs.finish(exit_code=0, exit_label="OK", verdict="OK", summary={})


# --- El buzón ---------------------------------------------------------------------------------------------------------

def test_con_el_control_room_caido_los_cambios_esperan_en_el_buzon_y_salen_en_orden(outbox: Outbox,
                                                                                      room: FakeCentralRoom):
    queue = queue_of(outbox)
    request = queue.add_request(source="archivo", source_name="d.xlsx", content_sha256="h4", items=items(1))
    uid = f"{request.request_id}:1"
    room.down = True
    with pytest.raises(QueuedWriteError):
        queue.update_item(uid, event="PASO", progress={"paso": 1})
    with pytest.raises(QueuedWriteError):  # lo nuevo espera detrás, aunque el Control Room vuelva entre medio
        queue.update_item(uid, event="FIN", status=COMPLETED)
    assert outbox.pending() == 2
    with pytest.raises(ControlRoomUnavailableError):  # leer con cambios pendientes: no se sabe si está al día
        queue.item(uid)
    room.down = False
    assert outbox.flush() == 2 and outbox.pending() == 0
    assert room.events(uid) == ["CREADO", "PASO", "FIN"] and room.c_items[uid]["status"] == COMPLETED


def test_si_se_corta_despues_de_guardar_el_reenvio_no_lo_aplica_dos_veces(room: FakeCentralRoom, tmp_path: Path):
    outbox = Outbox(tmp_path / "buzon.db", ControlRoomClient(room.url, TOKEN), retry_delays_s=())
    queue = queue_of(outbox)
    request = queue.add_request(source="archivo", source_name="e.xlsx", content_sha256="h5", items=items(1))
    uid = f"{request.request_id}:1"
    room.commit_then_fail = 1  # guarda y responde 503: el robot no sabe si llegó
    with pytest.raises(QueuedWriteError):
        queue.update_item(uid, event="PRMCODE", progress={"prmcode": "PRM-1"})
    assert outbox.flush() == 1
    assert room.events(uid).count("PRMCODE") == 1  # la misma clave: se aplicó una sola vez


def test_un_corte_breve_se_resuelve_con_los_reintentos_rapidos(outbox: Outbox, room: FakeCentralRoom):
    queue = queue_of(outbox)
    request = queue.add_request(source="archivo", source_name="e2.xlsx", content_sha256="h52", items=items(1))
    uid = f"{request.request_id}:1"
    room.commit_then_fail = 1  # guardó y se cortó; el reintento con la misma clave trae la respuesta guardada
    done = queue.update_item(uid, event="PRMCODE", progress={"prmcode": "PRM-2"})
    assert done.progress == {"prmcode": "PRM-2"} and outbox.pending() == 0
    assert room.events(uid).count("PRMCODE") == 1


def test_un_envio_que_el_control_room_ya_no_acepta_queda_como_rechazado(outbox: Outbox, room: FakeCentralRoom):
    queue = queue_of(outbox)
    request = queue.add_request(source="archivo", source_name="f.xlsx", content_sha256="h6", items=items(1))
    uid = f"{request.request_id}:1"
    room.down = True
    with pytest.raises(QueuedWriteError):
        queue.update_item(uid, event="PASO", expect_progress={"etapa": None}, progress={"etapa": "x"})
    room.down = False
    room.c_items[uid]["progress"] = {"etapa": "otra"}  # alguien lo cambió mientras tanto
    assert outbox.flush() == 1 and outbox.pending() == 0
    (rejected,) = outbox.rejected()
    assert rejected["error"].startswith("item_cambiado")


def test_las_claves_fijas_de_un_comando_no_lo_aplican_dos_veces(outbox: Outbox, room: FakeCentralRoom):
    loader = queue_of(outbox)
    request = loader.add_request(source="archivo", source_name="g.xlsx", content_sha256="h7", items=items(1))
    uid = f"{request.request_id}:1"
    for _ in range(2):  # el mismo comando entregado dos veces
        queue = queue_of(outbox)
        queue.key_seed = "c0123456789abcdef"
        queue.update_items([uid], event="CAMBIO_DE_ESTADO", status=COMPLETED, actor="CONTROL_ROOM:ana")
    assert room.events(uid).count("CAMBIO_DE_ESTADO") == 1


# --- Ejecuciones y registro técnico ---------------------------------------------------------------------------------

def test_una_ejecucion_a_la_vez_y_el_cierre_pasa_por_el_buzon(outbox: Outbox, room: FakeCentralRoom):
    first = CentralRuns(outbox, host="SRV-A", heartbeat_s=3600)
    run_id = first.start("ejecutar", "manual")
    with pytest.raises(RunBusyError) as busy:
        CentralRuns(outbox, host="SRV-B", heartbeat_s=3600).start("ejecutar", "manual")
    assert busy.value.run["run_id"] == run_id
    first.progress("trabajo", done=1, total=3)
    assert room.c_runs[run_id]["progress"] == {"step": "trabajo", "done": 1, "total": 3}
    room.end_run(run_id)  # el Control Room la dio por terminada (por ejemplo, se calló)
    first.progress("trabajo", done=2)
    assert first.ended.is_set()
    room.down = True
    first.finish(exit_code=0, exit_label="OK", verdict="OK", summary={"processed": {"total": 2}})
    assert outbox.pending() == 1
    room.down = False
    outbox.flush()
    assert room.c_runs[run_id]["exit_code"] == 0


def test_el_registro_tecnico_llega_con_su_ejecucion_y_espera_si_el_control_room_no_responde(room: FakeCentralRoom):
    handler = ControlRoomLogHandler(ControlRoomClient(room.url, TOKEN), "ejecutar", every_s=3600)
    logger = logging.getLogger("rpa_prueba.registro")
    logger.setLevel(logging.INFO)
    logger.addHandler(handler)
    try:
        handler.set_run("run-1")
        room.down = True
        logger.info("Fila 1 lista")
        assert handler.send() is False and room.logs == {}
        room.down = False
        handler.set_run(None)
        logger.warning("Sin ejecución")
        handler.send()
    finally:
        logger.removeHandler(handler)
        handler.close()
    batches = list(room.logs.values())
    assert [(batch["run_id"], [line["msg"] for line in batch["lines"]]) for batch in batches] == [
        ("run-1", ["Fila 1 lista"]), (None, ["Sin ejecución"])]
    assert batches[0]["lines"][0]["level"] == "INFO" and batches[0]["lines"][0]["ts"].endswith("Z")


def test_dos_envios_a_la_vez_no_mandan_el_mismo_lote_dos_veces(room: FakeCentralRoom):
    import threading

    handler = ControlRoomLogHandler(ControlRoomClient(room.url, TOKEN), "agente", every_s=3600)
    logger = logging.getLogger("rpa_prueba.doble")
    logger.setLevel(logging.INFO)
    logger.addHandler(handler)
    try:
        logger.info("Una sola vez")
        threads = [threading.Thread(target=handler.send) for _ in range(4)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
    finally:
        logger.removeHandler(handler)
        handler.close()
    assert [line["msg"] for batch in room.logs.values() for line in batch["lines"]] == ["Una sola vez"]


def test_con_el_control_room_caido_una_carga_en_partes_queda_entera_en_el_buzon(outbox: Outbox, room: FakeCentralRoom,
                                                                                monkeypatch: pytest.MonkeyPatch):
    """El proceso fija el identificador de la solicitud: sabe sus ítems aunque la carga quede en el buzón."""
    monkeypatch.setattr(central_queue, "LOAD_ITEMS", 2)
    queue = queue_of(outbox)
    room.down = True
    with pytest.raises(QueuedWriteError):
        queue.add_request(source="archivo", source_name="e.xlsx", content_sha256="h5", items=items(5),
                          request_id="Rfijo0001")
    assert outbox.pending() == 4  # la solicitud, dos partes más y la confirmación
    with pytest.raises(QueuedWriteError):  # los cambios de sus ítems también esperan, detrás
        queue.update_items([f"Rfijo0001:{row}" for row in range(1, 6)], event="FIN", status=COMPLETED,
                           full_data=lambda uid: {"fila": uid.rsplit(":", 1)[1]})
    room.down = False
    assert outbox.flush() == 5 and outbox.rejected() == []
    assert room.c_requests["Rfijo0001"]["loading"] is False
    assert [room.c_items[f"Rfijo0001:{row}"]["status"] for row in range(1, 6)] == [COMPLETED] * 5
    assert room.c_items["Rfijo0001:3"]["full_data"] == {"fila": "3"}
    with pytest.raises(Exception, match="inválido"):
        queue.add_request(source="archivo", source_name="f.xlsx", content_sha256="h6", items=[], request_id="mal id")


def test_un_cambio_de_muchos_items_en_partes_no_pierde_ninguna(room: FakeCentralRoom, tmp_path: Path,
                                                               monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(central_queue, "CHANGES_MAX", 2)
    outbox = Outbox(tmp_path / "buzon.db", ControlRoomClient(room.url, TOKEN), retry_delays_s=())
    queue = queue_of(outbox)
    request = queue.add_request(source="archivo", source_name="g.xlsx", content_sha256="h7", items=items(5))
    uids = [f"{request.request_id}:{row}" for row in range(1, 6)]
    changed = queue.update_items(uids, event="PASO", personal=lambda uid: {"Teléfono": f"+56 9 0000 000{uid[-1]}"},
                                 detail=lambda uid: f"Fila {uid[-1]}")
    assert len(changed) == 5 and room.c_items[uids[4]]["personal"] == {"Teléfono": "+56 9 0000 0005"}
    assert room.c_history[-1]["detail"] == "Fila 5"
    room.commit_then_fail = 1  # la primera parte llega pero no se sabe: queda en el buzón, y la siguiente la entrega
    with pytest.raises(QueuedWriteError):  # la respuesta de la primera no se conoce: el proceso no sabe cuáles cambió
        queue.update_items(uids, event="FIN", status=COMPLETED)
    assert outbox.pending() == 0 and outbox.rejected() == []
    assert [room.events(uid).count("FIN") for uid in uids] == [1] * 5  # ninguno dos veces


def test_un_cambio_pesado_se_parte_por_tamano(outbox: Outbox, room: FakeCentralRoom, monkeypatch: pytest.MonkeyPatch):
    """El Control Room acepta hasta 5 MB por pedido: los datos completos de muchos ítems van en varias partes."""
    monkeypatch.setattr(central_queue, "LOAD_BYTES", 3000)
    queue = queue_of(outbox)
    request = queue.add_request(source="archivo", source_name="h.xlsx", content_sha256="h8", items=items(4))
    uids = [f"{request.request_id}:{row}" for row in range(1, 5)]
    changed = queue.update_items(uids, event="DATOS", full_data=lambda uid: {"texto": "x" * 1000, "uid": uid})
    assert len(changed) == 4 and len(room.calls_to("queue/items/change")) >= 2
    assert room.c_items[uids[3]]["full_data"]["uid"] == uids[3]


def test_tomar_entre_los_items_que_elige_el_proceso(outbox: Outbox, room: FakeCentralRoom):
    runs = CentralRuns(outbox, host="SRV-A")
    queue = queue_of(outbox, runs.start("ejecutar", "manual"))
    request = queue.add_request(source="archivo", source_name="i.xlsx", content_sha256="h9", items=items(3))
    third = f"{request.request_id}:3"
    room.c_items[third]["manual_review"] = "EX-S09: revisar en el SPF"
    assert queue.take_next(item_uids=[third]) is None  # espera revisión: solo si se pide esa fila
    taken = queue.take_next(item_uids=[third], skip_manual_review=False)
    assert taken.item_uid == third and taken.lease["run_id"] == queue.run_id
    assert queue.take_next(item_uids=[third], skip_manual_review=False) is None  # ya está tomado
    assert [item.key for item in queue.items(key="K2")] == ["K2"]
    runs.finish(exit_code=0, exit_label="OK", verdict="OK", summary={})


def test_lo_que_la_ejecucion_escribe_en_la_consola_llega_a_su_registro(room: FakeCentralRoom,
                                                                       capsys: pytest.CaptureFixture[str]):
    """El paso a paso que el proceso muestra con print también queda en el Control Room, sin secretos."""
    from rpa_core.logs import register_secret

    handler = ControlRoomLogHandler(ControlRoomClient(room.url, TOKEN), "ejecutar", every_s=3600)
    register_secret("clave-de-prueba-123")
    print("antes de la ejecución")  # sin ejecución, la consola no va al registro
    handler.set_run("corrida-1")
    print("Solicitud R-20261218-0001 cargada con 3 ítems")
    print("  fila 1: Completado\n  fila 2: No Completado (EX-N01)")
    print("token clave-de-prueba-123", end="")  # a medio escribir: entra al terminar
    handler.set_run(None)
    print("después")
    handler.close()
    assert capsys.readouterr().out.splitlines()[1] == "Solicitud R-20261218-0001 cargada con 3 ítems"  # igual que antes
    lines = [line for batch in room.logs.values() for line in batch["lines"]]
    console = [line["msg"] for line in lines if line["logger"] == "consola"]
    assert console == ["Solicitud R-20261218-0001 cargada con 3 ítems", "  fila 1: Completado",
                       "  fila 2: No Completado (EX-N01)", "token ***"]
    assert {batch["run_id"] for batch in room.logs.values()} == {"corrida-1"}
    assert all(line["level"] == "INFO" for line in lines)


def test_sin_consola_las_lineas_igual_van_al_registro(room: FakeCentralRoom, monkeypatch: pytest.MonkeyPatch):
    import sys

    monkeypatch.setattr(sys, "stdout", None)  # pythonw: sin consola
    handler = ControlRoomLogHandler(ControlRoomClient(room.url, TOKEN), "ejecutar", every_s=3600)
    handler.set_run("corrida-2")
    print("trabajando")
    handler.set_run(None)
    handler.close()
    assert sys.stdout is None
    assert [line["msg"] for batch in room.logs.values() for line in batch["lines"]] == ["trabajando"]
