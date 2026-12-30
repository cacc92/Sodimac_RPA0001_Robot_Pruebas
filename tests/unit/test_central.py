"""La cola en el Control Room desde el robot: buzón, cola, ejecuciones, registro técnico y el paso de la cola."""

from __future__ import annotations

import http.client
import logging
import sqlite3
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import closing, nullcontext
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from rpa_core.agent import ControlRoomAuthError, ControlRoomClient, ControlRoomUnavailableError
from rpa_core.central import (
    CentralRuns,
    ControlRoomLogHandler,
    ControlRoomQueue,
    Outbox,
    QueuedWriteError,
    RobotPausedError,
    RunBusyError,
    SentLaterError,
)
from rpa_core.central import outbox as central_outbox
from rpa_core.central import queue as central_queue
from rpa_core.queue import (
    COMPLETED,
    PENDING,
    WORKING,
    ClosedItemError,
    DuplicateRequestError,
    NewItem,
    StaleItemError,
)
from tests.fake_central import FakeCentralRoom
from tests.fake_control_room import TOKEN


@pytest.fixture
def room() -> Iterator[FakeCentralRoom]:
    with FakeCentralRoom() as fake:
        yield fake


@pytest.fixture
def outbox(room: FakeCentralRoom, tmp_path: Path) -> Outbox:
    return Outbox(tmp_path / "buzon.db", ControlRoomClient(room.url, TOKEN), sleep=lambda _: None)


@pytest.fixture
def alone(monkeypatch: pytest.MonkeyPatch) -> None:
    """Sin el hilo que entrega el buzón: la prueba decide cuándo sale cada cosa."""
    monkeypatch.setattr(Outbox, "_hand_over", lambda self: None)


def eventually(check: Callable[[], object], seconds: float = 5.0) -> None:
    """Espera a que ocurra lo que hace otro hilo."""
    limit = time.monotonic() + seconds
    while not check():
        assert time.monotonic() < limit, "no ocurrió a tiempo"
        time.sleep(0.005)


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


def test_una_condicion_que_vale_para_todos_los_cambios_a_un_item(outbox: Outbox, room: FakeCentralRoom):
    """Con el robot en dos máquinas: lo que una avisa de un caso vale mientras el caso siga siendo suyo."""
    queue = queue_of(outbox)
    request = queue.add_request(source="archivo", source_name="a.xlsx", content_sha256="h1", items=items(2))
    uid, other = f"{request.request_id}:1", f"{request.request_id}:2"
    queue.update_item(uid, event="EN_MAQUINA", progress={"equipo": "SRV-A"})
    mine = queue.only_if({"equipo": "SRV-A"})
    assert mine.update_item(uid, event="PASO", progress={"etapa": "uno"}, expect_progress={"etapa": None}).progress == {
        "equipo": "SRV-A", "etapa": "uno"}
    with pytest.raises(StaleItemError):
        mine.update_item(other, event="PASO")
    with pytest.raises(StaleItemError):  # se suma a la condición del cambio, no la reemplaza
        mine.update_item(uid, event="PASO", expect_progress={"etapa": "otra"})
    with pytest.raises(SentLaterError):
        mine.without_waiting().update_items([uid], event="FIN", status=COMPLETED, progress={"equipo": None})
    eventually(lambda: outbox.pending() == 0)
    with pytest.raises(StaleItemError):  # ya no es suyo
        mine.update_items([uid], event="TARDE")
    assert mine.update_items([uid], event="TARDE", only_statuses=(PENDING,)) == []  # ni se mira: ya terminó
    assert queue.update_item(uid, event="NOTA").status == COMPLETED  # la cola de siempre no cambió
    assert room.events(uid) == ["CREADO", "EN_MAQUINA", "PASO", "FIN", "NOTA"] and room.events(other) == ["CREADO"]


@pytest.mark.parametrize("durable", [True, False])
def test_una_marca_antes_de_un_clic_vale_solo_si_el_item_sigue_abierto(outbox: Outbox, room: FakeCentralRoom,
                                                                       durable: bool):
    """Con el robot en dos máquinas, una persona puede cerrar el ítem mientras la otra lo trabaja."""
    queue = queue_of(outbox)
    request = queue.add_request(source="archivo", source_name="a.xlsx", content_sha256="h1", items=items(1))
    uid, open_ones = f"{request.request_id}:1", (PENDING, WORKING)
    marked = queue.update_item(uid, event="MARCA", progress={"etapa": "uno"}, only_statuses=open_ones, durable=durable)
    assert marked.progress == {"etapa": "uno"}
    queue.update_item(uid, event="CERRADO", status=COMPLETED)
    with pytest.raises(ClosedItemError):
        queue.update_item(uid, event="MARCA", progress={"etapa": "dos"}, only_statuses=open_ones, durable=durable)
    assert room.events(uid) == ["CREADO", "MARCA", "CERRADO"] and room.c_items[uid]["progress"] == {"etapa": "uno"}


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

def test_con_el_control_room_caido_los_cambios_esperan_en_el_buzon_y_salen_en_orden(outbox: Outbox, alone: None,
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


def test_si_se_corta_despues_de_guardar_el_reenvio_no_lo_aplica_dos_veces(room: FakeCentralRoom, tmp_path: Path,
                                                                          alone: None):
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


def test_un_envio_que_el_control_room_ya_no_acepta_queda_como_rechazado(outbox: Outbox, alone: None,
                                                                        room: FakeCentralRoom):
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


# --- Avisar sin esperar ---------------------------------------------------------------------------------------------

class Hung:
    """Un Control Room colgado: recibe la conexión y no contesta (hasta ``answer``)."""

    def __init__(self, outbox: Outbox, monkeypatch: pytest.MonkeyPatch) -> None:
        self.answers = threading.Event()
        self.asked = 0
        real = outbox.client.call

        def call(*args: Any, **kwargs: Any) -> Any:
            self.asked += 1
            if not self.answers.wait(20):
                raise ControlRoomUnavailableError("El Control Room no responde (prueba)")
            return real(*args, **kwargs)

        monkeypatch.setattr(outbox.client, "call", call)


def loaded(outbox: Outbox, count: int = 1, *, running: bool = False) -> tuple[ControlRoomQueue, list[str]]:
    run_id = CentralRuns(outbox, host="SRV-A", heartbeat_s=3600).start("ejecutar", "manual") if running else None
    queue = queue_of(outbox, run_id)
    request = queue.add_request(source="archivo", source_name="i.xlsx", content_sha256="h9", items=items(count))
    return queue, [f"{request.request_id}:{row}" for row in range(1, count + 1)]


def test_un_aviso_no_espera_al_control_room_y_sale_en_orden(outbox: Outbox, room: FakeCentralRoom,
                                                            monkeypatch: pytest.MonkeyPatch):
    queue, (uid,) = loaded(outbox)
    hung = Hung(outbox, monkeypatch)
    started = time.monotonic()
    for step in range(5):
        with pytest.raises(SentLaterError):  # no es una falla: nadie espera su respuesta
            queue.without_waiting().update_item(uid, event=f"PASO_{step}", progress={"paso": step})
    assert time.monotonic() - started < 2 and room.events(uid) == ["CREADO"]
    hung.answers.set()
    eventually(lambda: outbox.pending() == 0)
    assert room.events(uid) == ["CREADO", "PASO_0", "PASO_1", "PASO_2", "PASO_3", "PASO_4"]
    assert queue.item(uid).progress == {"paso": 4}  # leer por la cola de siempre sigue esperando y está al día


def test_si_el_control_room_vuelve_el_buzon_sale_solo(room: FakeCentralRoom, tmp_path: Path,
                                                       caplog: pytest.LogCaptureFixture):
    outbox = Outbox(tmp_path / "buzon.db", ControlRoomClient(room.url, TOKEN), sender_delays_s=(0.02,))
    queue, uids = loaded(outbox, 3)
    room.down = True
    with caplog.at_level(logging.INFO, logger="rpa_core.central.outbox"):
        with pytest.raises(SentLaterError):  # varias partes: quedan todas
            queue.without_waiting().update_items(uids, event="ENVIADO", status=COMPLETED)
        eventually(lambda: "no recibe los avisos" in caplog.text)
        with pytest.raises(SentLaterError):
            queue.without_waiting().add_event(uids[0], "NOTA")
        assert outbox.pending() == 2 and outbox.waited == 2
        room.down = False
        eventually(lambda: outbox.pending() == 0 and "volvió a responder" in caplog.text)
    assert caplog.text.count("no recibe los avisos") == 1  # se dice una vez, no por cada aviso
    assert room.events(uids[0]) == ["CREADO", "ENVIADO", "NOTA"] and outbox.rejected() == []


def test_al_cerrar_entrega_lo_ultimo_sin_esperar_a_un_control_room_callado(outbox: Outbox, room: FakeCentralRoom,
                                                                            alone: None):
    queue, (uid,) = loaded(outbox)
    with pytest.raises(SentLaterError):  # el último aviso, y el proceso termina antes de que el otro hilo lo entregue
        queue.without_waiting().update_item(uid, event="ULTIMO")
    assert outbox.pending() == 1
    outbox.close()
    assert outbox.pending() == 0 and room.events(uid) == ["CREADO", "ULTIMO"]

    room.down = True
    with pytest.raises(QueuedWriteError):
        queue.update_item(uid, event="CAIDO")
    asked = len(room.calls)
    outbox.close()
    assert len(room.calls) == asked and outbox.pending() == 1  # sale en la próxima ejecución


def test_una_falla_justo_al_final_no_deja_el_cierre_para_la_proxima_ejecucion(outbox: Outbox, room: FakeCentralRoom,
                                                                               alone: None):
    """Después del cierre el proceso termina: si quedara en el buzón, el Control Room la vería «ejecutando» y a los 15
    minutos la daría por cortada."""
    queue, (uid,) = loaded(outbox)
    runs = CentralRuns(outbox, host="SRV-A", heartbeat_s=3600)
    run_id = runs.start("ejecutar", "manual")
    with pytest.raises(SentLaterError):
        queue.without_waiting().update_item(uid, event="ULTIMO")
    room.fail_next("queue/items/change", 503, {"error": "caido"})
    outbox.flush()  # el otro hilo justo encontró al Control Room fallando
    assert outbox.pending() == 1 and outbox.waited == 1
    room.fail_next("queue/items/change", 503, {"error": "caido"})  # y vuelve a fallar una vez más al cerrar
    runs.finish(exit_code=0, exit_label="OK", verdict="OK", summary=None)
    assert room.c_runs[run_id]["status"] == "TERMINADA" and outbox.pending() == 0
    assert room.events(uid) == ["CREADO", "ULTIMO"]


def test_con_el_token_cambiado_lo_que_ya_ocurrio_queda_en_el_buzon_entero(outbox: Outbox, room: FakeCentralRoom,
                                                                           monkeypatch: pytest.MonkeyPatch,
                                                                           alone: None):
    monkeypatch.setattr(central_queue, "LOAD_ITEMS", 2)  # una carga en tres partes
    queue, token = queue_of(outbox), room.token
    room.token = "otro"
    with pytest.raises(QueuedWriteError, match="no aceptó al robot"):
        queue.add_request(source="archivo", source_name="k.xlsx", content_sha256="h11", items=items(5),
                          request_id="Rtoken")
    with pytest.raises(ControlRoomAuthError):  # y se sabe por qué: esperar no sirve
        queue.counts()
    room.token = token
    outbox.flush()
    assert outbox.rejected() == [] and not room.c_requests["Rtoken"]["loading"]
    assert len([uid for uid in room.c_items if uid.startswith("Rtoken:")]) == 5


def test_con_el_archivo_del_buzon_tomado_no_se_pierde_ningun_aviso(outbox: Outbox, room: FakeCentralRoom):
    """Un antivirus o un respaldo puede tener tomado el archivo un momento, justo entre un envío y su marca."""
    queue, (uid,) = loaded(outbox)
    with closing(sqlite3.connect(outbox.path, isolation_level=None)) as other:
        other.execute("BEGIN IMMEDIATE")
        started = time.monotonic()
        for step in range(2):
            with pytest.raises(SentLaterError):  # nada más: el trabajo no se entera
                queue.without_waiting().update_item(uid, event=f"PASO_{step}")
        assert time.monotonic() - started < 8 and outbox.pending() >= 1
        other.execute("ROLLBACK")
    queue.update_item(uid, event="PASO_2")  # el que sigue sale detrás
    assert room.events(uid) == ["CREADO", "PASO_0", "PASO_1", "PASO_2"] and outbox.pending() == 0


def test_si_no_responde_dice_si_el_cambio_quedo_en_el_archivo_o_solo_en_memoria(outbox: Outbox, room: FakeCentralRoom,
                                                                                 alone: None):
    """Una marca antes de un clic que no se puede repetir solo sirve si queda en disco."""
    queue, (uid,) = loaded(outbox)
    room.down = True
    with pytest.raises(QueuedWriteError) as saved:
        queue.update_item(uid, event="UNO")
    assert saved.value.filed
    with closing(sqlite3.connect(outbox.path, isolation_level=None)) as other:
        other.execute("BEGIN IMMEDIATE")
        with pytest.raises(QueuedWriteError) as lost:
            queue.update_item(uid, event="DOS")
        other.execute("ROLLBACK")
    assert not lost.value.filed


def test_un_envio_entregado_que_no_se_pudo_borrar_no_sale_de_nuevo(outbox: Outbox, room: FakeCentralRoom, alone: None,
                                                                    monkeypatch: pytest.MonkeyPatch):
    queue, (uid,) = loaded(outbox)
    with pytest.raises(SentLaterError):
        queue.without_waiting().update_item(uid, event="PASO")
    real = Outbox._transaction

    def full(self: Outbox) -> Any:
        raise sqlite3.OperationalError("database or disk is full")

    monkeypatch.setattr(Outbox, "_transaction", full)
    outbox.flush()
    outbox.flush()
    assert len(room.calls_to("queue/items/change")) == 1 and outbox.pending() == 0
    monkeypatch.setattr(Outbox, "_transaction", real)
    outbox.close()
    with closing(sqlite3.connect(outbox.path)) as connection:
        assert connection.execute("SELECT COUNT(*) FROM envio").fetchone() == (0,)


def test_una_pagina_de_error_de_iis_no_pierde_el_cierre(outbox: Outbox, room: FakeCentralRoom, alone: None):
    """Un 404 sin el código del Control Room no lo contestó él: es que no responde."""
    queue, (uid,) = loaded(outbox)
    runs = CentralRuns(outbox, host="SRV-A", heartbeat_s=3600)
    run_id = runs.start("ejecutar", "manual")
    with pytest.raises(SentLaterError):
        queue.without_waiting().update_item(uid, event="ULTIMO")
    for _ in range(3):
        room.fail_next("queue/items/change", 404, {"detail": "página de IIS"})
    runs.finish(exit_code=0, exit_label="OK", verdict="OK", summary=None)
    outbox.close()  # no levanta: la ejecución terminó bien
    assert outbox.pending() == 2 and outbox.rejected() == []
    outbox.flush()  # la próxima ejecución
    assert room.c_runs[run_id]["status"] == "TERMINADA" and room.events(uid) == ["CREADO", "ULTIMO"]


def test_un_envio_demasiado_grande_no_tapa_a_los_demas(outbox: Outbox, room: FakeCentralRoom, alone: None):
    queue, (uid,) = loaded(outbox)
    for event in ("GRANDE", "OTRO"):
        with pytest.raises(SentLaterError):
            queue.without_waiting().update_item(uid, event=event)
    room.fail_next("queue/items/change", 413, {"error": "cuerpo_grande"})
    outbox.flush()
    assert outbox.pending() == 0 and len(outbox.rejected()) == 1 and room.events(uid) == ["CREADO", "OTRO"]


def test_una_respuesta_cortada_no_detiene_los_avisos_de_la_ejecucion(outbox: Outbox, room: FakeCentralRoom):
    runs = CentralRuns(outbox, host="SRV-A", heartbeat_s=3600)
    run_id = runs.start("ejecutar", "manual")
    opener, asked = outbox.client._opener, []

    def cut() -> bytes:
        raise http.client.IncompleteRead(b"{")

    def open_(request: Any, **kwargs: Any) -> Any:
        asked.append(request)
        return nullcontext(SimpleNamespace(read=cut)) if len(asked) == 1 else opener.open(request, **kwargs)

    outbox.client._opener = SimpleNamespace(open=open_)
    runs.progress("trabajo", done=1, total=2)
    eventually(lambda: asked)
    runs.progress("trabajo", done=2, total=2)
    eventually(lambda: (room.c_runs[run_id]["progress"] or {}).get("done") == 2)  # el hilo sigue avisando


def test_si_ya_volvio_a_responder_no_se_lo_da_por_callado(outbox: Outbox, room: FakeCentralRoom):
    queue, (uid,) = loaded(outbox)
    room.down = True
    with pytest.raises(ControlRoomUnavailableError):  # falla una lectura, sin nada en el buzón
        queue.counts()
    room.down = False
    assert queue.update_item(uid, event="PASO", progress={"paso": 1}).progress == {"paso": 1}


def test_con_un_control_room_muy_lento_no_se_espera_a_que_salga_todo(outbox: Outbox, room: FakeCentralRoom, alone: None,
                                                                      monkeypatch: pytest.MonkeyPatch):
    queue, (uid,) = loaded(outbox)
    for step in range(20):
        with pytest.raises(SentLaterError):
            queue.without_waiting().update_item(uid, event=f"PASO_{step}")
    real = outbox.client.call

    def slow(*args: Any, **kwargs: Any) -> Any:
        time.sleep(0.05)
        return real(*args, **kwargs)

    monkeypatch.setattr(outbox.client, "call", slow)
    monkeypatch.setattr(central_outbox, "CATCH_UP_S", 0.1)
    started = time.monotonic()
    with pytest.raises(QueuedWriteError):
        queue.add_request(source="archivo", source_name="l.xlsx", content_sha256="h12", items=items(), request_id="Rl")
    assert time.monotonic() - started < 0.9 and 0 < outbox.pending() < 21


def test_el_hilo_que_entrega_el_buzon_le_cede_el_turno_a_quien_espera_respuesta(
        outbox: Outbox, room: FakeCentralRoom, monkeypatch: pytest.MonkeyPatch):
    """Con mucho en el buzón y un Control Room que contesta lento, un envío que espera respuesta no aguarda a que el
    otro hilo lo vacíe."""
    queue, (uid,) = loaded(outbox)
    real = outbox.client.call

    def slow(*args: Any, **kwargs: Any) -> Any:
        time.sleep(0.05)
        return real(*args, **kwargs)

    monkeypatch.setattr(outbox.client, "call", slow)
    monkeypatch.setattr(central_outbox, "CATCH_UP_S", 0.1)
    for step in range(40):
        with pytest.raises(SentLaterError):
            queue.without_waiting().update_item(uid, event=f"PASO_{step}")
    eventually(lambda: "PASO_0" in room.events(uid))  # el otro hilo ya está entregando
    started = time.monotonic()
    with pytest.raises(QueuedWriteError):
        queue.add_request(source="archivo", source_name="l.xlsx", content_sha256="h12", items=items(), request_id="Rl")
    assert time.monotonic() - started < 0.9 and outbox.pending() > 20
    eventually(lambda: outbox.pending() == 0, 15)  # y sigue entregando, en orden
    assert room.events(uid) == ["CREADO", *(f"PASO_{step}" for step in range(40))] and "Rl" in room.c_requests


def test_leer_sin_esperar_no_insiste_con_un_control_room_callado(outbox: Outbox, room: FakeCentralRoom,
                                                                 monkeypatch: pytest.MonkeyPatch):
    queue, (uid,) = loaded(outbox)
    monkeypatch.setattr(central_outbox, "SLOW_S", 0.0)  # cada intento demoró lo de un Control Room colgado
    room.down = True
    asked = []
    for reader in (queue, queue.without_waiting()):
        before = len(room.calls)
        with pytest.raises(ControlRoomUnavailableError):
            reader.item(uid)
        asked.append(len(room.calls) - before)
    assert asked == [3, 1]


def test_un_aviso_que_llega_mientras_sale_otro_no_es_una_falla(outbox: Outbox, room: FakeCentralRoom,
                                                                monkeypatch: pytest.MonkeyPatch,
                                                                caplog: pytest.LogCaptureFixture):
    queue, (uid,) = loaded(outbox)
    real, flushed = outbox.flush, []

    def flush(**kwargs: Any) -> int:
        delivered = real(**kwargs)
        flushed.append(delivered)
        if len(flushed) == 1:  # justo después de entregar y antes de contar lo que queda
            outbox._store("otra-clave", "POST", "queue/items/event", {"item_uid": uid, "event": "SEGUNDO"})
        return delivered

    monkeypatch.setattr(outbox, "flush", flush)
    with caplog.at_level(logging.INFO, logger="rpa_core.central.outbox"):
        with pytest.raises(SentLaterError):
            queue.without_waiting().update_item(uid, event="PRIMERO")
        eventually(lambda: room.events(uid) == ["CREADO", "PRIMERO", "SEGUNDO"] and outbox.pending() == 0, 0.9)
    assert caplog.text == ""


def test_un_reinicio_del_control_room_entre_dos_items_no_corta_el_trabajo(tmp_path: Path, room: FakeCentralRoom):
    """Con un aviso en el buzón y el Control Room reiniciándose, tomar el siguiente lo espera en vez de detener todo."""
    waits: list[float] = []

    def sleep(seconds: float) -> None:
        waits.append(seconds)
        if sum(waits) > 40:  # volvió a los 40 segundos
            room.down = False

    outbox = Outbox(tmp_path / "buzon.db", ControlRoomClient(room.url, TOKEN), sleep=sleep, sender_delays_s=(3600,))
    queue, (first, second) = loaded(outbox, 2, running=True)
    assert queue.take_next() is not None
    room.down = True
    with pytest.raises(SentLaterError):
        queue.without_waiting().update_item(first, event="COMPLETADO", status=COMPLETED)
    taken = queue.take_next()
    assert taken is not None and taken.item_uid == second and 40 < sum(waits) < 90
    assert room.c_items[first]["status"] == COMPLETED and outbox.pending() == 0  # el aviso llegó antes


def test_tomar_el_siguiente_se_da_por_vencido_a_los_dos_minutos(tmp_path: Path, room: FakeCentralRoom):
    waits: list[float] = []
    outbox = Outbox(tmp_path / "buzon.db", ControlRoomClient(room.url, TOKEN), sleep=waits.append)
    queue, _ = loaded(outbox, running=True)
    room.down = True
    with pytest.raises(ControlRoomUnavailableError):
        queue.take_next()
    assert 120 <= sum(waits) <= 180
    waits.clear()
    with pytest.raises(ControlRoomUnavailableError):  # leer no detiene nada: no se espera
        queue.counts()
    assert sum(waits) <= 4


def test_con_el_token_cambiado_tomar_el_siguiente_no_espera(tmp_path: Path, room: FakeCentralRoom):
    waits: list[float] = []
    outbox = Outbox(tmp_path / "buzon.db", ControlRoomClient(room.url, TOKEN), sleep=waits.append,
                    sender_delays_s=(3600,))
    queue, (uid,) = loaded(outbox, running=True)
    room.token = "otro"
    with pytest.raises(SentLaterError):
        queue.without_waiting().update_item(uid, event="PASO")
    with pytest.raises(ControlRoomAuthError):
        queue.take_next()
    assert waits == []


def test_un_motivo_de_revision_muy_largo_se_guarda_cortado(outbox: Outbox, room: FakeCentralRoom):
    """Con el avance sobre los 8 KB el Control Room rechaza el cambio, y el ítem se volvería a trabajar."""
    queue, (uid,) = loaded(outbox)
    queue.update_item(uid, event="ETAPA", progress={"etapa": "reglas", "codigo": "213634"})
    queue.update_item(uid, event="REVISION_MANUAL", progress={"revision_manual": "ñ" * 9000, "etapa": None})
    progress = room.c_items[uid]["progress"]
    assert progress["codigo"] == "213634" and "etapa" not in progress
    assert progress["revision_manual"].startswith("ñññ") and 200 <= len(progress["revision_manual"]) <= 4000


def test_un_aviso_que_el_control_room_rechaza_no_corta_el_trabajo(outbox: Outbox, room: FakeCentralRoom):
    queue, (uid,) = loaded(outbox)
    with pytest.raises(SentLaterError):
        queue.without_waiting().update_item(uid, event="PASO", expect_progress={"etapa": "otra"})
    eventually(lambda: outbox.rejected())
    assert outbox.rejected()[0]["error"].startswith("item_cambiado") and outbox.pending() == 0
    room.fail_next("queue/items/change", 401, {"error": "no_autorizado", "detail": "token"})  # le cambiaron el token
    with pytest.raises(SentLaterError):
        queue.without_waiting().update_item(uid, event="DESPUES")
    eventually(lambda: "DESPUES" in room.events(uid))  # con el token corregido sale solo, sin perderse
    assert outbox.waited == 0


def test_los_avisos_de_un_comando_no_repiten_la_clave_de_otro_cambio(outbox: Outbox, room: FakeCentralRoom):
    """Un comando repetido no se aplica dos veces por sus claves fijas: dos cambios distintos no pueden compartirla."""
    queue, (first, second) = loaded(outbox, 2)
    queue.key_seed = "c0123456789abcdef"
    queue.update_item(first, event="CAMBIO_DE_ESTADO", status=COMPLETED)
    for uid in (first, second):
        with pytest.raises(SentLaterError):
            queue.without_waiting().add_event(uid, "AVISO")
    queue.update_item(second, event="CAMBIO_DE_ESTADO", status=COMPLETED)
    assert room.events(first) == ["CREADO", "CAMBIO_DE_ESTADO", "AVISO"]
    assert room.events(second) == ["CREADO", "AVISO", "CAMBIO_DE_ESTADO"]
    assert sorted(key for key in room.writes if key.startswith("c0123")) == [
        f"c0123456789abcdef:{number}" for number in (1, 2, 3, 4)]


def test_con_el_control_room_callado_el_trabajo_lo_espera_una_sola_vez(outbox: Outbox, room: FakeCentralRoom,
                                                                       monkeypatch: pytest.MonkeyPatch, alone: None):
    queue, (uid,) = loaded(outbox)
    calls: list[float] = []

    def silent(*args: Any, **kwargs: Any) -> Any:
        calls.append(time.monotonic())
        raise ControlRoomUnavailableError("El Control Room no responde (prueba)")

    monkeypatch.setattr(outbox.client, "call", silent)
    monkeypatch.setattr(central_outbox, "SLOW_S", 0.0)  # se quedó callado hasta agotar la espera: no se repite
    for _ in range(4):
        with pytest.raises(QueuedWriteError):
            queue.update_item(uid, event="PASO")
    assert len(calls) == 1 and outbox.pending() == 4
    with pytest.raises(ControlRoomUnavailableError):  # lo que necesita la respuesta ahora sí insiste
        queue.item(uid)
    assert len(calls) == 2


def test_si_el_otro_hilo_ya_lo_esta_esperando_el_trabajo_no_lo_espera_de_nuevo(outbox: Outbox, room: FakeCentralRoom,
                                                                               monkeypatch: pytest.MonkeyPatch):
    queue, (uid,) = loaded(outbox)
    asked, silent = threading.Event(), threading.Event()
    calls: list[str] = []

    def call(method: str, resource: str, *args: Any, **kwargs: Any) -> Any:
        calls.append(threading.current_thread().name)
        asked.set()
        silent.wait(5)
        raise ControlRoomUnavailableError("El Control Room no responde (prueba)")

    monkeypatch.setattr(outbox.client, "call", call)
    with pytest.raises(SentLaterError):
        queue.without_waiting().update_item(uid, event="AVISO")
    assert asked.wait(5)
    threading.Timer(0.1, silent.set).start()
    with pytest.raises(QueuedWriteError):  # espera a que el otro hilo se entere, y no vuelve a preguntar
        queue.update_item(uid, event="CAMBIO")
    assert calls == ["buzon-de-envios"] and outbox.pending() == 2
    outbox.close()


def test_la_marca_antes_de_un_clic_insiste_aunque_el_control_room_demore(outbox: Outbox, room: FakeCentralRoom,
                                                                         monkeypatch: pytest.MonkeyPatch):
    queue, (uid,) = loaded(outbox)
    monkeypatch.setattr(central_outbox, "SLOW_S", 0.0)
    room.commit_then_fail = 1
    done = queue.update_item(uid, event="GRABANDO", progress={"etapa": "grabando"}, durable=False)
    assert done.progress == {"etapa": "grabando"} and room.events(uid).count("GRABANDO") == 1


def test_una_clave_o_un_detalle_muy_largos_no_rechazan_el_envio_entero(outbox: Outbox, room: FakeCentralRoom):
    skus = [f"{number:07d}" for number in range(40)]
    queue = queue_of(outbox)
    request = queue.add_request(source="archivo", source_name="j.xlsx", content_sha256="h10", items=[
        NewItem(row_number=1, key=",".join(skus), payload={"skus": skus}, exception_detail="x" * 12_000)])
    uid = f"{request.request_id}:1"
    item = room.c_items[uid]
    assert len(item["key"]) == 200 and item["payload"]["skus"] == skus  # completa, en los datos del ítem
    assert len(item["exception_detail"]) == 10_000
    assert [found.item_uid for found in queue.items(key=",".join(skus))] == [uid]  # se encuentra por la completa
    done = queue.update_item(uid, event="ERROR", detail="y" * 12_000, exception_detail="z" * 12_000)
    assert done.exception_detail == "z" * 10_000 and len(room.c_history[-1]["detail"]) == 10_000


def test_el_avance_no_demora_el_trabajo_ni_confunde_el_cierre(outbox: Outbox, room: FakeCentralRoom,
                                                              monkeypatch: pytest.MonkeyPatch,
                                                              caplog: pytest.LogCaptureFixture):
    runs = CentralRuns(outbox, host="SRV-A", heartbeat_s=3600)
    run_id = runs.start("ejecutar", "manual")
    hung = Hung(outbox, monkeypatch)
    started = time.monotonic()
    for done in range(1, 6):
        runs.progress("trabajo", done=done, total=5)
    assert time.monotonic() - started < 1
    eventually(lambda: hung.asked == 1)  # el primero está esperando; los demás se juntan en el último
    hung.answers.set()
    eventually(lambda: (room.c_runs[run_id]["progress"] or {}).get("done") == 5)
    room.end_run(run_id)  # el último avance puede llegar después del cierre: no es que lo hayan detenido
    runs._stop.set()
    with caplog.at_level(logging.ERROR):
        runs._send_progress()
    assert not runs.ended.is_set() and "dio por terminada" not in caplog.text


# --- Ejecuciones y registro técnico ---------------------------------------------------------------------------------

def test_una_ejecucion_a_la_vez_y_el_cierre_pasa_por_el_buzon(outbox: Outbox, alone: None, room: FakeCentralRoom):
    first = CentralRuns(outbox, host="SRV-A", heartbeat_s=3600)
    run_id = first.start("ejecutar", "manual")
    with pytest.raises(RunBusyError) as busy:
        CentralRuns(outbox, host="SRV-B", heartbeat_s=3600).start("ejecutar", "manual")
    assert busy.value.run["run_id"] == run_id
    first.progress("trabajo", done=1, total=3)
    eventually(lambda: room.c_runs[run_id]["progress"] == {"step": "trabajo", "done": 1, "total": 3})
    room.end_run(run_id)  # el Control Room la dio por terminada (por ejemplo, se calló)
    first.progress("trabajo", done=2)
    eventually(first.ended.is_set)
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
                                                                                monkeypatch: pytest.MonkeyPatch,
                                                                                alone: None):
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


def test_con_el_control_room_lento_una_carga_en_partes_no_espera_por_cada_una(outbox: Outbox, room: FakeCentralRoom,
                                                                              monkeypatch: pytest.MonkeyPatch,
                                                                              alone: None):
    """Lo que ya va detrás de otra parte en el buzón no trae ninguna respuesta que sirva: solo se espera por la primera
    y por la confirmación, que dice si llegó todo."""
    monkeypatch.setattr(central_queue, "LOAD_ITEMS", 1)
    monkeypatch.setattr(central_outbox, "CATCH_UP_S", 0)  # contesta tan lento que no alcanza a salir lo anterior
    outbox.later("POST", "queue/items/event", {"item_uid": "x", "event": "ANTES"})
    waited, write = [], Outbox.write
    monkeypatch.setattr(Outbox, "write", lambda self, method, resource, *args, **options: (
        waited.append(resource.rsplit("/", 1)[-1]), write(self, method, resource, *args, **options))[1])
    with pytest.raises(QueuedWriteError):
        queue_of(outbox).add_request(source="archivo", source_name="l.xlsx", content_sha256="h12", items=items(5),
                                     request_id="Rlento0001")
    assert waited == ["requests", "confirm"] and outbox.pending() == 7
    outbox.flush()
    assert len([uid for uid in room.c_items if uid.startswith("Rlento0001")]) == 5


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
    room.commit_then_fail = 1  # la primera parte llega pero no se sabe: queda en el buzón, y las otras van detrás
    with pytest.raises(QueuedWriteError):  # la respuesta de la primera no se conoce: el proceso no sabe cuáles cambió
        queue.update_items(uids, event="FIN", status=COMPLETED)
    eventually(lambda: outbox.pending() == 0)
    assert outbox.rejected() == []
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
