"""Cola de trabajo en SQLite."""

from __future__ import annotations

import sqlite3

import pytest

from rpa_core.queue import EXCEPTION, PENDING, DuplicateRequestError, NewItem, StaleItemError, WorkQueue


def _queue(tmp_path, clock, name="Q_PRUEBA"):
    return WorkQueue(tmp_path / "cola.db", name, clock=clock)


def test_solicitud_e_items_en_una_transaccion(tmp_path, clock):
    queue = _queue(tmp_path, clock)
    request = queue.add_request(
        source="carpeta", source_name="a.xlsx", content_sha256="abc",
        items=[NewItem(2, "111", {"x": 1}, action="CREAR"),
               NewItem(3, "222", {"x": 2}, status=EXCEPTION, exception_code="EX-N04", exception_detail="malo")],
    )
    assert request.request_ref == "R-20261119-0001"
    items = queue.items(request_id=request.request_id)
    assert [(item.row_number, item.key, item.status) for item in items] == [(2, "111", PENDING), (3, "222", EXCEPTION)]
    assert items[0].item_uid == f"{request.request_id}:2"
    assert items[0].payload == {"x": 1}
    assert items[0].finished_at is None
    assert items[1].finished_at is not None
    assert queue.counts(request_id=request.request_id)[PENDING] == 1


def test_las_referencias_son_correlativas_por_dia(tmp_path, clock):
    queue = _queue(tmp_path, clock)
    refs = [queue.add_request(source="carpeta", source_name=f"{n}.xlsx", content_sha256=str(n), items=[]).request_ref
            for n in range(3)]
    assert refs == ["R-20261119-0001", "R-20261119-0002", "R-20261119-0003"]
    clock.advance(days=1)
    assert queue.add_request(source="carpeta", source_name="x", content_sha256="x", items=[]).request_ref == (
        "R-20261120-0001"
    )


def test_si_un_item_falla_no_entra_nada(tmp_path, clock):
    queue = _queue(tmp_path, clock)
    with pytest.raises(sqlite3.IntegrityError):
        queue.add_request(source="carpeta", source_name="a.xlsx", content_sha256="abc",
                          items=[NewItem(2, "111", {}), NewItem(2, "111", {})])
    assert queue.requests() == []
    assert queue.items() == []


def test_busqueda_por_hash_y_por_referencia(tmp_path, clock):
    queue = _queue(tmp_path, clock)
    request = queue.add_request(source="carpeta", source_name="a.xlsx", content_sha256="abc", items=[])
    assert [found.request_id for found in queue.find_requests_by_hash("abc")] == [request.request_id]
    assert queue.request_by_ref(request.request_ref).request_id == request.request_id
    assert queue.find_requests_by_hash("otro") == []


def test_colas_separadas_en_la_misma_base(tmp_path, clock):
    first = _queue(tmp_path, clock, "Q_UNO")
    second = _queue(tmp_path, clock, "Q_DOS")
    first.add_request(source="carpeta", source_name="a.xlsx", content_sha256="abc", items=[NewItem(2, "1", {})])
    assert second.items() == []
    assert second.find_requests_by_hash("abc") == []


def test_la_bitacora_registra_la_creacion(tmp_path, clock):
    queue = _queue(tmp_path, clock)
    queue.add_request(source="carpeta", source_name="a.xlsx", content_sha256="abc", items=[NewItem(2, "1", {})])
    with sqlite3.connect(queue.db_path) as connection:
        events = connection.execute("SELECT actor, event, status_after FROM item_history").fetchall()
    assert events == [("LOADER", "CREADO", PENDING)]


def test_rechazar_duplicado_dentro_de_la_transaccion(tmp_path, clock):
    queue = _queue(tmp_path, clock)
    first = queue.add_request(source="carpeta", source_name="a.xlsx", content_sha256="abc",
                              items=[NewItem(2, "111", {})], reject_duplicate=True)
    with pytest.raises(DuplicateRequestError) as error:
        queue.add_request(source="carpeta", source_name="a.xlsx", content_sha256="abc",
                          items=[NewItem(2, "111", {})], reject_duplicate=True)
    assert error.value.existing.request_ref == first.request_ref
    assert len(queue.items()) == 1
    forced = queue.add_request(source="carpeta", source_name="a.xlsx", content_sha256="abc", items=[])
    assert forced.request_ref == "R-20261119-0002"


def test_eventos_de_la_bitacora_sin_cambiar_el_estatus(tmp_path, clock):
    queue = _queue(tmp_path, clock)
    request = queue.add_request(source="carpeta", source_name="a.xlsx", content_sha256="abc",
                                items=[NewItem(2, "111", {})])
    uid = f"{request.request_id}:2"
    queue.add_event(uid, "ENSAYO", "todo bien", actor="PRUEBA")
    history = queue.history(uid)
    assert [(entry["event"], entry["actor"], entry["status_before"], entry["status_after"]) for entry in history] == [
        ("CREADO", "LOADER", None, PENDING), ("ENSAYO", "PRUEBA", PENDING, PENDING)]
    assert queue.item(uid).status == PENDING
    assert queue.item("no-existe") is None
    with pytest.raises(Exception, match="No existe el ítem"):
        queue.add_event("no-existe", "ENSAYO")


def test_actualizar_solo_si_el_avance_no_cambio(tmp_path, clock):
    queue = _queue(tmp_path, clock)
    request = queue.add_request(source="carpeta", source_name="a.xlsx", content_sha256="abc",
                                items=[NewItem(2, "111", {})])
    uid = f"{request.request_id}:2"
    queue.update_item(uid, event="TOMA", progress={"etapa": "grabando"}, expect_progress={"etapa": None})
    with pytest.raises(StaleItemError):
        queue.update_item(uid, event="TOMA", progress={"etapa": "grabando"}, expect_progress={"etapa": None})
    assert [entry["event"] for entry in queue.history(uid)] == ["CREADO", "TOMA"]


def _three(queue):
    request = queue.add_request(source="carpeta", source_name="t.xlsx", content_sha256="t",
                                items=[NewItem(row, str(row), {}, action="CREAR") for row in (2, 3, 4)])
    return request, queue.items(request_id=request.request_id)


def test_reiniciar_los_intentos_en_la_misma_transaccion(tmp_path, clock):
    queue = _queue(tmp_path, clock)
    _, (item, *_rest) = _three(queue)
    for _ in range(3):
        queue.update_item(item.item_uid, event="ERROR_CARGA", add_attempt=True)
    assert queue.item(item.item_uid).attempts == 3

    updated = queue.update_item(item.item_uid, event="REINTENTO", reset_attempts=True, progress={"x": None})

    assert updated.attempts == 0
    assert queue.history(item.item_uid)[-1]["event"] == "REINTENTO"


def test_sumar_y_reiniciar_intentos_a_la_vez_es_un_error(tmp_path, clock):
    queue = _queue(tmp_path, clock)
    _, (item, *_rest) = _three(queue)
    with pytest.raises(Exception, match="a la vez"):
        queue.update_item(item.item_uid, event="X", add_attempt=True, reset_attempts=True)


def test_varios_items_cambian_juntos_y_solo_los_del_estatus_pedido(tmp_path, clock):
    queue = _queue(tmp_path, clock)
    request, items = _three(queue)
    queue.update_item(items[0].item_uid, event="LISTO", status="Completado")

    changed = queue.update_items([item.item_uid for item in items], event="CERRADO", status=EXCEPTION,
                                 exception_code="EX-M01", exception_detail="EX-M01: motivo", actor="CONTROL_ROOM:ana",
                                 only_statuses=(PENDING,))

    assert [item.row_number for item in changed] == [3, 4]
    assert [item.status for item in queue.items(request_id=request.request_id)] == ["Completado", EXCEPTION, EXCEPTION]
    assert all(item.finished_at is not None and item.exception_code == "EX-M01" for item in changed)
    history = queue.history(changed[0].item_uid)[-1]
    assert (history["actor"], history["status_before"], history["status_after"]) == ("CONTROL_ROOM:ana", PENDING,
                                                                                     EXCEPTION)


def test_si_un_item_no_existe_no_cambia_ninguno(tmp_path, clock):
    queue = _queue(tmp_path, clock)
    request, items = _three(queue)
    with pytest.raises(Exception, match="No existe"):
        queue.update_items([items[0].item_uid, "R0:99"], event="CERRADO", status=EXCEPTION)
    assert {item.status for item in queue.items(request_id=request.request_id)} == {PENDING}
