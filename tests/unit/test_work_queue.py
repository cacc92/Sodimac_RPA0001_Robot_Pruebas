"""Cola de trabajo en SQLite."""

from __future__ import annotations

import sqlite3
from contextlib import closing

import pytest

from rpa_core.errors import ConfigurationError
from rpa_core.queue import (
    COMPLETED,
    EXCEPTION,
    PENDING,
    WORKING,
    ClosedItemError,
    DuplicateRequestError,
    NewItem,
    QueueReader,
    RetentionResult,
    StaleItemError,
    WorkQueue,
)
from rpa_core.queue.work_queue import _MIGRATIONS

PHONE = {"Teléfono": "+56 9 0000 0001"}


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
    assert [item.row_number for item in queue.items(key="222")] == [3]  # como la cola del Control Room
    assert queue.update_item(items[0].item_uid, event="PASO", durable=False).item_uid == items[0].item_uid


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


def test_actualizar_solo_si_el_item_sigue_abierto(tmp_path, clock):
    queue = _queue(tmp_path, clock)
    _, (item, *_rest) = _three(queue)
    open_ones = (PENDING, "Procesando")
    assert queue.update_item(item.item_uid, event="TOMA", only_statuses=open_ones).status == PENDING
    queue.update_item(item.item_uid, event="CERRADO", status=EXCEPTION)
    with pytest.raises(ClosedItemError, match="ya no está Pendiente ni Procesando"):  # también es un StaleItemError
        queue.update_item(item.item_uid, event="TOMA", progress={"etapa": "grabando"}, only_statuses=open_ones)
    assert queue.item(item.item_uid).progress == {}
    assert [entry["event"] for entry in queue.history(item.item_uid)] == ["CREADO", "TOMA", "CERRADO"]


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


def test_el_avance_de_varios_items_puede_cambiar_segun_cada_uno(tmp_path, clock):
    queue = _queue(tmp_path, clock)
    request, items = _three(queue)
    for item, stage in zip(items, ("a", "b", "c"), strict=True):
        queue.update_item(item.item_uid, event="X", progress={"etapa": stage, "revision_manual": "EX-S09: revisar"})
    keep = items[0].item_uid  # este vuelve con su avance; los otros, desde el principio
    queue.update_items([item.item_uid for item in items], event="A_PENDIENTE",
                       progress=lambda uid: {"revision_manual": None} if uid == keep
                       else {"revision_manual": None, "etapa": None})
    after = [item.progress for item in queue.items(request_id=request.request_id)]
    assert [progress.get("etapa") for progress in after] == ["a", None, None]
    assert not any("revision_manual" in progress for progress in after)


def test_si_un_item_no_existe_no_cambia_ninguno(tmp_path, clock):
    queue = _queue(tmp_path, clock)
    request, items = _three(queue)
    with pytest.raises(Exception, match="No existe"):
        queue.update_items([items[0].item_uid, "R0:99"], event="CERRADO", status=EXCEPTION)
    assert {item.status for item in queue.items(request_id=request.request_id)} == {PENDING}


# --- datos personales ------------------------------------------------------------------------------------


def test_una_base_de_la_version_2_se_migra_a_la_ultima_sin_perder_nada(tmp_path, clock):
    path = tmp_path / "cola.db"
    with closing(sqlite3.connect(path)) as connection:  # como la dejó un robot de la versión 2
        for number in (1, 2):
            connection.executescript(_MIGRATIONS[number])
        connection.executescript("""
            INSERT INTO request (request_id, request_ref, queue, source, source_name, content_sha256, received_at,
                                 status)
            VALUES ('R1', 'R-20261119-0001', 'Q_PRUEBA', 'carpeta', 'a.xlsx', 'abc', '2026-11-19T12:00:00Z',
                    'ENCOLADA');
            INSERT INTO queue_item (item_uid, queue, request_id, row_number, item_key, status, payload_json, created_at)
            VALUES ('R1:2', 'Q_PRUEBA', 'R1', 2, '111', 'Pendiente', '{"x": 1}', '2026-11-19T12:00:00Z');
            INSERT INTO item_history (item_uid, at, actor, event, status_after)
            VALUES ('R1:2', '2026-11-19T12:00:00Z', 'LOADER', 'CREADO', 'Pendiente');
            PRAGMA user_version = 2;
        """)
    with QueueReader(path, "Q_PRUEBA").snapshot() as snapshot:  # el agente la lee antes de que el robot la migre
        (before,) = snapshot.items(["R1:2"])
        schema, identity = snapshot.schema(), snapshot.db_id()
    assert (schema, before.payload, before.personal, before.personal_cleared_at) == (2, {"x": 1}, None, None)

    queue = _queue(tmp_path, clock)

    with QueueReader(path, "Q_PRUEBA").snapshot() as snapshot:
        assert (snapshot.schema(), snapshot.db_id()) == (4, identity)
    item = queue.item("R1:2")
    assert (item.status, item.payload, item.personal, item.personal_cleared_at) == (PENDING, {"x": 1}, None, None)
    request = queue.add_request(source="carpeta", source_name="b.xlsx", content_sha256="b",
                                items=[NewItem(2, "222", {}, personal=PHONE)])
    assert queue.item(f"{request.request_id}:2").personal == PHONE


def test_los_datos_personales_se_guardan_aparte_del_payload(tmp_path, clock):
    queue = _queue(tmp_path, clock)
    limits = {f"dato {number:02d}": "v" * 300 for number in range(19)} | {"n" * 80: "último"}  # justo en los topes
    request = queue.add_request(source="carpeta", source_name="a.xlsx", content_sha256="abc", items=[
        NewItem(2, "111", {"x": 1}, personal=PHONE), NewItem(3, "222", {}, personal=limits),
        NewItem(4, "333", {}, personal={}), NewItem(5, "444", {})])

    first, second, empty, without = queue.items(request_id=request.request_id)

    assert (first.payload, first.personal, first.personal_cleared_at) == ({"x": 1}, PHONE, None)
    assert second.personal == limits and empty.personal is None and without.personal is None
    with closing(sqlite3.connect(queue.db_path)) as connection:
        stored = connection.execute("SELECT personal_json FROM queue_item WHERE item_uid = ?",
                                    (first.item_uid,)).fetchone()[0]
    assert stored == '{"Teléfono": "+56 9 0000 0001"}'  # en UTF-8, legible
    assert "0000 0001" not in str(queue.history(first.item_uid))  # la bitácora no los lleva


@pytest.mark.parametrize(("personal", "problem"), [
    ([("Teléfono", "+56 9 0000 0001")], "diccionario"),
    ({f"dato {number}": "x" for number in range(21)}, "hasta 20"),
    ({"": "x"}, "cada nombre"),
    ({"n" * 81: "x"}, "cada nombre"),
    ({7: "x"}, "cada nombre"),
    ({"Teléfono": "9" * 301}, "valor de «Teléfono»"),
    ({"Teléfono": 56900009999}, "valor de «Teléfono»"),
])
def test_unos_datos_personales_fuera_del_contrato_fallan_al_crear_el_item(personal, problem):
    """Un error del proceso salta al cargar, no después en el Control Room. El mensaje nunca lleva el valor."""
    with pytest.raises(ValueError, match=problem) as error:
        NewItem(2, "111", {}, personal=personal)
    assert "999" not in str(error.value)


def _finish(queue: WorkQueue, uid: str, status: str = COMPLETED) -> None:
    queue.update_item(uid, event="TERMINADO", status=status)


def test_anonimiza_solo_los_items_terminados_hace_mas_de_x_dias(tmp_path, clock):
    queue = _queue(tmp_path, clock)
    request = queue.add_request(source="carpeta", source_name="a.xlsx", content_sha256="abc", items=[
        *(NewItem(row, str(row), {"x": row}, personal={"Teléfono": f"+56 9 0000 000{row}"}) for row in range(2, 8)),
        NewItem(8, "8", {"x": 8})])
    uids = [item.item_uid for item in queue.items(request_id=request.request_id)]
    done_old, error_old, reopened, recent, pending, working, without = uids
    for uid in (done_old, reopened, without):
        _finish(queue, uid)
    _finish(queue, error_old, EXCEPTION)
    queue.update_item(reopened, event="REABIERTO", status=PENDING)  # vuelve a Pendiente con su término viejo
    clock.advance(days=20)
    _finish(queue, recent)
    queue.update_item(working, event="TOMADO", status=WORKING)
    clock.advance(days=11)  # los primeros terminaron hace 31 días; «recent», hace 11
    history = {uid: queue.history(uid) for uid in uids}

    done = queue.apply_personal_data_retention(clock.now(), 30, 60)

    assert done == RetentionResult(anonymized_items=2)
    for uid, row in ((done_old, 2), (error_old, 3)):
        item = queue.item(uid)
        assert (item.personal, item.personal_cleared_at) == (None, "2026-12-20T12:00:00Z")
        assert item.payload == {"x": row} and item.status in (COMPLETED, EXCEPTION)  # el resto del ítem queda
    for uid in (reopened, recent, pending, working):
        item = queue.item(uid)
        assert item.personal is not None and item.personal_cleared_at is None
    assert queue.item(without).personal_cleared_at is None  # no tenía nada que anonimizar
    assert {uid: queue.history(uid) for uid in uids} == history  # la bitácora no cambia
    assert queue.apply_personal_data_retention(clock.now(), 30, 60) == RetentionResult()


def test_borra_las_solicitudes_terminadas_hace_mas_de_y_dias_con_sus_items_y_su_bitacora(tmp_path, clock):
    queue = _queue(tmp_path, clock)
    other = _queue(tmp_path, clock, "Q_OTRA")

    def load(name: str) -> tuple[str, list[str]]:
        request = queue.add_request(source="carpeta", source_name=name, content_sha256=name,
                                    items=[NewItem(row, str(row), {}, personal=PHONE) for row in (2, 3)])
        return request.request_id, [item.item_uid for item in queue.items(request_id=request.request_id)]

    old, old_items = load("vieja.xlsx")
    pending, pending_items = load("pendiente.xlsx")
    working, working_items = load("procesando.xlsx")
    late, late_items = load("tardia.xlsx")
    empty_old = queue.add_request(source="carpeta", source_name="vacia.xlsx", content_sha256="v", items=[]).request_id
    foreign = other.add_request(source="carpeta", source_name="otra.xlsx", content_sha256="o",
                                items=[NewItem(2, "1", {})]).request_id
    for uid in (*old_items, pending_items[0], working_items[0], late_items[0]):
        _finish(queue, uid)
    queue.update_item(working_items[1], event="TOMADO", status=WORKING)
    _finish(other, f"{foreign}:2")
    clock.advance(days=30)
    _finish(queue, late_items[1])  # su último término es más nuevo
    empty_new = queue.add_request(source="carpeta", source_name="nueva.xlsx", content_sha256="n", items=[]).request_id
    clock.advance(days=40)  # «vieja» terminó hace 70 días; «tardia», hace 40

    done = queue.apply_personal_data_retention(clock.now(), 30, 60)

    assert done == RetentionResult(anonymized_items=4, deleted_requests=2, deleted_items=2,
                                   deleted_request_ids=(old, empty_old))
    assert {request.request_id for request in queue.requests()} == {pending, working, late, empty_new}
    assert all(queue.item(uid) is None and queue.history(uid) == [] for uid in old_items)
    assert queue.item(pending_items[1]).status == PENDING and len(queue.history(pending_items[1])) == 1
    assert queue.item(late_items[1]).personal is None  # terminó hace 40 días: se anonimiza, pero no se borra
    assert other.request(foreign) is not None and other.item(f"{foreign}:2") is not None  # otra cola: no se toca


def test_borrar_la_primera_fila_de_la_bitacora_no_cambia_la_identidad_de_la_base(tmp_path, clock):
    queue = _queue(tmp_path, clock)
    first = queue.add_request(source="carpeta", source_name="a.xlsx", content_sha256="a",
                              items=[NewItem(2, "1", {}, personal=PHONE)])
    _finish(queue, f"{first.request_id}:2")
    reader = QueueReader(queue.db_path, "Q_PRUEBA")
    with reader.snapshot() as snapshot:
        identity, last = snapshot.db_id(), snapshot.last_hist_id()
    clock.advance(days=61)
    second = queue.add_request(source="carpeta", source_name="b.xlsx", content_sha256="b", items=[NewItem(2, "2", {})])

    assert queue.apply_personal_data_retention(clock.now(), 30, 60).deleted_request_ids == (first.request_id,)

    with reader.snapshot() as snapshot:
        assert snapshot.history_after(0, 10)[0]["item_uid"] == f"{second.request_id}:2"  # la primera fila ya no está
        assert (snapshot.db_id(), snapshot.last_hist_id()) == (identity, last + 1)
    with closing(sqlite3.connect(queue.db_path)) as connection:
        assert connection.execute("SELECT key, value FROM queue_meta").fetchall() == [("db_id", identity)]


def test_borra_en_tandas_muchas_solicitudes_a_la_vez(tmp_path, clock):
    queue = _queue(tmp_path, clock)
    with closing(sqlite3.connect(queue.db_path)) as connection, connection:  # 600 solicitudes de hace dos años
        for number in range(600):
            request_id, old = f"R{number:016x}", "2024-11-19T12:00:00Z"
            connection.execute(
                "INSERT INTO request (request_id, request_ref, queue, source, source_name, content_sha256,"
                " received_at, status) VALUES (?, ?, 'Q_PRUEBA', 'carpeta', 'a.xlsx', ?, ?, 'TERMINADA')",
                (request_id, f"R-20241119-{number:04d}", request_id, old))
            connection.execute(
                "INSERT INTO queue_item (item_uid, queue, request_id, row_number, item_key, status, payload_json,"
                " created_at, finished_at) VALUES (?, 'Q_PRUEBA', ?, 2, 'k', 'Completado', '{}', ?, ?)",
                (f"{request_id}:2", request_id, old, old))
            connection.execute("INSERT INTO item_history (item_uid, at, actor, event) VALUES (?, ?, 'ROBOT', 'LISTO')",
                               (f"{request_id}:2", old))

    done = queue.apply_personal_data_retention(clock.now(), 90, 365)

    assert (done.deleted_requests, done.deleted_items, len(set(done.deleted_request_ids))) == (600, 600, 600)
    assert queue.requests(limit=1000) == [] and queue.items() == []
    with closing(sqlite3.connect(queue.db_path)) as connection:
        assert connection.execute("SELECT COUNT(*) FROM item_history").fetchone()[0] == 0


@pytest.mark.parametrize(("anonymize", "delete"), [(0, 365), (-5, 365), (90, 90), (90, 30)])
def test_con_plazos_sin_sentido_no_hace_nada(tmp_path, clock, anonymize, delete):
    queue = _queue(tmp_path, clock)
    request = queue.add_request(source="carpeta", source_name="a.xlsx", content_sha256="a",
                                items=[NewItem(2, "1", {}, personal=PHONE)])
    _finish(queue, f"{request.request_id}:2")
    clock.advance(days=4000)

    assert queue.apply_personal_data_retention(clock.now(), anonymize, delete) == RetentionResult()
    assert queue.item(f"{request.request_id}:2").personal == PHONE


def test_una_observacion_vive_solo_en_un_completado(tmp_path, clock):
    """Completado con observaciones: se puede anotar al terminar o después; se borra si el ítem deja de ser
    Completado, y ``clear_codes`` borra antes la excepción y la observación que tenía."""
    queue = _queue(tmp_path, clock)
    request = queue.add_request(source="carpeta", source_name="a.xlsx", content_sha256="obs",
                                items=[NewItem(2, "111", {"x": 1}), NewItem(3, "222", {"x": 2})])
    first, second = (item.item_uid for item in queue.items(request_id=request.request_id))
    queue.update_item(first, event="ENVIADO", status=COMPLETED)
    item = queue.update_item(first, event="SIN_CASO", observation_code="OB-S04", observation_detail="Falta el caso")
    assert (item.status, item.observation_code, item.observation_detail) == (COMPLETED, "OB-S04", "Falta el caso")
    with pytest.raises(ConfigurationError, match="solo en un ítem Completado"):
        queue.update_item(second, event="X", observation_code="OB-S04")
    item = queue.update_item(first, event="REABIERTO", status=PENDING)
    assert (item.observation_code, item.observation_detail) == (None, None)  # deja de ser Completado
    queue.update_item(second, event="FALLA", status=EXCEPTION, exception_code="EX-S01", exception_detail="falla")
    (item,) = queue.update_items([second], event="RESUELTO", status=COMPLETED, clear_codes=True,
                                 observation_code="OB-M01", observation_detail="OB-M01: hecho a mano")
    assert (item.exception_code, item.exception_detail, item.observation_code) == (None, None, "OB-M01")
