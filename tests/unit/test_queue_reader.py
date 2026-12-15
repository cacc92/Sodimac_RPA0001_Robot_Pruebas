"""Lectura de la cola en solo lectura: funciona mientras el robot escribe y nunca cambia la base."""

from __future__ import annotations

import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

from rpa_core.queue import NewItem, QueueNotFoundError, QueueReader, WorkQueue
from tests.support import PAYLOAD

QUEUE = "Q_Prueba"


def _queue(tmp_path: Path, clock) -> WorkQueue:
    # Carpeta con espacios, como la del proyecto en el servidor.
    return WorkQueue(tmp_path / "runtime con espacios" / "cola.db", QUEUE, clock=clock)


def _load(queue: WorkQueue, rows: int = 3, name: str = "archivo.xlsx") -> str:
    request = queue.add_request(source="carpeta", source_name=name, content_sha256=name,
                                items=[NewItem(row, f"SKU{row}", PAYLOAD, action="CREAR")
                                       for row in range(2, 2 + rows)])
    return request.request_id


def test_lee_solicitudes_bitacora_e_items_de_su_cola(tmp_path, clock):
    queue = _queue(tmp_path, clock)
    request_id = _load(queue)
    other = WorkQueue(queue.db_path, "Q_Otra", clock=clock)
    _load(other, rows=1, name="otra.xlsx")
    queue.update_item(f"{request_id}:3", event="CODIGO_LEIDO", progress={"codigo": 215001})

    with QueueReader(queue.db_path, QUEUE).snapshot() as snapshot:
        assert snapshot.schema() == 3
        assert [request.request_id for request in snapshot.requests()] == [request_id]
        history = snapshot.history_after(0, 100)
        assert [row["event"] for row in history] == ["CREADO", "CREADO", "CREADO", "CODIGO_LEIDO"]
        assert all(row["item_uid"].startswith(request_id) for row in history)  # nada de la otra cola
        assert [row["hist_id"] for row in snapshot.history_after(history[1]["hist_id"], 2)] == [
            history[2]["hist_id"], history[3]["hist_id"]]
        items = snapshot.items([f"{request_id}:3", f"{request_id}:2", "no-existe", f"{request_id}:3"])
        assert [item.item_uid for item in items] == [f"{request_id}:3", f"{request_id}:2"]
        assert items[0].progress == {"codigo": 215001}


def test_lee_mientras_el_robot_tiene_una_escritura_abierta(tmp_path, clock):
    queue = _queue(tmp_path, clock)
    request_id = _load(queue, rows=1)
    writer = sqlite3.connect(queue.db_path, isolation_level=None)
    try:
        writer.execute("BEGIN IMMEDIATE")
        writer.execute("UPDATE queue_item SET tag = 'A MEDIAS' WHERE item_uid = ?", (f"{request_id}:2",))
        with QueueReader(queue.db_path, QUEUE).snapshot() as snapshot:
            (item,) = snapshot.items([f"{request_id}:2"])
        assert item.tag is None  # ve lo último confirmado, sin esperar ni bloquear al que escribe
        writer.execute("COMMIT")
    finally:
        writer.close()
    with QueueReader(queue.db_path, QUEUE).snapshot() as snapshot:
        assert snapshot.items([f"{request_id}:2"])[0].tag == "A MEDIAS"


def test_nunca_escribe_en_la_base(tmp_path, clock):
    queue = _queue(tmp_path, clock)
    _load(queue)
    before = queue.db_path.read_bytes()

    with QueueReader(queue.db_path, QUEUE).snapshot() as snapshot:
        snapshot.requests()
        with pytest.raises(sqlite3.OperationalError, match="readonly"):
            snapshot._connection.execute("DELETE FROM queue_item")

    assert queue.db_path.read_bytes() == before
    assert len(queue.items()) == 3


def test_si_la_base_no_existe_no_la_crea(tmp_path):
    path = tmp_path / "runtime" / "rpa00166.db"

    with pytest.raises(QueueNotFoundError), QueueReader(path, QUEUE).snapshot():
        pass

    assert not path.exists() and not path.parent.exists()


def test_el_ultimo_hist_id_no_baja_aunque_se_borren_filas(tmp_path, clock):
    """Para la misma base nunca baja: una marca del Control Room mayor solo puede venir de otra base."""
    queue = _queue(tmp_path, clock)
    request_id = _load(queue)
    queue.update_item(f"{request_id}:2", event="CODIGO_LEIDO", progress={"codigo": 215001})
    reader = QueueReader(queue.db_path, QUEUE)
    with reader.snapshot() as snapshot:
        assert snapshot.last_hist_id() == 4
    with closing(sqlite3.connect(queue.db_path)) as connection, connection:  # un borrado a mano, con su bitácora
        connection.execute("DELETE FROM item_history")
        connection.execute("DELETE FROM queue_item")
        connection.execute("DELETE FROM request")

    with reader.snapshot() as snapshot:
        assert snapshot.last_hist_id() == 4
        assert snapshot.history_after(0, 10) == []


def test_la_identidad_de_la_base_sigue_en_una_copia_y_cambia_si_la_base_se_crea_de_nuevo(tmp_path, clock):
    queue = _queue(tmp_path, clock)
    with QueueReader(queue.db_path, QUEUE).snapshot() as snapshot:
        assert (snapshot.db_id(), snapshot.last_hist_id()) == (None, 0)  # todavía sin bitácora
    request_id = _load(queue)
    with QueueReader(queue.db_path, QUEUE).snapshot() as snapshot:
        first = snapshot.db_id()
    assert first is not None and len(first) == 64
    queue.update_item(f"{request_id}:2", event="CODIGO_LEIDO", progress={"codigo": 215001})
    copy = tmp_path / "maquina nueva" / "cola.db"
    copy.parent.mkdir()
    with closing(sqlite3.connect(queue.db_path)) as source, closing(sqlite3.connect(copy)) as target:
        source.backup(target)  # como se lleva la cola a otra máquina

    for path in (queue.db_path, copy):
        with QueueReader(path, QUEUE).snapshot() as snapshot:
            assert (snapshot.db_id(), snapshot.last_hist_id()) == (first, 4)

    for path in queue.db_path.parent.glob("cola.db*"):  # la base se borra y el robot la crea de nuevo
        path.unlink()
    _load(_queue(tmp_path, clock))  # el mismo archivo, en el mismo instante: cambia el request_id al azar
    with QueueReader(queue.db_path, QUEUE).snapshot() as snapshot:
        assert snapshot.db_id() not in (None, first)
        assert snapshot.last_hist_id() == 3


def test_la_identidad_guardada_manda_sobre_la_primera_fila_de_la_bitacora(tmp_path, clock):
    """La guarda ``WorkQueue`` antes de borrar bitácora; sin ella (o en una base de la versión 2) se calcula."""
    queue = _queue(tmp_path, clock)
    _load(queue)
    with QueueReader(queue.db_path, QUEUE).snapshot() as snapshot:
        computed = snapshot.db_id()
    with closing(sqlite3.connect(queue.db_path)) as connection, connection:
        connection.execute("INSERT INTO queue_meta (key, value) VALUES ('db_id', 'identidad-guardada')")

    with QueueReader(queue.db_path, QUEUE).snapshot() as snapshot:
        assert snapshot.db_id() == "identidad-guardada" != computed
