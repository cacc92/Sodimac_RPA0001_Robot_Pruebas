"""La carga de la cola ficticia: solicitudes nuevas con ítems inventados."""

from __future__ import annotations

import random
from pathlib import Path

from rpa0001.loader import PRODUCTS, QUEUE_NAME, TAG_PENDING, fake_items, load_fake_request
from rpa_core.queue import PENDING, WorkQueue


def test_carga_una_solicitud_con_items_ficticios_pendientes(tmp_path: Path):
    queue = WorkQueue(tmp_path / "rpa0001.db", QUEUE_NAME)
    request = load_fake_request(queue, 4, requested_by="ana@SRV-RPA03", rng=random.Random(3))
    assert request.request_ref.startswith("R-") and request.source == "simulada"
    assert request.source_name == "Cola ficticia de 4 ítems"
    assert request.meta == {"items": 4, "cargada_por": "ana@SRV-RPA03"}
    items = queue.items(request_id=request.request_id)
    assert [item.row_number for item in items] == [1, 2, 3, 4]
    assert {item.status for item in items} == {PENDING} and {item.tag for item in items} == {TAG_PENDING}
    for item in items:
        assert item.key == item.payload["codigo"] and item.payload["producto"] in PRODUCTS
        assert set(item.payload) == {"codigo", "producto", "cantidad", "precio"}  # sin datos de personas
        assert 1 <= item.payload["cantidad"] <= 24 and item.payload["precio"] % 10 == 0


def test_cada_carga_es_una_solicitud_distinta(tmp_path: Path):
    queue = WorkQueue(tmp_path / "rpa0001.db", QUEUE_NAME)
    first = load_fake_request(queue, 2, requested_by="ana", rng=random.Random(1))
    second = load_fake_request(queue, 2, requested_by="ana", rng=random.Random(1))  # mismos datos
    assert first.request_ref != second.request_ref and first.content_sha256 != second.content_sha256


def test_los_datos_salen_de_la_semilla():
    assert [item.payload for item in fake_items(3, random.Random(5))] == [
        item.payload for item in fake_items(3, random.Random(5))]
