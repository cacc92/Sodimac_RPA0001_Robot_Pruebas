"""La carga de la cola ficticia: solicitudes nuevas con ítems inventados."""

from __future__ import annotations

import json
import random
import re
from pathlib import Path

from rpa0001.loader import (
    EMAIL,
    FIRST_NAMES,
    NAME,
    PHONE,
    PLANNED,
    PRODUCTS,
    QUEUE_NAME,
    RUT,
    SURNAMES,
    TAG_PENDING,
    fake_items,
    fake_personal_items,
    fake_rut,
    load_fake_request,
    load_personal_request,
    rut_check_digit,
)
from rpa_core.queue import COMPLETED, EXCEPTION, PENDING, WorkQueue


def test_carga_una_solicitud_con_items_ficticios_pendientes(tmp_path: Path):
    queue = WorkQueue(tmp_path / "rpa0001.db", QUEUE_NAME)
    request = load_fake_request(queue, 4, rng=random.Random(3))
    assert request.request_ref.startswith("R-") and request.source == "simulada"
    assert request.source_name == "Cola ficticia de 4 ítems"
    assert request.meta == {"items": 4}  # viaja al Control Room: nada de quién la cargó
    items = queue.items(request_id=request.request_id)
    assert [item.row_number for item in items] == [1, 2, 3, 4]
    assert {item.status for item in items} == {PENDING} and {item.tag for item in items} == {TAG_PENDING}
    for item in items:
        assert item.key == item.payload["codigo"] and item.payload["producto"] in PRODUCTS
        assert set(item.payload) == {"codigo", "producto", "cantidad", "precio"}  # sin datos de personas
        assert 1 <= item.payload["cantidad"] <= 24 and item.payload["precio"] % 10 == 0


def test_cada_carga_es_una_solicitud_distinta(tmp_path: Path):
    queue = WorkQueue(tmp_path / "rpa0001.db", QUEUE_NAME)
    first = load_fake_request(queue, 2, rng=random.Random(1))
    second = load_fake_request(queue, 2, rng=random.Random(1))  # mismos datos
    assert first.request_ref != second.request_ref and first.content_sha256 != second.content_sha256


def test_los_datos_salen_de_la_semilla():
    assert [item.payload for item in fake_items(3, random.Random(5))] == [
        item.payload for item in fake_items(3, random.Random(5))]


def test_cada_item_lleva_un_telefono_ficticio_en_personal(tmp_path: Path):
    """Para probar los datos personales en el Control Room: un teléfono a todas luces ficticio, según la fila."""
    queue = WorkQueue(tmp_path / "rpa0001.db", QUEUE_NAME)
    request = load_fake_request(queue, 3, rng=random.Random(3))
    items = queue.items(request_id=request.request_id)
    assert [item.personal for item in items] == [{PHONE: "+56 9 0000 0001"}, {PHONE: "+56 9 0000 0002"},
                                                 {PHONE: "+56 9 0000 0003"}]
    assert all(item.personal[PHONE] not in str(item.payload) for item in items)  # el payload no lo lleva


def test_la_tarea_personales_carga_los_cuatro_datos_personales_ficticios(tmp_path: Path):
    """Teléfono, nombre, RUT y correo, como RPA0002, a todas luces ficticios y nunca en el ``payload``."""
    queue = WorkQueue(tmp_path / "rpa0001.db", QUEUE_NAME)
    request = load_personal_request(queue, 4, rng=random.Random(3))
    assert request.source_name == "Cola ficticia con datos personales de 4 ítems" and request.meta == {"items": 4}
    items = queue.items(request_id=request.request_id)
    assert {item.status for item in items} == {PENDING} and {item.tag for item in items} == {TAG_PENDING}
    for item in items:
        row, personal = item.row_number, item.personal
        assert list(personal) == [PHONE, NAME, RUT, EMAIL]
        assert personal[PHONE] == f"+56 9 0000 {row:04d}" and personal[RUT] == fake_rut(row)
        first, *surnames = personal[NAME].split()
        assert first in FIRST_NAMES and len(surnames) == 2 and set(surnames) <= set(SURNAMES)
        assert personal[EMAIL].isascii() and personal[EMAIL].endswith(f".{row:04d}@ejemplo.invalid")
        assert set(item.payload) == {"codigo", "producto", "cantidad", "precio", PLANNED}
        payload = json.dumps(item.payload, ensure_ascii=False)
        assert not any(value in payload for value in personal.values())  # los datos personales van aparte
    assert [item.payload[PLANNED] for item in items] == [COMPLETED, EXCEPTION, COMPLETED, EXCEPTION]


def test_el_rut_ficticio_lleva_su_digito_verificador():
    assert [rut_check_digit(number) for number in (12_345_678, 11_111_111, 6, 31, 1)] == ["5", "1", "K", "0", "9"]
    assert fake_rut(1) == "00.000.001-9" and fake_rut(10_000) == "00.010.000-5"
    assert all(re.fullmatch(r"00\.0\d{2}\.\d{3}-[0-9K]", fake_rut(row)) for row in range(1, 10_001))


def test_la_carga_con_datos_personales_sale_de_la_semilla():
    assert [(item.payload, item.personal) for item in fake_personal_items(3, random.Random(5))] == [
        (item.payload, item.personal) for item in fake_personal_items(3, random.Random(5))]
