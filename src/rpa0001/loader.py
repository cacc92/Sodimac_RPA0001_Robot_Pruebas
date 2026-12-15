"""Carga de la cola ficticia: una solicitud con N ítems inventados (código, producto, cantidad y precio).

No lee archivos ni correos: los datos se generan aquí, al azar, y nunca son datos de personas. Cada carga es
una solicitud nueva con su referencia ``R-AAAAMMDD-NNNN``, como en RPA00166.

Para probar los datos personales en el Control Room (contrato, «Datos personales»), cada ítem lleva en
``personal`` un teléfono **ficticio** que sale de su fila (``+56 9 0000 0001``, ``+56 9 0000 0002``…).
"""

from __future__ import annotations

import hashlib
import json
import random
import uuid

from rpa_core.queue import NewItem, RequestRecord, WorkQueue

QUEUE_NAME = "RPA0001 - Cola de pruebas"
SOURCE = "simulada"
TAG_PENDING = "Por procesar"
LOADER = "CARGA"
PHONE = "Teléfono"
"""Nombre del dato personal ficticio de cada ítem (``personal``)."""

PRODUCTS = (
    "Taladro percutor 650 W",
    "Pintura látex blanco 1 galón",
    "Set de llaves combinadas 12 piezas",
    "Escalera tijera de aluminio 5 peldaños",
    "Cerámica de piso 45 x 45 gris",
    "Manguera de jardín 15 m",
    "Ampolleta LED 9 W luz fría",
    "Huincha de medir 5 m",
    "Silicona transparente 280 ml",
    "Martillo carpintero 16 oz",
    "Caja organizadora 32 L",
    "Lijadora orbital 200 W",
    "Cortina roller blackout 120 x 165",
    "Tornillos para madera 6 x 1 1/4 (100 un.)",
    "Alargador 3 tomas 5 m",
    "Rodillo de pintura 23 cm",
    "Pegamento para cerámica 25 kg",
    "Guantes de trabajo talla L",
    "Carro de arrastre 80 kg",
    "Termo eléctrico 1,7 L",
)


def fake_phone(row: int) -> str:
    """Un teléfono a todas luces ficticio (``+56 9 0000 …``, con la fila): nunca el de una persona."""
    return f"+56 9 0000 {row:04d}"


def fake_items(count: int, rng: random.Random) -> list[NewItem]:
    """``count`` ítems inventados, numerados desde 1. La Key es un código de producto al azar y el teléfono
    ficticio de ``personal`` sale de la fila."""
    items = []
    for row in range(1, count + 1):
        code = f"P-{rng.randint(10_000, 99_999)}"
        payload = {"codigo": code, "producto": rng.choice(PRODUCTS), "cantidad": rng.randint(1, 24),
                   "precio": rng.randrange(990, 200_000, 10)}
        items.append(NewItem(row_number=row, key=code, payload=payload, tag=TAG_PENDING,
                             personal={PHONE: fake_phone(row)}))
    return items


def load_fake_request(queue: WorkQueue, count: int, *, rng: random.Random | None = None) -> RequestRecord:
    """Registra una solicitud nueva con ``count`` ítems Pendiente, todo en una transacción.

    Sus datos (``meta``) viajan al Control Room: solo la cantidad de ítems, nada de quién la cargó.
    """
    items = fake_items(count, rng or random.Random())
    content = json.dumps([dict(item.payload) for item in items], ensure_ascii=False, sort_keys=True)
    digest = hashlib.sha256(f"{uuid.uuid4().hex}{content}".encode()).hexdigest()  # cada carga es distinta
    return queue.add_request(source=SOURCE, source_name=f"Cola ficticia de {count} ítems", content_sha256=digest,
                             items=items, meta={"items": count})
