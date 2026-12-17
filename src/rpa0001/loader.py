"""Carga de la cola ficticia: una solicitud con N ítems inventados (código, producto, cantidad y precio).

No lee archivos ni correos: los datos se generan aquí, al azar, y nunca son datos de personas. Cada carga es
una solicitud nueva con su referencia ``R-AAAAMMDD-NNNN``, como en RPA00166.

Para probar los datos personales en el Control Room (contrato, «Datos personales»), cada ítem lleva en
``personal`` un teléfono **ficticio** que sale de su fila (``+56 9 0000 0001``, ``+56 9 0000 0002``…).

La tarea «personales» (``load_personal_request``) carga ítems con los mismos datos personales que lleva RPA0002
(teléfono, nombre, RUT y correo), todos a todas luces ficticios, y deja en el ``payload`` cómo debe terminar cada
uno (``resultado_previsto``): las filas impares, Completado; las pares, No Completado (EX-N01).
"""

from __future__ import annotations

import hashlib
import json
import random
import unicodedata
import uuid
from collections.abc import Sequence
from typing import Any

from rpa_core.queue import COMPLETED, EXCEPTION, NewItem, RequestRecord, WorkQueue

QUEUE_NAME = "RPA0001 - Cola de pruebas"
SOURCE = "simulada"
TAG_PENDING = "Por procesar"
LOADER = "CARGA"
PHONE, NAME, RUT, EMAIL = "Teléfono", "Nombre", "RUT", "Correo"
"""Nombres de los datos personales ficticios de cada ítem (``personal``), los mismos de RPA0002. La carga de
siempre lleva solo el teléfono; la tarea «personales», los cuatro."""
PLANNED = "resultado_previsto"
"""En el ``payload`` de los ítems de la tarea «personales»: cómo debe terminar el ítem (Completado o No Completado)."""
EMAIL_DOMAIN = "ejemplo.invalid"
"""``.invalid`` está reservado (RFC 2606): ningún correo con este dominio llega a una persona."""

FIRST_NAMES = (
    "Ana", "Benjamín", "Camila", "Diego", "Elena", "Felipe", "Gabriela", "Héctor", "Isidora", "Joaquín",
    "Josefa", "Martín", "Valentina", "Tomás", "Florencia", "Vicente", "Catalina", "Matías", "Antonia", "Sebastián",
)
SURNAMES = ("Prueba", "Ejemplo", "Muestra", "Ensayo", "Maqueta", "Borrador", "Simulacro", "Modelo")
"""Apellidos que no son de nadie: el nombre se ve ficticio a la primera."""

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


def rut_check_digit(number: int) -> str:
    """El dígito verificador de un RUT (módulo 11): de ``0`` a ``9`` o ``K``."""
    total, factor = 0, 2
    while number:
        number, digit = divmod(number, 10)
        total += digit * factor
        factor = 2 if factor == 7 else factor + 1
    rest = 11 - total % 11
    return {11: "0", 10: "K"}.get(rest, str(rest))


def fake_rut(row: int) -> str:
    """Un RUT a todas luces ficticio, con su dígito verificador: el número es la fila (``00.000.001-9``)."""
    digits = f"{row:08d}"
    return f"{digits[:2]}.{digits[2:5]}.{digits[5:]}-{rut_check_digit(row)}"


def _ascii(text: str) -> str:
    """``Joaquín`` → ``joaquin``: para el correo."""
    return "".join(char for char in unicodedata.normalize("NFKD", text) if not unicodedata.combining(char)).lower()


def fake_person(row: int, rng: random.Random) -> dict[str, str]:
    """Teléfono, nombre, RUT y correo inventados para la fila ``row``. El teléfono y el RUT salen de la fila, el
    nombre lleva apellidos que no son de nadie y el correo, un dominio que no existe: nunca son los de una persona."""
    first = rng.choice(FIRST_NAMES)
    surname, second = rng.sample(SURNAMES, 2)
    email = f"{_ascii(first)}.{_ascii(surname)}.{row:04d}@{EMAIL_DOMAIN}"
    return {PHONE: fake_phone(row), NAME: f"{first} {surname} {second}", RUT: fake_rut(row), EMAIL: email}


def planned_result(row: int) -> str:
    """Cómo termina el ítem de la fila ``row`` en la tarea «personales»: las impares Completado y las pares No
    Completado, así queda en excepción la mitad de la solicitud."""
    return COMPLETED if row % 2 else EXCEPTION


def _product(rng: random.Random) -> tuple[str, dict[str, Any]]:
    """El código de producto (la Key) y el ``payload`` de un ítem inventado."""
    code = f"P-{rng.randint(10_000, 99_999)}"
    return code, {"codigo": code, "producto": rng.choice(PRODUCTS), "cantidad": rng.randint(1, 24),
                  "precio": rng.randrange(990, 200_000, 10)}


def fake_items(count: int, rng: random.Random) -> list[NewItem]:
    """``count`` ítems inventados, numerados desde 1. La Key es un código de producto al azar y el teléfono
    ficticio de ``personal`` sale de la fila."""
    items = []
    for row in range(1, count + 1):
        code, payload = _product(rng)
        items.append(NewItem(row_number=row, key=code, payload=payload, tag=TAG_PENDING,
                             personal={PHONE: fake_phone(row)}))
    return items


def fake_personal_items(count: int, rng: random.Random) -> list[NewItem]:
    """``count`` ítems como los de ``fake_items``, con los cuatro datos personales ficticios en ``personal`` y cómo
    debe terminar cada uno en ``payload[PLANNED]``."""
    items = []
    for row in range(1, count + 1):
        code, payload = _product(rng)
        items.append(NewItem(row_number=row, key=code, payload={**payload, PLANNED: planned_result(row)},
                             tag=TAG_PENDING, personal=fake_person(row, rng)))
    return items


def load_fake_request(queue: WorkQueue, count: int, *, rng: random.Random | None = None) -> RequestRecord:
    """Registra una solicitud nueva con ``count`` ítems Pendiente, todo en una transacción."""
    return _add_request(queue, fake_items(count, rng or random.Random()), f"Cola ficticia de {count} ítems")


def load_personal_request(queue: WorkQueue, count: int, *, rng: random.Random | None = None) -> RequestRecord:
    """La tarea «personales»: una solicitud nueva con ``count`` ítems Pendiente con datos personales ficticios. La
    mitad debe terminar Completado y la otra No Completado (``planned_result``)."""
    return _add_request(queue, fake_personal_items(count, rng or random.Random()),
                        f"Cola ficticia con datos personales de {count} ítems")


def _add_request(queue: WorkQueue, items: Sequence[NewItem], source_name: str) -> RequestRecord:
    """La solicitud con sus ítems, en una transacción. Sus datos (``meta``) viajan al Control Room: solo la cantidad
    de ítems, nada de quién la cargó."""
    content = json.dumps([dict(item.payload) for item in items], ensure_ascii=False, sort_keys=True)
    digest = hashlib.sha256(f"{uuid.uuid4().hex}{content}".encode()).hexdigest()  # cada carga es distinta
    return queue.add_request(source=SOURCE, source_name=source_name, content_sha256=digest, items=items,
                             meta={"items": len(items)})
