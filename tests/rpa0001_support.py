"""Piezas compartidas por las pruebas de RPA0001: la línea de arranque, la configuración en una carpeta temporal y la
simulación guionada."""

from __future__ import annotations

import json
import random
from collections.abc import Iterable
from pathlib import Path
from typing import Any

from rpa0001.loader import QUEUE_NAME, load_fake_request
from rpa0001.settings import Settings, SimulationSettings, defaults, load
from rpa0001.worker import Simulator
from rpa_core.bootstrap import parse
from rpa_core.queue import WorkQueue
from tests.fake_control_room import TOKEN

TEST_VARIABLES = {"ITEMS_POR_CARGA": "5", "SEGUNDOS_MIN": "0", "SEGUNDOS_MAX": "0"}
"""Lo que el Control Room falso tiene de las variables de RPA0001 en las pruebas (sin demora por ítem)."""


def start_line(url: str, token: str = TOKEN, *, origin: str | None = None, tasks: list[str] | None = None,
               credentials: dict[str, dict[str, Any]] | None = None) -> str:
    """La línea de arranque que entrega el agente de escritorio (``rpa_core.bootstrap``)."""
    data: dict[str, Any] = {"control_room": {"url": url, "token": token}}
    if origin is not None:
        data["origin"] = origin
    if tasks is not None:
        data["tasks"] = tasks
    if credentials is not None:
        data["credentials"] = credentials
    return json.dumps(data) + "\n"


def settings_for(folder: Path, url: str, values: dict[str, Any] | None = None) -> Settings:
    """La configuración de RPA0001 con las carpetas de trabajo en ``folder``, sin pedir nada al Control Room."""
    return load(parse(start_line(url)), lambda _control: {**defaults(), **(values or {})}, base=folder)


class ScriptedSimulator(Simulator):
    """Devuelve los resultados en el orden dado, sin demora; después de la lista, todo sale bien."""

    def __init__(self, outcomes: Iterable[str] = (), *, max_attempts: int = 3) -> None:
        super().__init__(SimulationSettings(segundos_min=0, segundos_max=0, max_intentos=max_attempts),
                         rng=random.Random(1))
        self.outcomes = list(outcomes)

    def work(self) -> float:
        return 0.0

    def outcome(self) -> str:
        return self.outcomes.pop(0) if self.outcomes else "ok"


def loaded_queue(db: Path, count: int = 3) -> tuple[WorkQueue, str]:
    """Una cola con una solicitud ficticia de ``count`` ítems; devuelve la cola y el ``request_id``."""
    queue = WorkQueue(db, QUEUE_NAME, actor="ROBOT")
    request = load_fake_request(queue, count, rng=random.Random(7))
    return queue, request.request_id
