"""Piezas compartidas por las pruebas de RPA0001: configuración en una carpeta temporal y simulación guionada."""

from __future__ import annotations

import random
from collections.abc import Iterable
from pathlib import Path

from rpa0001.loader import QUEUE_NAME, load_fake_request
from rpa0001.settings import SimulationSettings
from rpa0001.worker import Simulator
from rpa_core.queue import WorkQueue

DEV_TOML = """environment = "dev"

[paths]
runtime_dir = "runtime"
logs_dir = "logs"

[simulacion]
items_por_carga = 5
segundos_min = 0
segundos_max = 0
"""


def write_config(folder: Path, extra: str = "") -> Path:
    """``folder/config/dev.toml`` (y ``dev.local.toml`` si hay ``extra``); devuelve la carpeta de configuración."""
    config = folder / "config"
    config.mkdir(parents=True, exist_ok=True)
    (config / "dev.toml").write_text(DEV_TOML, encoding="utf-8")
    if extra:
        (config / "dev.local.toml").write_text(extra, encoding="utf-8")
    return config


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
    request = load_fake_request(queue, count, requested_by="prueba@equipo", rng=random.Random(7))
    return queue, request.request_id
