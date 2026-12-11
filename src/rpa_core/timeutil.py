"""Fechas y horas: todo instante se maneja en UTC y se muestra en la hora de Chile.

Usar siempre un ``Clock`` inyectable, para que las pruebas controlen el tiempo.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Protocol
from zoneinfo import ZoneInfo

SANTIAGO = ZoneInfo("America/Santiago")


class Clock(Protocol):
    def now(self) -> datetime:
        """Instante actual, con zona horaria UTC."""
        ...


class SystemClock:
    def now(self) -> datetime:
        return datetime.now(UTC)


class FixedClock:
    """Reloj controlable para pruebas."""

    def __init__(self, start: datetime) -> None:
        if start.tzinfo is None:
            raise ValueError("FixedClock necesita una fecha con zona horaria")
        self._now = start.astimezone(UTC)

    def now(self) -> datetime:
        return self._now

    def advance(self, **delta: float) -> datetime:
        self._now += timedelta(**delta)
        return self._now


def to_iso(moment: datetime) -> str:
    """ISO 8601 en UTC con sufijo Z, a segundos."""
    if moment.tzinfo is None:
        raise ValueError("Se esperaba una fecha con zona horaria")
    return moment.astimezone(UTC).isoformat(timespec="seconds").replace("+00:00", "Z")


def from_iso(text: str) -> datetime:
    moment = datetime.fromisoformat(text.replace("Z", "+00:00"))
    if moment.tzinfo is None:
        raise ValueError(f"Fecha sin zona horaria: {text}")
    return moment.astimezone(UTC)


def to_local(moment: datetime, tz: ZoneInfo = SANTIAGO) -> datetime:
    return moment.astimezone(tz)
