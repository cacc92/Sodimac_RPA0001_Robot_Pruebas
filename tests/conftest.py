"""Fixtures comunes de las pruebas."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from rpa_core.timeutil import FixedClock


@pytest.fixture
def clock() -> FixedClock:
    return FixedClock(datetime(2026, 11, 19, 12, 0, tzinfo=UTC))
