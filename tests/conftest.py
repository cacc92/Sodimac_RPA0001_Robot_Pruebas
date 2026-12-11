"""Fixtures comunes de las pruebas."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from rpa_core.secrets import MemoryCredentialStore
from rpa_core.timeutil import FixedClock
from tests.support import TEST_PASSWORD, TEST_TARGET, TEST_USER


@pytest.fixture
def clock() -> FixedClock:
    return FixedClock(datetime(2026, 11, 19, 12, 0, tzinfo=UTC))


@pytest.fixture
def credentials(clock: FixedClock) -> MemoryCredentialStore:
    store = MemoryCredentialStore(clock=clock)
    store.set(TEST_TARGET, TEST_USER, TEST_PASSWORD)
    return store
