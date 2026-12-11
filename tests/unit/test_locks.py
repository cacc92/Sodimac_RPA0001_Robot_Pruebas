"""Instancia única."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

from rpa_core.locks import AlreadyRunningError, single_instance


@pytest.mark.skipif(sys.platform != "win32", reason="el candado usa msvcrt: solo funciona en Windows")
def test_una_segunda_ejecucion_no_puede_tomar_el_candado(tmp_path: Path) -> None:
    lock = tmp_path / "carga.lock"
    with single_instance(lock), pytest.raises(AlreadyRunningError, match="otra ejecución"), single_instance(lock):
        pass  # pragma: no cover - no debe llegar aquí
    with single_instance(lock):  # liberado al salir
        pass
