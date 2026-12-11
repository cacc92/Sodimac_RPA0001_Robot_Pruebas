"""Instancia única: dos ejecuciones del mismo trabajo no corren a la vez.

El candado es un archivo bloqueado con ``msvcrt.locking``. Lo libera el sistema operativo si el
proceso muere, así que nunca queda «pegado» después de una caída o un reinicio.
"""

from __future__ import annotations

import contextlib
import os
from collections.abc import Iterator
from pathlib import Path

from rpa_core.errors import EXPCLASS02, SystemException

try:
    import msvcrt
except ImportError:  # pragma: no cover - fuera de Windows
    msvcrt = None  # type: ignore[assignment]


class AlreadyRunningError(SystemException):
    """Ya hay otra ejecución del mismo trabajo en curso."""

    code = "YA_EN_EJECUCION"
    expclass = EXPCLASS02
    retryable = True


@contextlib.contextmanager
def single_instance(lock_path: Path, *, what: str = "este trabajo") -> Iterator[None]:
    """Toma el candado ``lock_path`` o levanta ``AlreadyRunningError`` de inmediato (no espera)."""
    if msvcrt is None:  # pragma: no cover - fuera de Windows
        yield
        return
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    descriptor = os.open(lock_path, os.O_RDWR | os.O_CREAT)
    try:
        try:
            os.lseek(descriptor, 0, os.SEEK_SET)
            msvcrt.locking(descriptor, msvcrt.LK_NBLCK, 1)
        except OSError:
            raise AlreadyRunningError(f"Ya hay otra ejecución de {what} en curso", detail=str(lock_path)) from None
        try:
            yield
        finally:
            os.lseek(descriptor, 0, os.SEEK_SET)
            with contextlib.suppress(OSError):
                msvcrt.locking(descriptor, msvcrt.LK_UNLCK, 1)
    finally:
        os.close(descriptor)
