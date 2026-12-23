"""Comandos de operación reutilizables por cualquier proceso.

``run_command`` ejecuta un comando con códigos de salida estables, para que el monitoreo pueda distinguirlos.

Copia de ``rpa_core.cli`` del robot RPA00166, sin los comandos del bloqueo de ingreso (``login-gate``), que dependen
del navegador. Desde el agente 3.0.0 tampoco trae ``secrets``: el robot no guarda ni lee credenciales en su máquina
(viven en el Control Room y llegan en la línea de arranque, ``rpa_core.bootstrap``).
"""

from __future__ import annotations

import argparse
import getpass
import logging
import os
import socket
import sys
from collections.abc import Callable

from rpa_core.errors import EXPCLASS01, LoginBlockedError, RpaError, SystemException
from rpa_core.logs import mask

log = logging.getLogger(__name__)

EXIT_OK = 0
EXIT_ERROR = 1
"""Error de negocio u otro error del framework sin EXPCLASS."""
EXIT_EXPCLASS01 = 2
EXIT_EXPCLASS02 = 3
EXIT_LOGIN_BLOCKED = 4
EXIT_BAD_INPUT = 5
EXIT_NOT_CERTIFIED = 6
"""La aplicación cargó, pero sin formulario de ingreso o con una versión no certificada."""
EXIT_UNEXPECTED = 70
EXIT_INTERRUPTED = 130

Handler = Callable[[argparse.Namespace], int]


def exit_code_for(error: RpaError) -> int:
    if isinstance(error, LoginBlockedError):
        return EXIT_LOGIN_BLOCKED
    if isinstance(error, SystemException):
        return EXIT_EXPCLASS01 if error.expclass == EXPCLASS01 else EXIT_EXPCLASS02
    return EXIT_ERROR


def run_command(handler: Handler, args: argparse.Namespace, *, command_name: str) -> int:
    """Ejecuta un comando. Todo mensaje de error pasa por el enmascarador antes de salir."""
    try:
        return int(handler(args))
    except RpaError as error:
        label = error.code + (f" · {error.expclass}" if isinstance(error, SystemException) else "")
        print(mask(f"ERROR [{label}] {error}"), file=sys.stderr)
        log.error("El comando %s terminó con error: %s", command_name, error, extra={"ctx": {"codigo": error.code}})
        return exit_code_for(error)
    except KeyboardInterrupt:
        print("Cancelado.", file=sys.stderr)
        return EXIT_INTERRUPTED
    except Exception as error:  # el detalle queda en el log, enmascarado
        log.exception("Error no controlado en el comando %s", command_name)
        print(mask(f"ERROR [NO_CONTROLADO] {type(error).__name__}: {error}"), file=sys.stderr)
        return EXIT_UNEXPECTED


def operator_identity() -> str:
    """Usuario de Windows que ejecuta el comando y equipo, para la auditoría."""
    try:
        user = os.getlogin()
    except OSError:
        user = getpass.getuser()
    return f"{user}@{socket.gethostname()}"
