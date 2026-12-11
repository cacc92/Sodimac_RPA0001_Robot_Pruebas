"""Comandos de operación reutilizables por cualquier proceso.

Cada proceso los agrega a su propia línea de comandos indicando cómo obtener el almacén de
credenciales y el nombre real de una credencial a partir de un alias (por ejemplo ``CONTROL_ROOM`` →
``RPA0001/ControlRoom``). ``run_command`` ejecuta un comando con códigos de salida estables, para que el
monitoreo pueda distinguirlos.

Copia de ``rpa_core.cli`` del robot RPA00166, sin los comandos del bloqueo de ingreso (``login-gate``),
que dependen del navegador.
"""

from __future__ import annotations

import argparse
import getpass
import logging
import os
import socket
import sys
from collections.abc import Callable
from typing import Any

from rpa_core.errors import EXPCLASS01, LoginBlockedError, RpaError, SystemException
from rpa_core.logs import mask
from rpa_core.secrets import CredentialStore
from rpa_core.timeutil import to_local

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

StoreFactory = Callable[[argparse.Namespace], CredentialStore]
TargetResolver = Callable[[argparse.Namespace, str], str]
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


def add_secret_commands(commands: Any, *, store_factory: StoreFactory, resolve_target: TargetResolver) -> None:
    """Agrega ``secrets set|check|delete <alias>``."""
    parser = commands.add_parser("secrets", help="credenciales del robot en el Administrador de credenciales")
    actions = parser.add_subparsers(dest="secrets_action", required=True, metavar="acción")
    set_parser = actions.add_parser("set", help="guarda usuario y clave; la clave se pide sin mostrarla")
    set_parser.add_argument("alias", help="alias de la credencial, por ejemplo SPF")
    set_parser.add_argument("--usuario", required=True)
    actions.add_parser("check", help="muestra el usuario y la fecha de actualización, nunca la clave").add_argument(
        "alias"
    )
    actions.add_parser("delete", help="borra la credencial").add_argument("alias")
    parser.set_defaults(handler=lambda args: _run_secrets(args, store_factory, resolve_target))


def _run_secrets(args: argparse.Namespace, store_factory: StoreFactory, resolve_target: TargetResolver) -> int:
    target = resolve_target(args, args.alias)
    store = store_factory(args)
    if args.secrets_action == "set":
        password = getpass.getpass(f"Clave para {target} (no se muestra): ")
        if password != getpass.getpass("Repita la clave: "):
            print("Las claves no coinciden; no se guardó nada.")
            return EXIT_BAD_INPUT
        store.set(target, args.usuario, password)
        print(f"Credencial {target} guardada para el usuario {args.usuario}.")
        return EXIT_OK
    if args.secrets_action == "check":
        credential = store.get(target)
        written = f"{to_local(credential.last_written):%Y-%m-%d %H:%M}" if credential.last_written else "sin fecha"
        print(f"{target}: usuario {credential.username}, actualizada el {written} (hora de Chile).")
        return EXIT_OK
    store.delete(target)
    print(f"Credencial {target} borrada.")
    return EXIT_OK
