"""Lo que recibe el robot al partir (agente 3.0.0; ADR 0005 del Control Room).

El robot no lee nada de su máquina: ni ``.toml`` ni ``.env``, ni el entorno, ni el Administrador de credenciales
(regla del usuario, 22-12-2026). Cada vez que el agente de escritorio lo inicia, le escribe por su entrada estándar
una sola línea JSON y la cierra:

- ``control_room``: la dirección (``url``), el token del robot (``token``) y, si la máquina tiene una, su lista de
  certificados (``ca_bundle``);
- en una ejecución, además quién la pidió (``origin``), sus tareas (``tasks``) y sus credenciales (``credentials``:
  ``{nombre: {"user": ..., "secret": ..., "changed_at": ...}}``), que el Control Room entregó cifradas a la máquina para
  esa orden. ``changed_at`` (agente 3.1.0) es cuándo se guardó la clave en el Control Room.

Sus variables las pide el proceso al Control Room (``rpa_core.settings``). Si no hay línea (se inició sin el agente de
escritorio, por ejemplo desde una consola), el robot termina con ``NO_DESKTOP``. Este es el único módulo que lee la
entrada estándar del proceso; ``tests/unit/test_architecture.py`` revisa que nadie más lea el entorno ni archivos de
configuración.
"""

from __future__ import annotations

import json
import sys
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime
from typing import IO, Any
from urllib.parse import urlsplit

from rpa_core.errors import ConfigurationError
from rpa_core.logs import register_secret
from rpa_core.timeutil import from_iso

LINE_MAX = 512 * 1024
"""Lo más largo que se lee: caben 50 credenciales de 64 KB con holgura."""
SECRET_MAX = 64 * 1024
LOCAL_HOSTS = {"localhost", "127.0.0.1", "::1"}
NO_DESKTOP = ("Este robot se inicia desde el agente de escritorio de su máquina, que le entrega lo necesario para"
              " hablar con el Control Room: desde el agente 3.0.0 no lee su configuración de archivos. Ejecútelo desde"
              " el Control Room o desde el agente de escritorio.")


class BootstrapError(ConfigurationError):
    """No llegó la línea de arranque o no se puede usar; el mensaje es para la persona (y para el agente de escritorio,
    que lo muestra)."""


@dataclass(frozen=True)
class Credential:
    """Una credencial del robot: el usuario (si lleva) y la clave, que nunca se escribe en un registro."""

    user: str | None
    secret: str = field(repr=False)
    changed_at: datetime | None = None
    """Cuándo se guardó su clave en el Control Room (agente 3.1.0): así un robot que se bloqueó porque le rechazaron la
    clave sabe que alguien la cambió. ``None`` si el Control Room o el agente de escritorio son anteriores."""


@dataclass(frozen=True)
class Bootstrap:
    url: str
    token: str = field(repr=False)
    ca_bundle: str | None = None
    origin: str | None = None
    tasks: tuple[str, ...] | None = None
    """Las tareas que eligió el Control Room (``None``: no eligió, o no es una ejecución)."""
    credentials: Mapping[str, Credential] = field(default_factory=dict, repr=False)


def _url(value: Any) -> str:
    url = str(value or "").strip().rstrip("/")
    parts = urlsplit(url)
    if parts.scheme not in ("http", "https") or not parts.hostname:
        raise BootstrapError("La dirección del Control Room que entregó el agente de escritorio no sirve.")
    if parts.scheme == "http" and parts.hostname not in LOCAL_HOSTS:
        raise BootstrapError("El agente de escritorio entregó una dirección HTTP de otra máquina: el robot solo manda"
                             " su token por HTTPS (o a un Control Room en esta misma máquina).")
    return url


def _moment(value: Any) -> datetime | None:
    """Una fecha ISO con zona horaria, o ``None``: es informativa, una que no se entiende no impide partir."""
    if not isinstance(value, str):
        return None
    try:
        return from_iso(value)
    except ValueError:
        return None


def _credentials(value: Any) -> dict[str, Credential]:
    if value is None:
        return {}
    if not isinstance(value, dict):
        raise BootstrapError("Las credenciales que entregó el agente de escritorio no se pueden leer.")
    result: dict[str, Credential] = {}
    for name, item in value.items():
        if not isinstance(name, str) or not isinstance(item, dict):
            raise BootstrapError("Las credenciales que entregó el agente de escritorio no se pueden leer.")
        user, secret = item.get("user"), item.get("secret")
        if (user is not None and not isinstance(user, str)) or not isinstance(secret, str) or not secret \
                or len(secret) > SECRET_MAX:
            raise BootstrapError(f"La credencial {name[:64]} que entregó el agente de escritorio no se puede leer.")
        register_secret(secret)  # nunca sale en un registro
        result[name] = Credential(user, secret, _moment(item.get("changed_at")))
    return result


def parse(text: str) -> Bootstrap:
    """La línea de arranque ya leída; ``BootstrapError`` si no sirve."""
    if not text.strip():
        raise BootstrapError(NO_DESKTOP)
    try:
        data = json.loads(text)
    except ValueError:
        raise BootstrapError(NO_DESKTOP) from None
    control_room = data.get("control_room") if isinstance(data, dict) else None
    if not isinstance(control_room, dict):
        raise BootstrapError(NO_DESKTOP)
    token = str(control_room.get("token") or "").strip()
    if not token:
        raise BootstrapError("Falta el token del robot: conéctelo de nuevo desde el agente de escritorio.")
    register_secret(token)
    bundle = control_room.get("ca_bundle")
    tasks = data.get("tasks")
    if tasks is not None and (not isinstance(tasks, list) or not all(isinstance(task, str) for task in tasks)):
        raise BootstrapError("Las tareas que entregó el agente de escritorio no se pueden leer.")
    origin = data.get("origin")
    return Bootstrap(url=_url(control_room.get("url")), token=token,
                     ca_bundle=str(bundle) if isinstance(bundle, str) and bundle.strip() else None,
                     origin=str(origin)[:120] if isinstance(origin, str) and origin.strip() else None,
                     tasks=tuple(tasks) if tasks is not None else None,
                     credentials=_credentials(data.get("credentials")))


def read(stream: IO[str] | None = None) -> Bootstrap:
    """Lee la línea de arranque de la entrada estándar (una sola vez por proceso: después queda cerrada).

    Sin entrada, o con una consola (se inició a mano), ``BootstrapError`` con ``NO_DESKTOP``.
    """
    stream = sys.stdin if stream is None else stream
    if stream is None or stream.closed:
        raise BootstrapError(NO_DESKTOP)
    try:
        if stream.isatty():
            raise BootstrapError(NO_DESKTOP)
    except (AttributeError, ValueError, OSError):
        pass
    try:
        text = stream.readline(LINE_MAX)
    except (OSError, ValueError, UnicodeDecodeError):
        raise BootstrapError(NO_DESKTOP) from None
    return parse(text)
