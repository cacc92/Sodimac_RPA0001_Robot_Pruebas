"""La configuración del proceso, que vive en el Control Room (agente 3.0.0; ADR 0005 del Control Room).

Cada proceso declara en su código qué variables y qué credenciales necesita (``Declaration``), sin valores. El agente
la informa en su latido (``process.config``, con su huella) y el Control Room guarda los valores: uno para todas las
máquinas del robot y, si hace falta, uno propio de una máquina. Al partir, el proceso pide sus variables
(``POST /variables``, ``load_variables``) y recibe sus credenciales en la línea de arranque (``rpa_core.bootstrap``).

Qué es variable y qué queda en el código: es variable todo lo que cambia entre ambientes o máquinas, o que operaciones
puede tener que cambiar sin publicar código (direcciones, rutas, cuentas, destinatarios, límites, marcas). Queda en el
código lo que es parte del proceso y cambia solo con él. Ninguna dirección, ruta, cuenta ni clave tiene valor por
omisión.
"""

from __future__ import annotations

import hashlib
import json
import re
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any, Literal, Protocol

from rpa_core.bootstrap import Bootstrap, Credential
from rpa_core.errors import ConfigurationError, SystemException

NAME = re.compile(r"^[A-Z][A-Z0-9_]{0,63}$")
"""El nombre de una variable o de una credencial: mayúsculas, números y guiones bajos (``SPF_URL``)."""
Kind = Literal["texto", "numero", "si_no"]


def _default_text(kind: str, value: Any) -> str | None:
    if value is None:
        return None
    if kind == "si_no":
        return "true" if value else "false"
    return str(value)


@dataclass(frozen=True)
class Variable:
    """Una variable que el proceso necesita."""

    name: str
    description: str
    type: Kind = "texto"
    required: bool = True
    default: str | int | float | bool | None = None
    """Solo para lo que no depende del ambiente: nunca una dirección, una ruta, una cuenta ni una clave."""
    origin: str | None = None
    """De dónde leía el robot este valor antes de la 3.0.0 (para «Pasar la configuración al Control Room»):
    ``toml:config/{entorno}.toml:tabla.clave``, ``env:credenciales/.env:CLAVE`` o ``credencial:<destino>``."""

    def contract(self) -> dict[str, Any]:
        data: dict[str, Any] = {"type": self.type, "description": self.description, "required": self.required}
        default = _default_text(self.type, self.default)
        if default is not None:
            data["default"] = default
        if self.origin:
            data["origin"] = self.origin
        return data


@dataclass(frozen=True)
class Secret:
    """Una credencial que el proceso necesita: un usuario (si lleva) y una clave."""

    name: str
    description: str
    with_user: bool = True
    required: bool = True
    user_origin: str | None = None
    secret_origin: str | None = None

    def contract(self) -> dict[str, Any]:
        data: dict[str, Any] = {"description": self.description, "with_user": self.with_user,
                                "required": self.required}
        if self.user_origin:
            data["user_origin"] = self.user_origin
        if self.secret_origin:
            data["secret_origin"] = self.secret_origin
        return data


@dataclass(frozen=True)
class Declaration:
    """Lo que el proceso declara de su configuración: sus variables y sus credenciales, sin valores."""

    variables: tuple[Variable, ...] = ()
    credentials: tuple[Secret, ...] = ()
    _contract: dict[str, Any] = field(init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        names = [item.name for item in (*self.variables, *self.credentials)]
        bad = [name for name in names if not NAME.match(name)]
        if bad:
            raise ConfigurationError(f"Nombre de configuración no válido: {bad[0]} (mayúsculas, números y guiones"
                                     " bajos)")
        repeated = sorted({name for name in names if names.count(name) > 1})
        if repeated:
            raise ConfigurationError(f"El nombre {repeated[0]} está declarado dos veces")
        object.__setattr__(self, "_contract", {
            "variables": {item.name: item.contract() for item in self.variables},
            "credentials": {item.name: item.contract() for item in self.credentials},
        })

    def contract(self) -> dict[str, Any]:
        """``process.config`` del latido y de ``POST /variables``."""
        return {"variables": dict(self._contract["variables"]), "credentials": dict(self._contract["credentials"])}

    def fingerprint(self) -> str:
        """``process.config_hash``: SHA-256 de la declaración (JSON ordenado)."""
        text = json.dumps(self._contract, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(text.encode("utf-8")).hexdigest()


class Poster(Protocol):
    def post(self, resource: str, body: dict[str, Any]) -> dict[str, Any]: ...


RETRY_DELAYS_S = (1.0, 3.0)
"""Cuánto se espera antes de pedir de nuevo las variables: lo mismo que ``rpa_core.central`` con una escritura."""


def load_variables(client: Poster, declaration: Declaration, *,
                   sleep: Callable[[float], None] = time.sleep) -> dict[str, Any]:
    """Las variables del proceso en esta máquina, ya con su tipo (``POST /variables``).

    Es lo primero que una ejecución le pide al Control Room. Si no responde, insiste al segundo y a los 3 segundos: un
    corte de un instante no deja al robot sin partir.

    ``ConfigurationError`` si falta una obligatoria o una no cumple su tipo: el robot no trabaja sin su configuración,
    y el mensaje dice cuáles completar en el Control Room.
    """
    body = {"config_hash": declaration.fingerprint(), "config": declaration.contract()}
    for delay in (*RETRY_DELAYS_S, None):
        try:
            answer = client.post("variables", body)
            break
        except SystemException as error:
            if delay is None or not error.retryable:  # el token no sirve, o el pedido está mal: insistir no lo arregla
                raise
            sleep(delay)
    missing = [str(name) for name in answer.get("missing") or []]
    invalid = [str(name) for name in answer.get("invalid") or []]
    if missing or invalid:
        parts = []
        if missing:
            parts.append(f"faltan {', '.join(missing)}")
        if invalid:
            parts.append(f"no cumplen su tipo {', '.join(invalid)}")
        raise ConfigurationError(f"Le falta configuración en el Control Room: {'; '.join(parts)}. Complétela en"
                                 " «Variables» del robot.")
    values = answer.get("variables")
    if not isinstance(values, dict):
        raise ConfigurationError("El Control Room respondió las variables sin la lista «variables»")
    return dict(values)


def credentials_for(bootstrap: Bootstrap, declaration: Declaration) -> dict[str, Credential]:
    """Las credenciales que llegaron en la línea de arranque; ``ConfigurationError`` si falta una obligatoria."""
    missing = [item.name for item in declaration.credentials
               if item.required and item.name not in bootstrap.credentials]
    if missing:
        raise ConfigurationError(f"Le faltan credenciales en el Control Room: {', '.join(missing)}. Complételas en"
                                 " «Credenciales» del robot.")
    declared = {item.name for item in declaration.credentials}
    return {name: value for name, value in bootstrap.credentials.items() if name in declared}


def typed(values: Mapping[str, Any], name: str, default: Any = None) -> Any:
    """Un valor de ``load_variables`` (o ``default`` si el Control Room no mandó uno: era opcional)."""
    return values.get(name, default)
