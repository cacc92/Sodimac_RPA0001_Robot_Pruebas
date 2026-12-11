"""Configuración en TOML validada con pydantic.

- Un archivo por entorno: ``config/<entorno>.toml`` (dev, qa, prod). El entorno sale del argumento
  ``--env`` o de la variable ``RPA_ENV``.
- ``config/<entorno>.local.toml``, si existe, se aplica encima (tabla por tabla, clave por clave). Va
  fuera de git: ahí quedan los datos de cada instalación que no deben publicarse, como los correos.
- ``extra='forbid'``: una clave mal escrita es un error al arrancar, no un valor ignorado.
- Las horas van entre comillas ("20:00"): TOML rechaza 20:00 sin comillas.
"""

from __future__ import annotations

import os
import re
import tomllib
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from pydantic import BaseModel, ConfigDict, ValidationError

from rpa_core.errors import ConfigurationError

_ENV_PATTERN = re.compile(r"^[a-z][a-z0-9_-]{0,19}$")


class StrictModel(BaseModel):
    """Base de toda configuración: inmutable y sin claves desconocidas."""

    model_config = ConfigDict(extra="forbid", frozen=True)


def resolve_env(env: str | None = None) -> str:
    value = (env or os.environ.get("RPA_ENV") or "dev").strip().lower()
    if not _ENV_PATTERN.match(value):
        raise ConfigurationError(f"Nombre de entorno inválido: {value!r}")
    return value


def config_file(config_dir: Path, env: str | None = None) -> Path:
    return config_dir / f"{resolve_env(env)}.toml"


def local_file(config_dir: Path, env: str | None = None) -> Path:
    """``<entorno>.local.toml``: valores de esta instalación que no van a git (ver ``load_settings``)."""
    return config_dir / f"{resolve_env(env)}.local.toml"


def load_settings[T: BaseModel](model: type[T], path: Path, *, overrides: Sequence[Path] = ()) -> T:
    """Lee ``path``, le aplica encima cada archivo de ``overrides`` que exista y valida el resultado
    contra ``model``. Cualquier problema es ``ConfigurationError``."""
    data = _read_toml(path)
    applied = [path]
    for extra in overrides:
        if extra.is_file():
            data = _merge(data, _read_toml(extra))
            applied.append(extra)
    try:
        return model.model_validate(data)
    except ValidationError as exc:
        problems = "; ".join(
            f"{'.'.join(str(part) for part in error['loc'])}: {error['msg']}" for error in exc.errors()
        )
        where = " + ".join(str(file) for file in applied)
        raise ConfigurationError(f"Configuración inválida en {where}", detail=problems) from exc


def _read_toml(path: Path) -> dict[str, Any]:
    """Lee un TOML en UTF-8, con o sin BOM (el Bloc de notas puede agregarlo)."""
    try:
        return tomllib.loads(path.read_text(encoding="utf-8-sig"))
    except FileNotFoundError as exc:
        raise ConfigurationError(f"No existe el archivo de configuración {path}") from exc
    except UnicodeDecodeError as exc:
        raise ConfigurationError(f"El archivo {path} no está guardado en UTF-8",
                                 detail="guárdelo con codificación UTF-8 (Bloc de notas: Guardar como)") from exc
    except OSError as exc:
        raise ConfigurationError(f"No se pudo leer el archivo de configuración {path}", detail=str(exc)) from exc
    except tomllib.TOMLDecodeError as exc:
        raise ConfigurationError(f"El archivo {path} no es TOML válido", detail=str(exc)) from exc


def _merge(base: dict[str, Any], extra: dict[str, Any]) -> dict[str, Any]:
    """Copia de ``base`` con ``extra`` encima: las tablas se combinan; el resto se reemplaza."""
    merged = dict(base)
    for key, value in extra.items():
        current = merged.get(key)
        merged[key] = _merge(current, value) if isinstance(current, dict) and isinstance(value, dict) else value
    return merged
