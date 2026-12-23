"""El framework no depende del proceso: ``rpa_core`` nunca importa ``rpa0001``. Y desde el agente 3.0.0 el robot
no lee nada de su máquina: ni el entorno, ni archivos de configuración, ni el Administrador de credenciales."""

from __future__ import annotations

import ast
from pathlib import Path

SRC = Path(__file__).resolve().parents[2] / "src"


def imported_modules(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"))
    found: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            found.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            found.add(node.module)
    return found


def test_rpa_core_no_conoce_al_proceso_ni_al_navegador():
    for path in (SRC / "rpa_core").rglob("*.py"):
        modules = imported_modules(path)
        assert not any(name.startswith(("rpa0001", "rpa00166", "rpa_apps", "playwright")) for name in modules), path


FORBIDDEN_MODULES = ("tomllib", "dotenv", "keyring", "win32cred")
"""Leer configuración o credenciales de la máquina: desde el agente 3.0.0 vienen del Control Room (ADR 0005)."""


def environment_reads(path: Path) -> list[int]:
    """Las líneas que leen el entorno del proceso (``os.environ`` u ``os.getenv``)."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    found = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute) and node.attr in ("environ", "getenv", "environb") \
                and isinstance(node.value, ast.Name) and node.value.id == "os":
            found.append(node.lineno)
    return found


def test_el_robot_no_lee_su_configuracion_de_la_maquina():
    """Regla del usuario (22-12-2026): las variables de entorno viven en el Control Room, nunca en un .toml ni en un
    .env, y el robot se las pide. Lo único que recibe de su máquina es la línea de arranque (``rpa_core.bootstrap``)."""
    for path in SRC.rglob("*.py"):
        modules = imported_modules(path)
        assert not any(name.split(".")[0] in FORBIDDEN_MODULES for name in modules), path
        assert environment_reads(path) == [], path
        assert "CredRead" not in path.read_text(encoding="utf-8"), path
