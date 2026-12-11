"""El framework no depende del proceso: ``rpa_core`` nunca importa ``rpa0001``."""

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
