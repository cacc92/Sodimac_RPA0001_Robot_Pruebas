"""Utilidades de SQLite compartidas por el framework."""

from __future__ import annotations

import sqlite3
from pathlib import Path


def open_read_only(db_path: Path, *, timeout_s: float = 10) -> sqlite3.Connection:
    """Abre una base SQLite en solo lectura: ``mode=ro`` y, además, ``PRAGMA query_only``.

    Sirve con la base en WAL mientras otro proceso la tiene abierta o está escribiendo: los lectores no
    bloquean al que escribe y leen lo último confirmado. Nunca cambia la base (cualquier escritura falla
    con «attempt to write a readonly database»). Quien llama debe revisar antes que el archivo exista:
    con ``mode=ro`` SQLite no lo crea y falla al abrirlo.
    """
    uri = f"{db_path.resolve().as_uri()}?mode=ro"
    connection = sqlite3.connect(uri, uri=True, timeout=timeout_s, isolation_level=None)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA query_only = ON")
    return connection


def has_table(connection: sqlite3.Connection, name: str) -> bool:
    row = connection.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?", (name,)).fetchone()
    return row is not None
