"""Logs en JSON lines con enmascarado de secretos.

Uso típico al arrancar un componente::

    setup_logging("worker", log_dir=settings.paths.logs_dir)

Las claves que llegan en la línea de arranque (``rpa_core.bootstrap``) se registran solas en el
enmascarador (``register_secret``). Desde ese momento su valor nunca llega a un log, aunque alguien lo
imprima por error. También se ocultan las cookies de sesión y los campos de clave de los formularios.
"""

from __future__ import annotations

import html
import json
import logging
import logging.handlers
import re
import sys
import threading
from datetime import UTC, datetime
from pathlib import Path

REDACTED = "***"
_MIN_SECRET_LENGTH = 3
_PATTERNS = (
    re.compile(r"(JSESSIONID=)[^;\s\"'&]+", re.IGNORECASE),
    re.compile(r"((?<![A-Za-z])(?:pass|password|passwd|pwd|clave|contrase(?:ñ|n)a)=)[^&\s\"';]+", re.IGNORECASE),
)
_HANDLER_TAG = "_rpa_core_handler"


class SecretMasker:
    """Reemplaza secretos conocidos y patrones sensibles por ``***``."""

    def __init__(self) -> None:
        self._secrets: set[str] = set()
        self._lock = threading.Lock()

    def register(self, value: str | None) -> None:
        if not value or len(value) < _MIN_SECRET_LENGTH:
            return
        # También las formas escapadas en JSON (logs) y en HTML (evidencia).
        variants = {
            value,
            json.dumps(value, ensure_ascii=False)[1:-1],
            json.dumps(value)[1:-1],
            html.escape(value, quote=False),
            html.escape(value, quote=True),
        }
        with self._lock:
            self._secrets.update(variant for variant in variants if variant)

    def mask(self, text: str) -> str:
        if not text:
            return text
        with self._lock:
            secrets = sorted(self._secrets, key=len, reverse=True)
        for secret in secrets:
            if secret in text:
                text = text.replace(secret, REDACTED)
        for pattern in _PATTERNS:
            text = pattern.sub(lambda match: match.group(1) + REDACTED, text)
        return text


MASKER = SecretMasker()


def register_secret(value: str | None) -> None:
    """Desde ahora, ``value`` se reemplaza por ``***`` en logs, evidencia y estados guardados."""
    MASKER.register(value)


def mask(text: str) -> str:
    return MASKER.mask(text)


class JsonFormatter(logging.Formatter):
    """Una línea JSON por evento: ts, level, component, logger, msg y, si existe, ctx."""

    def __init__(self, component: str) -> None:
        super().__init__()
        self._component = component

    def format(self, record: logging.LogRecord) -> str:
        created = datetime.fromtimestamp(record.created, UTC)
        payload: dict[str, object] = {
            "ts": created.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "level": record.levelname,
            "component": self._component,
            "logger": record.name,
            "msg": record.getMessage(),
        }
        ctx = getattr(record, "ctx", None)
        if ctx:
            payload["ctx"] = ctx
        if record.exc_info:
            payload["exc"] = self.formatException(record.exc_info)
        return MASKER.mask(json.dumps(payload, ensure_ascii=False, default=str))


class ConsoleFormatter(logging.Formatter):
    def __init__(self) -> None:
        super().__init__("%(asctime)s %(levelname)-7s %(name)s: %(message)s", "%H:%M:%S")

    def format(self, record: logging.LogRecord) -> str:
        text = super().format(record)
        ctx = getattr(record, "ctx", None)
        if ctx:
            text += " " + json.dumps(ctx, ensure_ascii=False, default=str)
        return MASKER.mask(text)


def setup_logging(
    component: str,
    *,
    log_dir: Path | None = None,
    level: str = "INFO",
    console: bool = True,
    retention_days: int = 90,
) -> logging.Logger:
    """Configura el logger raíz: un archivo JSONL diario por componente y, si se pide, la consola."""
    teardown_logging()
    root = logging.getLogger()
    root.setLevel(level.upper())
    if log_dir is not None:
        log_dir.mkdir(parents=True, exist_ok=True)
        file_handler = logging.handlers.TimedRotatingFileHandler(
            log_dir / f"{component}.jsonl", when="midnight", backupCount=retention_days, encoding="utf-8"
        )
        file_handler.setFormatter(JsonFormatter(component))
        setattr(file_handler, _HANDLER_TAG, True)
        root.addHandler(file_handler)
    if console:
        if hasattr(sys.stderr, "reconfigure"):
            sys.stderr.reconfigure(errors="backslashreplace")
        stream_handler = logging.StreamHandler(sys.stderr)
        stream_handler.setFormatter(ConsoleFormatter())
        setattr(stream_handler, _HANDLER_TAG, True)
        root.addHandler(stream_handler)
    return logging.getLogger(component)


def teardown_logging() -> None:
    """Quita y cierra los handlers que agregó ``setup_logging``."""
    root = logging.getLogger()
    for handler in list(root.handlers):
        if getattr(handler, _HANDLER_TAG, False):
            root.removeHandler(handler)
            handler.close()
