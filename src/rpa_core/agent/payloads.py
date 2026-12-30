"""Arma los cuerpos del contrato con los registros de la cola.

- Los datos personales solo viajan en ``personal`` de cada ítem (contrato, «Datos personales»), tal cual, o
  ``null`` si no tiene o ya se anonimizaron. Nunca en ``payload``, ``progress``, ``meta``, los detalles ni la
  bitácora: la cola no guarda la columna B (Responsable) ni direcciones de correo, así que ``payload`` y
  ``progress`` viajan sin cambios, como dice el contrato. La función de revisión manual del proceso recibe el
  ítem sin ``personal``: su motivo no puede llevarlos.
- En ``meta``, cada valor de texto que sea una ruta absoluta se reduce al nombre del archivo.
  ``original_path`` (la copia en ``runtime\\solicitudes``) no se envía.
- En los textos libres (detalle de la solicitud, excepción del ítem, detalle de la bitácora) se oculta
  la carpeta del usuario de Windows de cualquier ruta (``C:\\Users\\<usuario>\\…``): el nombre de la
  cuenta no tiene por qué salir de la máquina.
- Lo que pasa de los topes del Control Room (``KEY_MAX``, ``TEXT_MAX``…) va cortado: si no, rechaza el envío entero, y
  un solo ítem largo dejaría al robot sin su cola.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Callable, Mapping
from pathlib import PurePosixPath, PureWindowsPath
from typing import Any

from rpa_core.queue.work_queue import ItemRecord, RequestRecord

ManualReview = Callable[[Mapping[str, Any]], str | None]
"""Función del proceso: recibe el ítem del contrato (sin ``personal``) y devuelve el motivo de la revisión manual o
``None``."""

KEY_MAX = 200
"""Hasta dónde acepta el Control Room la clave de un ítem. Lo que el robot necesite completo va en sus datos."""
TEXT_MAX = 10_000
"""Lo mismo con el detalle de una excepción, de un cambio o de una solicitud."""
PAYLOAD_MAX = 32 * 1024
"""Lo mismo con los datos de un ítem o de una solicitud, en bytes (``json_size``)."""
PROGRESS_MAX = 6 * 1024
"""Lo mismo con el avance de un ítem. El tope es 8 KB con lo que ya tenía: se deja lugar para eso."""
_LONGEST = (4000, 1000, 200, 50)

_ABSOLUTE_PATH = re.compile(r"^(?:[A-Za-z]:[\\/]|\\\\|/)")
_USER_DIRS = (
    re.compile(r"(?i)(\b[A-Za-z]:\\Users\\)[^\\\s«»\"']+"),
    re.compile(r"(?i)(\b[A-Za-z]:/Users/)[^/\s«»\"']+"),
    re.compile(r"(?<![\w.])(/(?:Users|home)/)[^/\s«»\"']+"),
)
_HIDDEN_USER = "…"


def json_size(data: Mapping[str, Any]) -> int:
    """Cuánto pesan unos datos, como los mide el Control Room."""
    return len(json.dumps(dict(data), ensure_ascii=False, default=str).encode())


def fit(data: Mapping[str, Any], limit: int) -> dict[str, Any]:
    """Los datos tal cual si caben en ``limit`` bytes; si no, con sus textos y listas más largos acortados."""
    fitted = dict(data)
    for longest in _LONGEST:
        if json_size(fitted) <= limit:
            return fitted
        fitted = {name: _shorten(value, longest) for name, value in data.items()}
    return fitted if json_size(fitted) <= limit else {}


def _shorten(value: Any, longest: int) -> Any:
    if isinstance(value, str):
        return value[:longest]
    if isinstance(value, list | tuple):
        return [_shorten(item, longest) for item in value[:longest]]
    if isinstance(value, Mapping):
        return {str(name): _shorten(item, longest) for name, item in value.items()}
    return value


def cut(text: str | None) -> str | None:
    """Un detalle, hasta donde lo acepta el Control Room."""
    return text[:TEXT_MAX] if text else text


def file_name(value: str) -> str:
    """El nombre del archivo de una ruta absoluta de Windows o POSIX; cualquier otro texto, tal cual."""
    if not _ABSOLUTE_PATH.match(value):
        return value
    path = PureWindowsPath(value) if ("\\" in value or re.match(r"^[A-Za-z]:", value)) else PurePosixPath(value)
    return path.name or value


def hide_user_dirs(text: str | None) -> str | None:
    """Oculta el nombre de la cuenta en las rutas de perfil (``C:\\Users\\juan`` → ``C:\\Users\\…``)."""
    if not text:
        return text
    for pattern in _USER_DIRS:
        text = pattern.sub(lambda match: match.group(1) + _HIDDEN_USER, text)
    return text


def clean_meta(value: Any) -> Any:
    """``meta`` de la solicitud: rutas absolutas → nombre del archivo; perfiles de usuario ocultos."""
    if isinstance(value, Mapping):
        return {str(key): clean_meta(item) for key, item in value.items()}
    if isinstance(value, list | tuple):
        return [clean_meta(item) for item in value]
    if isinstance(value, str):
        return hide_user_dirs(file_name(value))
    return value


def request_payload(record: RequestRecord) -> dict[str, Any]:
    return {
        "request_id": record.request_id,
        "request_ref": record.request_ref,
        "source": record.source,
        "source_name": file_name(record.source_name),
        "content_sha256": record.content_sha256,
        "received_at": record.received_at,
        "status": record.status,
        "detail": cut(hide_user_dirs(record.detail)),
        "meta": fit(clean_meta(record.meta), PAYLOAD_MAX),
    }


def item_payload(record: ItemRecord, manual_review: ManualReview | None = None) -> dict[str, Any]:
    item: dict[str, Any] = {
        "item_uid": record.item_uid,
        "request_id": record.request_id,
        "row_number": record.row_number,
        "key": record.key[:KEY_MAX] if record.key else record.key,
        "status": record.status,
        "tag": record.tag,
        "action": record.action,
        "exception_code": record.exception_code,
        "exception_detail": cut(hide_user_dirs(record.exception_detail)),
        "observation_code": record.observation_code,
        "observation_detail": cut(hide_user_dirs(record.observation_detail)),
        "payload": fit(record.payload, PAYLOAD_MAX),
        "progress": fit(record.progress, PROGRESS_MAX),
        "attempts": record.attempts,
        "created_at": record.created_at,
        "finished_at": record.finished_at,
    }
    reason = manual_review(item) if manual_review is not None else None
    item["manual_review"] = cut(hide_user_dirs(str(reason))) if reason else None
    item["personal"] = dict(record.personal) if record.personal else None  # tal cual: sin ocultar rutas ni nada
    return item


def history_payload(row: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "hist_id": int(row["hist_id"]),
        "item_uid": row["item_uid"],
        "at": row["at"],
        "actor": row["actor"],
        "event": row["event"],
        "status_before": row["status_before"],
        "status_after": row["status_after"],
        "detail": cut(hide_user_dirs(row["detail"])),
    }


def digest(payload: Mapping[str, Any]) -> str:
    """Huella de un cuerpo, para saber si una solicitud cambió desde el último envío."""
    text = json.dumps(payload, ensure_ascii=False, sort_keys=True, default=str)
    return hashlib.sha256(text.encode("utf-8")).hexdigest()
