"""Cliente HTTP del agente hacia el Control Room (contrato ``/api/agent/v1``).

- Solo biblioteca estándar (``urllib``): el robot no suma dependencias.
- ``Authorization: Bearer <token>``. El token se registra en el enmascarador: nunca llega a un log.
- HTTPS obligatorio, salvo que el Control Room esté en la misma máquina (``localhost``, ``127.0.0.1``,
  ``::1``): por HTTP a otra dirección el token viajaría a la vista de cualquiera en la red.
- No sigue redirecciones (urllib reenviaría el token a la nueva dirección) ni usa proxy: el Control
  Room está en la red interna y la dirección configurada es la única a la que se le entrega el token.
- Cada respuesta de error del contrato es una excepción distinta, para que el ciclo del agente sepa
  qué hacer (ver la tabla del contrato).
"""

from __future__ import annotations

import http.client
import json
import ssl
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any
from urllib.parse import quote, urlsplit

from rpa_core.errors import EXPCLASS01, ConfigurationError, SystemException
from rpa_core.logs import mask, register_secret

API_PREFIX = "/api/agent/v1"
LOCAL_HOSTS = frozenset({"localhost", "127.0.0.1", "::1"})
USER_AGENT = "rpa-core-agent/1"
MAX_WAIT_S = 30
"""Máximo de la espera larga de ``GET /commands`` según el contrato."""


class ControlRoomError(SystemException):
    """Falla al hablar con el Control Room. Por defecto es pasajera: se reintenta con espera creciente."""

    code = "CONTROL_ROOM"


class ControlRoomUnavailableError(ControlRoomError):
    """El Control Room no responde, responde 5xx o algo que no es JSON."""

    code = "CONTROL_ROOM_NO_DISPONIBLE"


class ControlRoomAuthError(ControlRoomError):
    """``401`` o ``403``: el token no sirve o el robot está desactivado. Alguien debe corregirlo."""

    code = "CONTROL_ROOM_CREDENCIAL"
    expclass = EXPCLASS01
    retryable = False


class WatermarkConflictError(ControlRoomError):
    """``409``: la marca de agua del agente no coincide con la del Control Room."""

    code = "CONTROL_ROOM_MARCA"

    def __init__(self, queue_hist_id: int, *, detail: str | None = None) -> None:
        super().__init__(f"El Control Room espera la bitácora desde {queue_hist_id}", detail=detail)
        self.queue_hist_id = queue_hist_id


class PayloadTooLargeError(ControlRoomError):
    """``413``: el cuerpo es demasiado grande; el agente reduce el lote."""

    code = "CONTROL_ROOM_CUERPO_GRANDE"


class PayloadRejectedError(ControlRoomError):
    """``422`` u otro 4xx: el cuerpo no cumple el contrato. Se anota y se espera al próximo ciclo."""

    code = "CONTROL_ROOM_RECHAZO"
    retryable = False


class ControlRoomAnswerError(PayloadRejectedError):
    """Un 4xx con su código de error del contrato (por ejemplo, ``item_cambiado`` o ``robot_en_pausa``): el Control Room
    respondió y no aplicó nada. ``answer`` es el cuerpo de la respuesta (puede traer el ítem o la solicitud)."""

    code = "CONTROL_ROOM_RESPUESTA"

    def __init__(self, message: str, *, status: int, error: str, answer: dict[str, Any],
                 detail: str | None = None) -> None:
        super().__init__(message, detail=detail)
        self.status = status
        self.error = error
        self.answer = answer


class ControlRoomClient:
    """Envía los cuerpos del contrato a ``{base_url}/api/agent/v1/<recurso>``."""

    def __init__(
        self,
        base_url: str,
        token: str,
        *,
        timeout_s: float = 20,
        tls_verify: bool = True,
        ca_bundle: Path | None = None,
    ) -> None:
        self.base_url = check_url(base_url)
        if not token or not token.strip():
            raise ConfigurationError("Falta el token del agente para el Control Room")
        self._token = token.strip()
        register_secret(self._token)
        self.timeout_s = timeout_s
        handlers: list[urllib.request.BaseHandler] = [urllib.request.ProxyHandler({}), _NoRedirect()]
        if self.base_url.startswith("https://"):
            handlers.append(urllib.request.HTTPSHandler(context=_tls_context(tls_verify, ca_bundle)))
        self._opener = urllib.request.build_opener(*handlers)

    def heartbeat(self, body: dict[str, Any]) -> dict[str, Any]:
        return self.post("heartbeat", body)

    def send_queue(self, body: dict[str, Any]) -> dict[str, Any]:
        return self.post("queue", body)

    def send_runs(self, body: dict[str, Any]) -> dict[str, Any]:
        return self.post("runs", body)

    def commands(self, wait_s: float = 0) -> list[dict[str, Any]]:
        """``GET /commands?wait=N``: espera hasta ``N`` segundos (0 a 30) a que haya comandos.

        La conexión espera ``N`` segundos más el tiempo de espera normal, así una espera larga sin
        comandos no se confunde con un Control Room que no responde.
        """
        wait = max(0, min(MAX_WAIT_S, int(wait_s)))
        answer = self._send("GET", f"commands?wait={wait}", None, timeout_s=wait + self.timeout_s)
        commands = answer.get("commands")
        if not isinstance(commands, list):
            raise ControlRoomUnavailableError("El Control Room respondió los comandos sin la lista «commands»")
        return [command for command in commands if isinstance(command, dict)]

    def command_result(self, command_id: str, body: dict[str, Any]) -> dict[str, Any]:
        """``POST /commands/{id}/result`` con el resultado de un comando."""
        return self.post(f"commands/{quote(command_id, safe='')}/result", body)

    def post(self, resource: str, body: dict[str, Any]) -> dict[str, Any]:
        return self._send("POST", resource, body, timeout_s=self.timeout_s)

    def call(self, method: str, resource: str, body: dict[str, Any] | None = None, *, key: str | None = None,
             timeout_s: float | None = None) -> dict[str, Any]:
        """Cualquier ruta del contrato; ``key`` va en ``Idempotency-Key`` (la cola en el Control Room)."""
        headers = {"Idempotency-Key": key} if key else None
        return self._send(method, resource, body, timeout_s=timeout_s or self.timeout_s, headers=headers)

    def upload(self, resource: str, content: bytes, *, timeout_s: float | None = None) -> dict[str, Any]:
        """``PUT`` con el archivo tal cual en el cuerpo (``PUT /files``)."""
        return self._send("PUT", resource, None, timeout_s=timeout_s or max(self.timeout_s, 120), raw=content)

    def download(self, resource: str, *, timeout_s: float | None = None) -> bytes:
        """El contenido de una ruta que no responde JSON (``GET /files/{id}``)."""
        return self._send("GET", resource, None, timeout_s=timeout_s or max(self.timeout_s, 120), binary=True)

    def _send(self, method: str, resource: str, body: dict[str, Any] | None, *, timeout_s: float,
              headers: dict[str, str] | None = None, raw: bytes | None = None, binary: bool = False) -> Any:
        url = f"{self.base_url}{API_PREFIX}/{resource}"
        sent = {
            "Authorization": f"Bearer {self._token}",
            "Accept": "application/octet-stream" if binary else "application/json",
            "User-Agent": USER_AGENT,
            **(headers or {}),
        }
        data = None
        if body is not None:
            data = json.dumps(body, ensure_ascii=False, default=str).encode("utf-8")
            sent["Content-Type"] = "application/json; charset=utf-8"
        elif raw is not None:
            data = raw
            sent["Content-Type"] = "application/octet-stream"
        request = urllib.request.Request(  # noqa: S310 - el esquema se validó en check_url (http/https)
            url, data=data, method=method, headers=sent,
        )
        name = resource.split("?", 1)[0]
        try:
            with self._opener.open(request, timeout=timeout_s) as response:
                answer = response.read()
        except urllib.error.HTTPError as error:
            raise _http_error(name, error) from None
        except (urllib.error.URLError, TimeoutError, ConnectionError, OSError, http.client.HTTPException) as error:
            reason = getattr(error, "reason", error)
            raise ControlRoomUnavailableError(f"El Control Room no responde ({name})",
                                              detail=mask(str(reason))) from None
        return answer if binary else _json(name, answer)


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """Convierte cualquier redirección en un error en vez de seguirla con el token."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):  # type: ignore[no-untyped-def]
        return None


def check_url(base_url: str) -> str:
    """Valida la dirección del Control Room y la devuelve sin la barra final.

    Acepta ``https://`` siempre y ``http://`` solo hacia la misma máquina.
    """
    text = (base_url or "").strip().rstrip("/")
    parts = urlsplit(text)
    if parts.scheme not in ("http", "https") or not parts.hostname:
        raise ConfigurationError(f"Dirección del Control Room inválida: {text!r}",
                                 detail="use https://servidor:puerto")
    if parts.scheme == "http" and parts.hostname.lower() not in LOCAL_HOSTS:
        raise ConfigurationError(
            "El Control Room debe usar HTTPS: por HTTP el token del robot viajaría sin cifrar por la red",
            detail=f"http solo se acepta hacia {', '.join(sorted(LOCAL_HOSTS))}",
        )
    if parts.query or parts.fragment:
        raise ConfigurationError(f"La dirección del Control Room no lleva parámetros: {text!r}")
    return text


def _tls_context(verify: bool, ca_bundle: Path | None) -> ssl.SSLContext:
    if ca_bundle is not None and not ca_bundle.is_file():
        raise ConfigurationError("No existe el archivo de certificados del Control Room", detail=str(ca_bundle))
    context = ssl.create_default_context(cafile=str(ca_bundle) if ca_bundle else None)
    if not verify:
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE
    return context


def _http_error(resource: str, error: urllib.error.HTTPError) -> ControlRoomError:
    try:
        raw = error.read()
    except (OSError, http.client.HTTPException):
        raw = b""
    body: dict[str, Any] = {}
    try:
        parsed = json.loads(raw.decode("utf-8")) if raw else {}
        body = parsed if isinstance(parsed, dict) else {}
    except (UnicodeDecodeError, json.JSONDecodeError):
        body = {}
    detail = mask(str(body.get("detail") or body.get("error") or error.reason or ""))[:500] or None
    status = error.code
    if status in (401, 403):
        what = "rechazó el token del robot" if status == 401 else "tiene desactivado este robot"
        return ControlRoomAuthError(f"El Control Room {what} (HTTP {status})", detail=detail)
    error_code = body.get("error") if isinstance(body.get("error"), str) else None
    if status == 409 and error_code in (None, "watermark"):
        try:
            mark = int(body.get("queue_hist_id"))
        except (TypeError, ValueError):
            return ControlRoomUnavailableError(f"El Control Room respondió 409 sin marca de agua ({resource})",
                                               detail=detail)
        return WatermarkConflictError(mark, detail=detail)
    if 400 <= status < 500 and status != 413 and error_code:
        return ControlRoomAnswerError(f"El Control Room respondió {error_code} ({resource}, HTTP {status})",
                                      status=status, error=error_code, answer=body, detail=detail)
    if status == 413:
        return PayloadTooLargeError(f"El Control Room rechazó el envío por tamaño ({resource})", detail=detail)
    if 300 <= status < 400:
        return ControlRoomUnavailableError(
            f"El Control Room respondió una redirección (HTTP {status}); revise control_room.url", detail=detail)
    if 400 <= status < 500:
        return PayloadRejectedError(f"El Control Room rechazó el envío ({resource}, HTTP {status})", detail=detail)
    return ControlRoomUnavailableError(f"El Control Room respondió con error ({resource}, HTTP {status})",
                                       detail=detail)


def _json(resource: str, raw: bytes) -> dict[str, Any]:
    if not raw.strip():
        return {}
    try:
        parsed = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        raise ControlRoomUnavailableError(f"El Control Room respondió algo que no es JSON ({resource})") from None
    if not isinstance(parsed, dict):
        raise ControlRoomUnavailableError(f"El Control Room respondió un JSON inesperado ({resource})")
    return parsed
