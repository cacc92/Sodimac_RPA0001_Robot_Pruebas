"""Control Room falso para probar el agente: un servidor HTTP en 127.0.0.1 que cumple el contrato v1.

Guarda en memoria lo que recibe y aplica las marcas de agua como el Control Room real: ``POST /queue``
con otra marca responde 409, la lista ``request_ids`` borra las solicitudes que faltan, y un latido que
muestra que la base de la cola cambió (su último ``hist_id`` va atrás de la marca, u otra identidad) vacía
la copia de la cola y responde la marca en 0 (``queue_resets`` cuenta cuántas veces).
``fail_next`` fuerza una respuesta de error para la próxima llamada a un recurso.
El latido responde los plazos de los datos personales (``personal_data``: 90 y 365 días, como el Control Room por
omisión); con ``personal_data = None`` responde como un Control Room anterior, sin ellos.

Comandos (fase 2): ``queue_command`` deja un comando para entregar; ``GET /commands?wait=N`` responde
apenas hay uno (espera larga) y los entrega; ``POST /commands/{id}/result`` anota cada resultado
recibido (``results``). Para simular que el informe se perdió, se vuelve a dejar el mismo comando.
"""

from __future__ import annotations

import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, unquote, urlsplit

TOKEN = "tok-prueba-0123456789abcdefghijklmnopqrstuv"
PREFIX = "/api/agent/v1/"
TEXTS_MAX = {"key": 200, "detail": 10_000, "exception_detail": 10_000, "observation_detail": 10_000,
             "manual_review": 10_000}
KILOBYTES_MAX = {"payload": 32, "meta": 32, "progress": 8}


def too_big(row: dict[str, Any]) -> str | None:
    """El dato que pasa los topes del contrato, o ``None``. Con uno solo, el Control Room rechaza el envío entero."""
    for name, most in TEXTS_MAX.items():
        if len(row.get(name) or "") > most:
            return name
    for name, most in KILOBYTES_MAX.items():
        if len(json.dumps(row.get(name) or {}, ensure_ascii=False).encode()) > most * 1024:
            return name
    return None


class FakeControlRoom:
    def __init__(self, token: str = TOKEN) -> None:
        self.token = token
        self.queue_hist_id = 0
        self.queue_db_id: str | None = None
        self.queue_resets = 0
        self.runs_updated_at = ""
        self.requests: dict[str, dict[str, Any]] = {}
        self.items: dict[str, dict[str, Any]] = {}
        self.history: dict[int, dict[str, Any]] = {}
        self.runs: dict[str, dict[str, Any]] = {}
        self.heartbeats: list[dict[str, Any]] = []
        self.calls: list[tuple[str, dict[str, Any], dict[str, str]]] = []
        self.forced: dict[str, list[tuple[int, dict[str, Any], dict[str, str]]]] = {}
        self.pending_commands: list[dict[str, Any]] = []
        self.known_commands: set[str] = set()
        self.results: dict[str, list[dict[str, Any]]] = {}
        self.commands_supported = True
        self.personal_data: Any = {"anonymize_after_days": 90, "delete_after_days": 365}
        self.send_config = False
        """Si el latido responde ``send_config``: el Control Room no tiene la declaración de esa huella (3.0.0)."""
        self._lock = threading.Lock()
        self._commands_ready = threading.Condition(self._lock)
        self._server = ThreadingHTTPServer(("127.0.0.1", 0), _handler(self))
        self._thread = threading.Thread(target=self._server.serve_forever, kwargs={"poll_interval": 0.02},
                                        daemon=True)

    @property
    def url(self) -> str:
        host, port = self._server.server_address[:2]
        return f"http://{host}:{port}"

    def __enter__(self) -> FakeControlRoom:
        self._thread.start()
        return self

    def __exit__(self, *exc: object) -> None:
        self._server.shutdown()
        self._server.server_close()

    def fail_next(self, resource: str, status: int, body: dict[str, Any] | None = None,
                  headers: dict[str, str] | None = None) -> None:
        self.forced.setdefault(resource, []).append(
            (status, body or {"error": "forzado", "detail": "prueba"}, headers or {}))

    def calls_to(self, resource: str) -> list[dict[str, Any]]:
        return [body for path, body, _headers in self.calls if path == resource]

    def queue_command(self, kind: str, *, command_id: str = "c0123456789abcdef", target: dict[str, Any] | None = None,
                      reason: str | None = "motivo de prueba", requested_by: str = "ana.perez") -> dict[str, Any]:
        """Deja un comando para el próximo ``GET /commands`` (como lo guardaría el Control Room)."""
        command = {"command_id": command_id, "kind": kind, "target": target or {}, "reason": reason,
                   "requested_by": requested_by, "requested_at": "2026-12-07T13:05:00Z"}
        with self._commands_ready:
            self.pending_commands.append(command)
            self.known_commands.add(command_id)
            self._commands_ready.notify_all()
        return command

    def reset(self) -> None:
        """Como un Control Room restaurado sin datos: el agente debe enviar todo de nuevo."""
        with self._lock:
            self.queue_hist_id, self.runs_updated_at, self.queue_db_id = 0, "", None
            self.requests.clear()
            self.items.clear()
            self.history.clear()
            self.runs.clear()

    # --- lógica del contrato -------------------------------------------------------------------------

    def handle(self, resource: str, body: dict[str, Any],
               headers: dict[str, str]) -> tuple[int, dict[str, Any], dict[str, str]]:
        with self._lock:
            self.calls.append((resource, body, headers))
            if headers.get("authorization") != f"Bearer {self.token}":
                return 401, {"error": "token", "detail": "token inválido"}, {}
            forced = self.forced.get(resource)
            if forced:
                return forced.pop(0)
            status, answer = self._answer(resource, body)
            return status, answer, {}

    def _answer(self, resource: str, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        if resource == "heartbeat":
            self.heartbeats.append(body)
            self._check_queue_source(body.get("state") or {})
            answer = {"server_time": body.get("sent_at"), "robot_id": "rpa00166",
                      "queue_hist_id": self.queue_hist_id, "runs_updated_at": self.runs_updated_at}
            if self.personal_data is not None:
                answer["personal_data"] = self.personal_data
            answer["send_config"] = self.send_config
            return 200, answer
        if resource == "queue":
            return self._queue(body)
        if resource == "runs":
            for run in body["runs"]:
                self.runs[run["run_id"]] = run
            self.runs_updated_at = max(self.runs_updated_at, body["up_to_updated_at"])
            return 200, {"runs_updated_at": self.runs_updated_at}
        if resource.startswith("commands/") and resource.endswith("/result"):
            return self._command_result(unquote(resource[len("commands/"):-len("/result")]), body)
        return 404, {"error": "no_existe"}

    def _check_queue_source(self, state: dict[str, Any]) -> None:
        """Contrato, «Si la base de la cola cambió»: si la copia ya no viene de la base del robot, la vacía."""
        if not state.get("queue_ok", True):
            return
        last, db_id = state.get("queue_last_hist_id"), state.get("queue_db_id")
        ahead = last is not None and self.queue_hist_id > last
        other = db_id is not None and self.queue_db_id is not None and db_id != self.queue_db_id
        if ahead or other:
            self.queue_hist_id = 0
            self.requests.clear()
            self.items.clear()
            self.history.clear()
            self.queue_resets += 1
            self.queue_db_id = db_id
        elif db_id is not None and self.queue_db_id is None:
            self.queue_db_id = db_id

    def _queue(self, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        if body["after_hist_id"] != self.queue_hist_id:
            return 409, {"error": "watermark", "queue_hist_id": self.queue_hist_id}
        for row in (*body["requests"], *body["items"], *body["history"]):
            if name := too_big(row):
                return 422, {"error": "contrato", "detail": f"{name}: supera el máximo"}
        for request in body["requests"]:
            self.requests[request["request_id"]] = request
        if body["request_ids"] is not None:
            keep = set(body["request_ids"])
            for request_id in [rid for rid in self.requests if rid not in keep]:
                del self.requests[request_id]
            for uid in [uid for uid, item in self.items.items() if item["request_id"] not in keep]:
                del self.items[uid]
        for item in body["items"]:
            self.items[item["item_uid"]] = item
        for row in body["history"]:
            self.history.setdefault(row["hist_id"], row)
        self.queue_hist_id = body["up_to_hist_id"]
        return 200, {"queue_hist_id": self.queue_hist_id}


    # --- comandos (fase 2) ----------------------------------------------------------------------------

    def handle_get(self, resource: str, query: dict[str, list[str]],
                   headers: dict[str, str]) -> tuple[int, dict[str, Any], dict[str, str]]:
        with self._commands_ready:
            self.calls.append((resource, {"query": query}, headers))
            if headers.get("authorization") != f"Bearer {self.token}":
                return 401, {"error": "token", "detail": "token inválido"}, {}
            forced = self.forced.get(resource)
            if forced:
                return forced.pop(0)
            if resource != "commands" or not self.commands_supported:
                return 404, {"error": "no_existe"}, {}
            wait = min(30, max(0, int((query.get("wait") or ["0"])[0])))
            deadline = time.monotonic() + wait
            while not self.pending_commands and time.monotonic() < deadline:
                self._commands_ready.wait(timeout=deadline - time.monotonic())
            delivered, self.pending_commands = self.pending_commands, []
            return 200, {"commands": delivered}, {}

    def _command_result(self, command_id: str, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        if command_id not in self.known_commands:
            return 404, {"error": "comando", "detail": "no existe"}
        self.results.setdefault(command_id, []).append(body)
        return 200, {"status": body.get("status")}


def _handler(room: FakeControlRoom) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            parts = urlsplit(self.path)
            headers = {key.lower(): value for key, value in self.headers.items()}
            if not parts.path.startswith(PREFIX):
                status, answer, extra = 404, {"error": "no_existe"}, {}
            else:
                status, answer, extra = room.handle_get(parts.path[len(PREFIX):], parse_qs(parts.query), headers)
            self._reply(status, answer, extra)

        def _reply(self, status: int, answer: dict[str, Any], extra: dict[str, str]) -> None:
            data = json.dumps(answer, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            for name, value in extra.items():
                self.send_header(name, value)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length") or 0)
            raw = self.rfile.read(length)
            headers = {key.lower(): value for key, value in self.headers.items()}
            extra: dict[str, str] = {}
            if not self.path.startswith(PREFIX):
                status, answer = 404, {"error": "no_existe"}
            else:
                try:
                    body = json.loads(raw.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError):
                    status, answer = 422, {"error": "json", "detail": "cuerpo inválido"}
                else:
                    status, answer, extra = room.handle(self.path[len(PREFIX):], body, headers)
            self._reply(status, answer, extra)

        def log_message(self, format: str, *args: Any) -> None:
            return

    return Handler
