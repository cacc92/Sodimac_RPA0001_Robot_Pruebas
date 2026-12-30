"""Control Room falso con la cola en el Control Room (ADR 0003 del Control Room), para las pruebas de ``rpa_core``.

Amplía ``FakeControlRoom`` (la copia) con las rutas de la cola central y sus mismas reglas: la solicitud entra completa
con su referencia y su historia; tomar es un préstamo (dos ejecuciones nunca reciben el mismo ítem); un cambio es todo
o nada y revisa ``only_statuses`` y ``expect_progress``; un ítem tomado por otra ejecución no se toca; una ejecución
a la vez; la pausa del Control Room; las claves de escritura (``Idempotency-Key``) que no se aplican dos veces.

Para simular caídas: ``down = True`` responde 503 a todo; ``commit_then_fail`` aplica la escritura siguiente y responde
503 (el robot no sabe si llegó); ``end_run`` da por terminada una ejecución como si se hubiera callado.

Archivos (``PUT /files``, ``GET /files?request_id=…``, ``GET /files/{id}``) como el Control Room: el mismo nombre y
clase en la solicitud reemplaza al anterior y un archivo de una solicitud que no existe responde 404 (``uploads`` anota
cada subida). En RPA00166 se suma listar los archivos de una solicitud, que bajar uno también responda 503 con ``down``
y que al pasar la cola las solicitudes de la copia queden en la cola central (como en el Control Room, donde la copia
pasa a ser la cola).
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler
from typing import Any
from urllib.parse import parse_qs, unquote, urlsplit

from tests.fake_control_room import PREFIX, TOKEN, FakeControlRoom, too_big

PENDING, WORKING, COMPLETED, EXCEPTION = "Pendiente", "Procesando", "Completado", "No Completado"
STATUSES = (PENDING, WORKING, COMPLETED, EXCEPTION)
NOW = "2026-12-18T12:00:00Z"


def _error(status: int, code: str, detail: str = "prueba", **extra: Any) -> tuple[int, dict[str, Any]]:
    return status, {"error": code, "detail": detail, **extra}


def _typed(kind: str, text: str) -> Any:
    if kind == "numero":
        return float(text) if "." in text else int(text)
    if kind == "si_no":
        if text not in ("true", "false"):
            raise ValueError(text)
        return text == "true"
    return text


class FakeCentralRoom(FakeControlRoom):
    def __init__(self, token: str = TOKEN, *, central: bool = True, supported: bool = True) -> None:
        super().__init__(token)
        self.central = central
        self.supported = supported
        """``False``: un Control Room anterior (no conoce ``/queue/state``)."""
        self.tells_db = True
        """``False``: uno anterior a la 0.30.0, que no dice de qué base vino su cola."""
        self.down = False
        self.commit_then_fail = 0
        self.paused: dict[str, Any] | None = None
        self.c_requests: dict[str, dict[str, Any]] = {}
        self.c_items: dict[str, dict[str, Any]] = {}
        self.c_history: list[dict[str, Any]] = []
        self.c_runs: dict[str, dict[str, Any]] = {}
        self.ended: set[str] = set()
        self.logs: dict[str, dict[str, Any]] = {}
        self.files: dict[str, dict[str, Any]] = {}
        self.uploads: list[tuple[str | None, str | None, str | None]] = []
        """Cada archivo recibido (``request_id``, ``kind``, ``name``), en orden, aunque reemplace a otro."""
        self.writes: dict[str, tuple[int, dict[str, Any]]] = {}
        self.adopted: list[dict[str, Any]] = []
        self.variables: dict[str, str] = {}
        """Los valores que guarda el Control Room falso (como texto, igual que el verdadero), por nombre."""
        self.declared: list[dict[str, Any]] = []
        """Cada declaración recibida en ``POST /variables``."""
        self._ids = 0
        self._server.RequestHandlerClass = _central_handler(self)

    # --- ayudas para las pruebas ---------------------------------------------------------------------------

    def end_run(self, run_id: str) -> None:
        with self._lock:
            self.ended.add(run_id)
            for item in self.c_items.values():
                if (item.get("lease") or {}).get("run_id") == run_id:
                    item["lease"] = None
                    if item["status"] == WORKING:
                        item["status"] = PENDING

    def events(self, uid: str) -> list[str]:
        return [row["event"] for row in self.c_history if row["item_uid"] == uid]

    # --- las variables (agente 3.0.0) ---------------------------------------------------------------------

    def _variables(self, body: dict[str, Any]) -> tuple[int, Any]:
        """Como el Control Room: el valor guardado manda; si no hay, el del código; si tampoco, falta."""
        self.declared.append(body)
        values: dict[str, Any] = {}
        sources: dict[str, str] = {}
        missing: list[str] = []
        invalid: list[str] = []
        for name, spec in sorted((body.get("config") or {}).get("variables", {}).items()):
            text, source = (self.variables[name], "robot") if name in self.variables else (spec.get("default"),
                                                                                         "por_omision")
            if text is None:
                if spec.get("required", True):
                    missing.append(name)
                continue
            try:
                values[name] = _typed(spec.get("type", "texto"), str(text))
            except ValueError:
                invalid.append(name)
                continue
            sources[name] = source
        return 200, {"robot_id": "rpa0001", "variables": values, "sources": sources, "missing": missing,
                     "invalid": invalid, "server_time": NOW}

    # --- despacho ------------------------------------------------------------------------------------------

    def dispatch(self, method: str, resource: str, query: dict[str, list[str]], body: Any,
                 headers: dict[str, str]) -> tuple[int, Any]:
        with self._lock:
            self.calls.append((resource, body if isinstance(body, dict) else {"query": query}, headers))
            if headers.get("authorization") != f"Bearer {self.token}":
                return _error(401, "token")
            if self.down:
                return _error(503, "caido")
            forced = self.forced.get(resource)
            if forced:
                status, answer, _ = forced.pop(0)
                return status, answer
            key = headers.get("idempotency-key")
            if key and len(key) > 64:
                return _error(422, "clave", "tiene que ser un texto de hasta 64 caracteres")
            if key and key in self.writes:
                return self.writes[key]
            status, answer = self._route(method, resource, query, body)
            if key and method != "GET" and status < 300:
                self.writes[key] = (status, answer)
            if self.commit_then_fail and method != "GET" and status < 300:
                self.commit_then_fail -= 1
                return _error(503, "caido_despues_de_guardar")
            return status, answer

    def _route(self, method: str, resource: str, query: dict[str, list[str]], body: Any) -> tuple[int, Any]:
        def q(name: str) -> str | None:
            return (query.get(name) or [None])[0]

        if resource == "variables" and method == "POST":
            return self._variables(body)
        if resource == "queue/state":
            if not self.supported:
                return _error(404, "no_existe")
            return 200, {"central": self.central, "central_since": NOW if self.central else None,
                         "queue_hist_id": self.queue_hist_id,
                         **({"queue_db_id": self.queue_db_id} if self.tells_db else {}),
                         "paused": self.paused is not None,
                         "pause": self.paused, "max_attempts": 3, "lease_minutes": 15}
        if resource == "queue/adopt":
            if body["up_to_hist_id"] != self.queue_hist_id:
                return _error(409, "copia_incompleta", queue_hist_id=self.queue_hist_id)
            self.adopted.append(body)
            self.central = True
            for uid, copied in self.items.items():  # la copia pasa a ser la cola
                self._ids += 1
                self.c_items.setdefault(uid, {**copied, "progress": dict(copied.get("progress") or {}), "lease": None,
                                              "item_id": self._ids, "full_data": None, "personal_cleared_at": None})
            for request_id, copied in self.requests.items():
                self.c_requests.setdefault(request_id, {
                    "request_id": request_id, "request_ref": copied.get("request_ref"),
                    "source": copied.get("source"), "source_name": copied.get("source_name"),
                    "content_sha256": copied.get("content_sha256"), "received_at": copied.get("received_at"),
                    "status": copied.get("status"), "detail": copied.get("detail"), "meta": copied.get("meta") or {},
                    "loading": False})
            return 200, {"central": True}
        if not self.central and (resource.startswith("queue/") or resource.startswith("runs/")):
            return _error(409, "cola_en_el_robot")
        parts = resource.split("/")
        if resource == "queue/requests" and method == "POST":
            return self._create(body)
        if resource == "queue/requests" and method == "GET":
            found = list(self.c_requests.values())
            if q("ref"):
                found = [row for row in found if row["request_ref"] == q("ref")]
            if q("sha256"):
                found = [row for row in found if row["content_sha256"] == q("sha256")]
            else:
                found = list(reversed(found))
            return 200, {"requests": found[: int(q("limit") or 20)]}
        if len(parts) == 3 and parts[:2] == ["queue", "requests"]:
            request = self.c_requests.get(unquote(parts[2]))
            if request is None:
                return _error(404, "no_existe")
            if method == "PATCH":
                request["status"] = body.get("status") or request["status"]
                if body.get("detail") is not None:
                    request["detail"] = body["detail"]
                request["meta"] = {**request["meta"], **(body.get("meta") or {})}
            return 200, {"request": request}
        if len(parts) == 4 and parts[:2] == ["queue", "requests"]:
            request = self.c_requests.get(unquote(parts[2]))
            if request is None:
                return _error(404, "no_existe")
            if parts[3] == "items":
                if not request["loading"]:
                    return _error(422, "cambio_invalido")
                return 200, {"item_uids": self._insert(request, body["items"], body.get("actor") or "LOADER")}
            request["loading"] = False
            return 200, {"request": request}
        if resource == "queue/items/take":
            return self._take(body)
        if resource == "queue/items/give-back":
            item = self.c_items[body["item_uid"]]
            item.update(status=PENDING, attempts=max(0, item["attempts"] - 1), lease=None)
            self._log(item, "DEVUELTO", WORKING, PENDING, body.get("detail"), body.get("actor"))
            return 200, {"item": item}
        if resource == "queue/items/change":
            return self._change(body)
        if resource == "queue/items/event":
            item = self.c_items.get(body["item_uid"])
            if item is None:
                return _error(404, "no_existe")
            self._log(item, body["event"], item["status"], item["status"], body.get("detail"), body.get("actor"))
            return 200, {"ok": True}
        if resource == "queue/items" and method == "GET":
            after, limit = int(q("after_id") or 0), int(q("limit") or 1000)
            found = [item for item in self.c_items.values() if item["item_id"] > after
                     and (not q("request_id") or item["request_id"] == q("request_id"))
                     and (not q("status") or item["status"] == q("status"))
                     and (not q("key") or item["key"] == q("key"))]
            page = found[:limit]
            return 200, {"items": page, "next_after_id": page[-1]["item_id"] if len(found) > limit else None}
        if len(parts) >= 3 and parts[:2] == ["queue", "items"]:
            item = self.c_items.get(unquote(parts[2]))
            if item is None:
                return _error(404, "no_existe")
            if len(parts) == 4:
                return 200, {"history": [row for row in self.c_history if row["item_uid"] == item["item_uid"]]}
            return 200, {"item": item}
        if resource == "queue/counts":
            counts = dict.fromkeys(STATUSES, 0)
            for item in self.c_items.values():
                if not q("request_id") or item["request_id"] == q("request_id"):
                    counts[item["status"]] += 1
            return 200, {"counts": counts}
        if resource == "runs/start":
            return self._start(body)
        if len(parts) == 3 and parts[0] == "runs":
            run = self.c_runs.get(unquote(parts[1]))
            if run is None:
                return _error(404, "no_existe")
            if parts[2] == "progress":
                if run["status"] != "EN_CURSO" or run["run_id"] in self.ended:
                    return _error(409, "ejecucion_terminada")
                run["progress"] = body.get("progress")
                return 200, {"run": run}
            run.update({key: value for key, value in body.items()})
            self._release(run["run_id"])
            return 200, {"run": run}
        if resource == "logs":
            self.logs.setdefault(body["batch_id"], body)
            return 200, {"stored": True}
        if resource == "files" and method == "GET":
            found = [{key: value for key, value in stored.items() if key != "content"} for stored in self.files.values()
                     if (stored["request_id"], stored["run_id"]) == (q("request_id"), q("run_id"))]
            return 200, {"files": found}
        return _error(404, "no_existe")

    # --- reglas de la cola -----------------------------------------------------------------------------------

    def _create(self, body: dict[str, Any]) -> tuple[int, Any]:
        if body["request_id"] in self.c_requests:
            return _error(422, "cambio_invalido", "ya existe")
        if any(too_big(row) for row in (body, *(body.get("items") or []))):
            return _error(422, "datos_invalidos", "supera el máximo")
        if body.get("reject_duplicate") and body.get("content_sha256"):
            same = [row for row in self.c_requests.values() if row["content_sha256"] == body["content_sha256"]]
            if same:
                return _error(409, "solicitud_repetida", request=same[-1])
        day = (body.get("received_at") or NOW)[:10].replace("-", "")
        number = 1 + sum(1 for row in self.c_requests.values() if row["request_ref"].startswith(f"R-{day}-"))
        request = {"request_id": body["request_id"], "request_ref": f"R-{day}-{number:04d}",
                   "source": body.get("source"), "source_name": body.get("source_name"),
                   "content_sha256": body.get("content_sha256"), "received_at": body.get("received_at") or NOW,
                   "status": body.get("status") or "ENCOLADA", "detail": body.get("detail"),
                   "meta": body.get("meta") or {}, "loading": bool(body.get("loading"))}
        self.c_requests[request["request_id"]] = request
        uids = self._insert(request, body.get("items") or [], body.get("actor") or "LOADER")
        return 200, {"request": request, "item_uids": uids}

    def _insert(self, request: dict[str, Any], items: list[dict[str, Any]], actor: str) -> list[str]:
        uids = []
        for new in items:
            self._ids += 1
            status = new.get("status") or PENDING
            item = {"item_id": self._ids, "item_uid": f"{request['request_id']}:{new['row_number']}",
                    "request_id": request["request_id"], "row_number": new["row_number"], "key": new.get("key"),
                    "status": status, "tag": new.get("tag"), "action": new.get("action"),
                    "exception_code": new.get("exception_code"), "exception_detail": new.get("exception_detail"),
                    "observation_code": None, "observation_detail": None, "payload": new.get("payload") or {},
                    "progress": {}, "attempts": 0, "created_at": request["received_at"],
                    "finished_at": request["received_at"] if status in (COMPLETED, EXCEPTION) else None,
                    "manual_review": None, "personal_cleared_at": None, "lease": None,
                    "personal": new.get("personal"), "full_data": new.get("full_data")}
            self.c_items[item["item_uid"]] = item
            self._log(item, "CREADO", None, status, new.get("exception_detail"), actor)
            uids.append(item["item_uid"])
        return uids

    def _take(self, body: dict[str, Any]) -> tuple[int, Any]:
        if self.paused is not None:
            return _error(423, "robot_en_pausa", pause=self.paused)
        run = self.c_runs.get(body["run_id"])
        if run is None or run["status"] != "EN_CURSO" or run["run_id"] in self.ended:
            return _error(409, "ejecucion_terminada")
        loading = {row["request_id"] for row in self.c_requests.values() if row["loading"]}
        candidates = [item for item in self.c_items.values() if item["status"] == PENDING
                      and not (body.get("skip_manual_review", True) and item["manual_review"])
                      and item["request_id"] not in loading
                      and (not body.get("request_id") or item["request_id"] == body["request_id"])
                      and (body.get("item_uids") is None or item["item_uid"] in body["item_uids"])]
        if not candidates:
            return 200, {"item": None}
        item = min(candidates, key=lambda row: (row["attempts"], row["item_id"]))
        item["attempts"] += 1
        item.update(status=WORKING,
                    lease={"run_id": run["run_id"], "host": run["host"], "until": "2026-12-18T12:15:00Z"})
        self._log(item, body.get("event") or "TOMADO", PENDING, WORKING,
                  body.get("detail") or f"Intento {item['attempts']}", body.get("actor"))
        return 200, {"item": item}

    def _change(self, body: dict[str, Any]) -> tuple[int, Any]:
        run_id = body.get("run_id")
        planned = []
        for change in body["changes"]:
            item = self.c_items.get(change["item_uid"])
            if item is None:
                return _error(404, "no_existe")
            lease = item.get("lease")
            if lease and lease["run_id"] != run_id:
                return _error(423, "item_tomado", item=item)
            if change.get("only_statuses") is not None and item["status"] not in change["only_statuses"]:
                continue
            for name, expected in (change.get("expect_progress") or {}).items():
                if item["progress"].get(name) != expected:
                    return _error(409, "item_cambiado", item=item)
            status = change.get("status") or item["status"]
            if change.get("observation_code") and status != COMPLETED:
                return _error(422, "cambio_invalido")
            if too_big(change) or too_big({"progress": {**item["progress"], **(change.get("progress") or {})}}):
                return _error(422, "cambio_invalido", "supera el máximo")
            planned.append((item, change, status))
        changed = []
        live = run_id in self.c_runs and self.c_runs[run_id]["status"] == "EN_CURSO" and run_id not in self.ended
        for item, change, status in planned:
            before = item["status"]
            for name, value in (change.get("progress") or {}).items():
                if value is None:
                    item["progress"].pop(name, None)
                else:
                    item["progress"][name] = value
            if change.get("clear_codes"):
                item.update(exception_code=None, exception_detail=None, observation_code=None, observation_detail=None)
            for name in ("tag", "exception_code", "exception_detail", "observation_code", "observation_detail",
                         "personal", "full_data"):
                if change.get(name) is not None:
                    item[name] = change[name]
            if change.get("reset_attempts"):
                item["attempts"] = 0
            elif change.get("add_attempt"):
                item["attempts"] += 1
            if status in (COMPLETED, EXCEPTION) and change.get("status"):
                item["finished_at"] = NOW
            if status != COMPLETED:
                item.update(observation_code=None, observation_detail=None)
            item["status"] = status
            if status == WORKING and live:
                item["lease"] = {"run_id": run_id, "host": self.c_runs[run_id]["host"], "until": "2026-12-18T12:15:00Z"}
            elif status != WORKING:
                item["lease"] = None
            reason = item["progress"].get("revision_manual")
            item["manual_review"] = str(reason) if reason and status in (PENDING, WORKING) else None
            self._log(item, change["event"], before, status, change.get("detail"), change.get("actor"))
            changed.append(item)
        return 200, {"items": changed}

    def _start(self, body: dict[str, Any]) -> tuple[int, Any]:
        if self.paused is not None:
            return _error(423, "robot_en_pausa", pause=self.paused)
        for run in self.c_runs.values():
            if run["status"] == "EN_CURSO" and run["run_id"] not in self.ended:
                if run["host"] == body.get("host"):
                    run["status"] = "INTERRUMPIDA"
                    self._release(run["run_id"])
                else:
                    return _error(409, "ejecucion_en_curso", run=run)
        run = {**body, "status": "EN_CURSO", "progress": None}
        self.c_runs[body["run_id"]] = run
        return 200, {"run": run}

    def _release(self, run_id: str) -> None:
        for item in self.c_items.values():
            if (item.get("lease") or {}).get("run_id") == run_id:
                item["lease"] = None
                if item["status"] == WORKING:
                    item["status"] = PENDING
                    self._log(item, "RETOMADO", WORKING, PENDING, "su ejecución terminó", "control-room")

    def _log(self, item: dict[str, Any], event: str, before: str | None, after: str | None, detail: str | None,
             actor: str | None) -> None:
        self.c_history.append({"hist_id": len(self.c_history) + 1, "item_uid": item["item_uid"], "at": NOW,
                               "actor": actor or "ROBOT", "event": event, "status_before": before,
                               "status_after": after, "detail": detail})

    # --- archivos -------------------------------------------------------------------------------------------

    def put_file(self, query: dict[str, list[str]], content: bytes) -> tuple[int, Any]:
        with self._lock:
            def q(name: str) -> str | None:
                return (query.get(name) or [None])[0]
            if q("request_id") is not None and q("request_id") not in self.c_requests:
                return _error(404, "no_existe", "No existe esa solicitud o ejecución en la cola del robot")
            self.uploads.append((q("request_id"), q("kind"), q("name")))
            for stored in self.files.values():
                if (stored["request_id"], stored["run_id"], stored["kind"], stored["name"]) == (
                        q("request_id"), q("run_id"), q("kind"), q("name")):
                    stored["content"] = content
                    return 200, {"file": {k: v for k, v in stored.items() if k != "content"}}
            file_id = f"{len(self.files) + 1:032x}"
            self.files[file_id] = {"file_id": file_id, "request_id": q("request_id"), "run_id": q("run_id"),
                                   "kind": q("kind"), "name": q("name"), "size": len(content), "content": content}
            return 200, {"file": {k: v for k, v in self.files[file_id].items() if k != "content"}}


def _central_handler(room: FakeCentralRoom) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        def _serve(self, method: str) -> None:
            parts = urlsplit(self.path)
            headers = {key.lower(): value for key, value in self.headers.items()}
            length = int(self.headers.get("Content-Length") or 0)
            raw = self.rfile.read(length) if length else b""
            if not parts.path.startswith(PREFIX):
                self._reply(404, {"error": "no_existe"})
                return
            resource = parts.path[len(PREFIX):]
            query = parse_qs(parts.query)
            if method == "PUT" and resource == "files":
                if headers.get("authorization") != f"Bearer {room.token}" or room.down:
                    self._reply(503 if room.down else 401, {"error": "caido"})
                    return
                self._reply(*room.put_file(query, raw))
                return
            if method == "GET" and resource.startswith("files/"):
                if room.down:
                    self._reply(503, {"error": "caido"})
                    return
                stored = room.files.get(resource[len("files/"):])
                if stored is None:
                    self._reply(404, {"error": "no_existe"})
                    return
                self.send_response(200)
                self.send_header("Content-Type", "application/octet-stream")
                self.send_header("Content-Length", str(len(stored["content"])))
                self.end_headers()
                self.wfile.write(stored["content"])
                return
            central = resource.startswith(("queue/", "runs/", "logs", "files")) or resource == "variables"
            if not central:  # la copia de siempre
                if method == "GET":
                    status, answer, _ = room.handle_get(resource, query, headers)
                else:
                    try:
                        body = json.loads(raw.decode("utf-8")) if raw else {}
                    except (UnicodeDecodeError, json.JSONDecodeError):
                        self._reply(422, {"error": "json"})
                        return
                    status, answer, _ = room.handle(resource, body, headers)
                self._reply(status, answer)
                return
            body = json.loads(raw.decode("utf-8")) if raw else None
            self._reply(*room.dispatch(method, resource, query, body, headers))

        def _reply(self, status: int, answer: Any) -> None:
            data = json.dumps(answer, ensure_ascii=False, default=str).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self) -> None:
            self._serve("GET")

        def do_POST(self) -> None:
            self._serve("POST")

        def do_PATCH(self) -> None:
            self._serve("PATCH")

        def do_PUT(self) -> None:
            self._serve("PUT")

        def log_message(self, format: str, *args: Any) -> None:
            return

    return Handler


def soon(minutes: int = 15) -> str:
    return (datetime.now(UTC) + timedelta(minutes=minutes)).strftime("%Y-%m-%dT%H:%M:%SZ")
