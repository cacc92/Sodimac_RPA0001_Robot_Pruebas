"""El buzón de envíos: lo único que queda en la máquina del robot con la cola en el Control Room.

Cada cambio que el robot ya hizo (un resultado, un avance, el cierre de una ejecución) se anota primero aquí y sale
de inmediato al Control Room con su clave (``Idempotency-Key``). Si el Control Room responde, se borra del buzón; si no
responde (se cayó, se cortó la red, se agotó el tiempo de espera), queda guardado y sale apenas responda, en el mismo
orden y con la misma clave: el Control Room nunca lo aplica dos veces ni se pierde. Mientras quede algo pendiente, todo
lo nuevo espera detrás, así el orden se respeta. En operación normal está vacío: no es una cola.

Tres formas de hablarle al Control Room, según lo que necesita el trabajo:

- ``later``, para avisar de algo que ya ocurrió: el aviso queda en el buzón y lo entrega otro hilo. El robot no espera
  nunca al Control Room ni se corta si no responde o lo rechaza: conectarlo no cambia cómo trabaja.
- ``write``, para un cambio del que el robot necesita la respuesta (por ejemplo, si una solicitud ya existía). Si el
  Control Room no responde, queda en el buzón, y desde ahí el trabajo no lo vuelve a esperar hasta que responda. Solo el
  cierre de la ejecución insiste (``last``): después nadie más lo entregaría.
- ``send_now``, para lo que no es un resultado ya ocurrido (leer, tomar el siguiente ítem, la marca antes de un clic
  irreversible): o el Control Room responde en ese momento, o el robot no sigue. Si no seguir es detener el trabajo, lo
  espera un par de minutos (``wait``): un reinicio o una actualización del Control Room no corta la ejecución.

Si el Control Room responde que un envío pendiente ya no sirve, ese envío pasa a la tabla ``rechazado`` con el motivo y
queda en el log como error, para que una persona lo revise. Si es porque el ítem ya no está como decía el envío
(``item_cambiado``), queda como advertencia: el aviso llegó tarde y ya no corresponde.

El archivo del buzón también puede fallar un momento (otro programa lo tiene tomado, el disco se llenó). El trabajo no
se entera: lo que no se pudo anotar queda en memoria y se anota apenas se pueda.
"""

from __future__ import annotations

import contextlib
import json
import logging
import sqlite3
import threading
import time
import uuid
from collections.abc import Callable, Iterator
from contextlib import closing, contextmanager
from pathlib import Path
from typing import Any

from rpa_core.agent.client import (
    ControlRoomAnswerError,
    ControlRoomAuthError,
    ControlRoomClient,
    ControlRoomError,
    ControlRoomUnavailableError,
    PayloadTooLargeError,
)
from rpa_core.central.errors import QueuedWriteError
from rpa_core.timeutil import Clock, SystemClock, to_iso

log = logging.getLogger(__name__)

SCHEMA = """
CREATE TABLE IF NOT EXISTS envio (
    seq          INTEGER PRIMARY KEY AUTOINCREMENT,
    clave        TEXT NOT NULL UNIQUE,
    metodo       TEXT NOT NULL,
    ruta         TEXT NOT NULL,
    cuerpo       TEXT,
    creado       TEXT NOT NULL,
    intentos     INTEGER NOT NULL DEFAULT 0,
    ultimo_error TEXT
);
CREATE TABLE IF NOT EXISTS rechazado (
    seq       INTEGER PRIMARY KEY AUTOINCREMENT,
    clave     TEXT NOT NULL,
    metodo    TEXT NOT NULL,
    ruta      TEXT NOT NULL,
    cuerpo    TEXT,
    creado    TEXT NOT NULL,
    rechazado TEXT NOT NULL,
    error     TEXT NOT NULL
)
"""
RETRY_DELAYS_S = (1.0, 3.0)
"""Reintentos rápidos antes de dejar un envío en el buzón: un corte breve de red no detiene al robot."""
SLOW_S = 5.0
"""Si no contestó en este tiempo, el Control Room está colgado y no es un corte breve: el robot no repite el envío, que
solo lo haría esperar más. Ya está en el buzón."""
WAIT_DELAYS_S = (2.0, 5.0, 10.0, 15.0, 30.0, 30.0, 30.0)
"""Cuánto se espera al Control Room antes de detener el trabajo, entre un intento y otro: unos 2 minutos en total, más
de lo que demora en volver de un reinicio."""
WAIT_MOST_S = 150.0
"""Y si cada intento demora (está colgado), hasta cuándo se empieza otro."""
CATCH_UP_S = 60.0
"""Lo más que un envío del que se necesita la respuesta espera a que salgan los anteriores, si el Control Room contesta
pero muy lento. Pasado eso queda en el buzón detrás de ellos y el robot sigue sin su respuesta."""
SENDER_DELAYS_S = (1.0, 3.0, 10.0, 30.0)
"""Cada cuánto vuelve a probar el hilo que entrega el buzón mientras el Control Room no responde (la última se
repite)."""
YIELD_S = 0.05
"""Lo que el hilo que entrega el buzón deja libre el turno cuando se lo cede al trabajo."""
FILE_WAIT_S = 1.0
"""Lo más que el trabajo espera al archivo del buzón si otro programa lo tiene tomado."""


class Outbox:
    def __init__(self, path: Path, client: ControlRoomClient, *, clock: Clock | None = None,
                 sleep: Callable[[float], None] = time.sleep,
                 retry_delays_s: tuple[float, ...] = RETRY_DELAYS_S,
                 wait_delays_s: tuple[float, ...] = WAIT_DELAYS_S,
                 sender_delays_s: tuple[float, ...] = SENDER_DELAYS_S) -> None:
        self.path = path
        self.client = client
        self._clock = clock or SystemClock()
        self._sleep = sleep
        self._retry_delays_s = retry_delays_s
        self._wait_delays_s = wait_delays_s
        self._sender_delays_s = sender_delays_s
        self._turn = threading.RLock()
        """Una entrega a la vez: el buzón sale en orden aunque hablen el trabajo y el hilo que lo entrega."""
        self._wanted = threading.Event()
        """El trabajo espera el turno (``_own_turn``): el hilo que entrega el buzón se lo cede después de este envío."""
        self._silent = threading.Event()
        """El Control Room no respondió la última vez: el trabajo no lo espera hasta que vuelva a responder."""
        self._stopped_by: Exception | None = None
        """Por qué se detuvo la última entrega del buzón (no responde, ya no acepta al robot, el archivo falló), o
        ``None``."""
        self._late: set[str] = set()
        self._filing = threading.RLock()
        """Cuida lo que está en memoria (``_unfiled``, ``_delivered``) y su paso al archivo."""
        self._unfiled: list[dict[str, Any]] = []
        """Envíos que todavía no se pudieron anotar en el archivo, en orden: van después de los que ya están ahí."""
        self._delivered: set[str] = set()
        """Envíos entregados que todavía no se pudieron borrar del archivo."""
        self._news = threading.Event()
        self._closing = threading.Event()
        self._starting = threading.Lock()
        self._sender: threading.Thread | None = None
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with closing(self._connect(timeout_s=10)) as connection:
            for statement in SCHEMA.split(";"):
                if statement.strip():
                    connection.execute(statement)

    def pending(self) -> int:
        """Cuántos envíos faltan por entregar. Si el archivo no se puede leer, al menos uno: no se sabe."""
        with self._filing:
            try:
                with closing(self._connect()) as connection:
                    filed = {row["clave"] for row in connection.execute("SELECT clave FROM envio")}
            except sqlite3.Error:
                return len(self._unfiled) or 1
            return len(filed - self._delivered) + len(self._unfiled)

    def rejected(self) -> list[dict[str, Any]]:
        with closing(self._connect()) as connection:
            return [dict(row) for row in connection.execute("SELECT * FROM rechazado ORDER BY seq")]

    # --- envíos ----------------------------------------------------------------------------------------------------

    @property
    def waited(self) -> int:
        """Cuántos envíos tuvieron que esperar en el buzón porque el Control Room no respondía."""
        return len(self._late)

    def later(self, method: str, resource: str, body: dict[str, Any] | None = None, *, key: str | None = None) -> None:
        """Un aviso de algo que ya ocurrió: queda en el buzón y lo entrega otro hilo, en orden. El trabajo sigue de
        inmediato, responda o no el Control Room; si lo rechaza, el aviso queda en ``rechazado`` y en el log."""
        self._store(key or uuid.uuid4().hex, method, resource, body)
        self._hand_over()

    def write(self, method: str, resource: str, body: dict[str, Any] | None = None, *,
              key: str | None = None, last: bool = False) -> dict[str, Any]:
        """Un cambio ya ocurrido del que el robot necesita la respuesta: se anota en el buzón y sale de inmediato. Si
        el Control Room no responde, queda en el buzón (lo entrega el otro hilo apenas responda) y levanta
        ``QueuedWriteError``; mientras siga sin responder, los siguientes no lo esperan. Si responde que no se puede,
        levanta su error y no queda nada.

        ``last``: el último de la ejecución, cuando ya no hay trabajo que demorar. Prueba de nuevo aunque el Control
        Room no haya respondido recién, con lo pendiente adelante: después el proceso termina y nadie lo entregaría."""
        key = key or uuid.uuid4().hex
        silent = "El Control Room no responde: el cambio quedó en el buzón y sale apenas responda"
        name = f"{method} {resource.split('?', 1)[0]}"
        if self._silent.is_set() and not last and self.pending():  # el otro hilo ya está probando
            self.later(method, resource, body, key=key)
            raise QueuedWriteError(silent, detail=name, filed=self._is_filed(key))
        with self._own_turn():  # si lo tenía el otro hilo, puede que recién se sepa que no responde
            if self.pending() and (last or not self._silent.is_set()):
                self.flush(retry=last, most_s=None if last else CATCH_UP_S)
            if self.pending():
                self.later(method, resource, body, key=key)
                raise QueuedWriteError(silent, detail=name, filed=self._is_filed(key))
            self._store(key, method, resource, body)
            try:
                answer = self._deliver(method, resource, body, key, patient=False)
            except (ControlRoomAnswerError, PayloadTooLargeError):
                self._remove(key)
                raise
            except ControlRoomAuthError as error:  # el cambio ya ocurrió: queda en el buzón hasta que se corrija
                self._note_failure(key, error)
                self._hand_over()
                raise QueuedWriteError("El Control Room no aceptó al robot: el cambio quedó en el buzón y sale cuando "
                                       "se corrija", detail=str(error), filed=self._is_filed(key)) from error
            except ControlRoomUnavailableError as error:
                self._note_failure(key, error)
                self._hand_over()
                raise QueuedWriteError(silent, detail=error.detail or name, filed=self._is_filed(key)) from error
            self._remove(key)
            return answer

    def send_now(self, method: str, resource: str, body: dict[str, Any] | None = None, *, key: str | None = None,
                 wait: bool = False, patient: bool = True) -> dict[str, Any]:
        """Sin buzón: o el Control Room responde ahora, o ``ControlRoomUnavailableError``. Antes entrega lo pendiente:
        con algo en el buzón, lo que se lee podría no estar al día.

        ``wait``: sin esta respuesta el trabajo se detiene, así que antes de darse por vencido lo espera (siempre con la
        misma clave: no se aplica dos veces). Si lo que pasa es que ya no acepta al robot, no hay nada que esperar.
        ``patient=False``: el trabajo puede seguir sin esta respuesta, así que no la pide de nuevo a un Control Room que
        se quedó callado."""
        if method != "GET":
            key = key or uuid.uuid4().hex
        started = time.monotonic()
        for attempt, delay in enumerate((*(self._wait_delays_s if wait else ()), None)):
            try:
                return self._ask(method, resource, body, key, patient=patient and not wait)
            except ControlRoomUnavailableError as error:
                if delay is None or time.monotonic() - started > WAIT_MOST_S:
                    raise
                if not attempt:
                    log.warning("El Control Room no responde y sin él no se puede seguir: se lo espera un par de "
                                "minutos (%s)", error)
                self._sleep(delay)
        raise AssertionError("inalcanzable")  # pragma: no cover

    def _ask(self, method: str, resource: str, body: dict[str, Any] | None, key: str | None, *,
             patient: bool) -> dict[str, Any]:
        with self._own_turn():
            if self.pending():
                self.flush(retry=True)
            if self.pending():
                if isinstance(self._stopped_by, ControlRoomAuthError):
                    raise self._stopped_by
                raise ControlRoomUnavailableError("Hay cambios en el buzón que el Control Room todavía no recibe",
                                                  detail=str(self._stopped_by) if self._stopped_by else None)
            return self._deliver(method, resource, body, key, patient=patient)

    def flush(self, *, retry: bool = False, most_s: float | None = None, yielding: bool = False) -> int:
        """Entrega lo pendiente, en orden. Se detiene en el primero que no sale (el Control Room no responde) y
        devuelve cuántos entregó; los que el Control Room rechaza pasan a ``rechazado``. Con ``retry``, cada uno con sus
        reintentos rápidos; con ``most_s``, no empieza otro pasado ese tiempo; con ``yielding``, tampoco si el trabajo
        espera el turno. Nunca levanta."""
        delivered = 0
        started = time.monotonic()
        with self._turn:
            self._stopped_by = None
            while (most_s is None or time.monotonic() - started < most_s) and not (
                    yielding and self._wanted.is_set()):
                try:
                    row = self._first()
                except sqlite3.Error as error:
                    log.warning("No se pudo leer el buzón de envíos: se vuelve a intentar (%s)", error)
                    self._stopped_by = error
                    return delivered
                if row is None:
                    return delivered
                try:
                    self._deliver(row["metodo"], row["ruta"], json.loads(row["cuerpo"]) if row["cuerpo"] else None,
                                  row["clave"], retry=retry, patient=False)
                except (ControlRoomAnswerError, PayloadTooLargeError) as error:  # repetirlo no sirve
                    self._reject(row, error)
                except (ControlRoomAuthError, ControlRoomUnavailableError) as error:
                    self._stopped_by = error
                    self._note_failure(row["clave"], error)
                    return delivered
                else:
                    self._remove(row["clave"])
                delivered += 1
            return delivered

    def close(self) -> None:
        """Al terminar el proceso: deja de entregar desde el otro hilo y entrega aquí lo último que quede. Con el
        Control Room callado no se lo espera: lo que quede en el buzón sale en la próxima ejecución. Nunca levanta."""
        self._closing.set()
        self._news.set()
        if not self._silent.is_set():
            self.flush()
        with self._filing:
            if not self._file():
                log.error("Quedaron %s aviso(s) sin anotar en el buzón de envíos: no van a llegar al Control Room",
                          len(self._unfiled))

    # --- detalle: entregar -------------------------------------------------------------------------------------------

    @contextmanager
    def _own_turn(self) -> Iterator[None]:
        """El turno para un envío cuya respuesta espera el trabajo. Con mucho en el buzón y un Control Room lento, el
        otro hilo no lo hace esperar a que salga todo: se lo cede apenas termina el que está entregando."""
        self._wanted.set()
        try:
            self._turn.acquire()
        finally:
            self._wanted.clear()
        try:
            yield
        finally:
            self._turn.release()

    def _hand_over(self) -> None:
        """Deja la entrega del buzón al otro hilo (lo crea la primera vez)."""
        with self._starting:
            if self._sender is None:
                self._sender = threading.Thread(target=self._send_pending, name="buzon-de-envios", daemon=True)
                self._sender.start()
        self._news.set()

    def _send_pending(self) -> None:
        """El hilo que entrega el buzón: apenas hay algo y, si el Control Room no responde, vuelve a probar."""
        while not self._closing.is_set():
            self._news.wait()
            self._news.clear()
            attempt = 0
            while not self._closing.is_set() and self.pending():
                try:
                    self.flush(yielding=True)
                    stopped = self._stopped_by
                except Exception as error:  # nada puede terminar este hilo: nadie más entregaría los avisos
                    log.exception("Falló la entrega del buzón de envíos; se vuelve a intentar")
                    stopped = error
                if stopped is None:
                    if attempt:
                        log.info("El Control Room volvió a responder: ya recibió lo que esperaba en el buzón")
                    attempt = 0
                    if self._wanted.is_set():  # sin esta pausa lo tomaría de nuevo antes que quien lo espera
                        self._closing.wait(YIELD_S)
                    continue
                if not attempt:
                    log.warning("El Control Room no recibe los avisos: %s en el buzón, salen apenas responda. El "
                                "trabajo sigue igual (%s)", self.pending(), stopped)
                self._closing.wait(self._sender_delays_s[min(attempt, len(self._sender_delays_s) - 1)])
                attempt += 1

    def _deliver(self, method: str, resource: str, body: dict[str, Any] | None, key: str | None, *,
                 retry: bool = True, patient: bool = True) -> dict[str, Any]:
        """Un envío, con sus reintentos rápidos. Sin ``patient``, no repite si el Control Room se quedó callado. Si en
        vez del Control Room contestó otro (una página de error de IIS), es que no responde."""
        delays = self._retry_delays_s if retry else ()
        for delay in (*delays, None):
            started = time.monotonic()
            try:
                answer = self.client.call(method, resource, body, key=key)
            except (ControlRoomAnswerError, ControlRoomAuthError, PayloadTooLargeError):
                self._silent.clear()  # respondió, aunque sea que no
                raise
            except ControlRoomError as error:
                if delay is None or (not patient and time.monotonic() - started >= SLOW_S):
                    self._note_silence()
                    if isinstance(error, ControlRoomUnavailableError):
                        raise
                    raise ControlRoomUnavailableError("El Control Room no responde", detail=str(error)) from error
                self._sleep(delay)
            else:
                self._silent.clear()
                return answer
        raise AssertionError("inalcanzable")  # pragma: no cover

    def _note_silence(self) -> None:
        self._silent.set()
        with self._filing:
            self._late.update(row["clave"] for row in self._unfiled)
            with self._tolerating("leer lo pendiente"), closing(self._connect()) as connection:
                self._late.update(row["clave"] for row in connection.execute("SELECT clave FROM envio"))

    # --- detalle: el archivo -----------------------------------------------------------------------------------------

    def _connect(self, *, timeout_s: float = FILE_WAIT_S) -> sqlite3.Connection:
        connection = sqlite3.connect(self.path, timeout=timeout_s, isolation_level=None)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA journal_mode = WAL")
        connection.execute("PRAGMA synchronous = FULL")
        return connection

    @contextmanager
    def _transaction(self) -> Iterator[sqlite3.Connection]:
        with closing(self._connect()) as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                yield connection
                connection.execute("COMMIT")
            except BaseException:
                with contextlib.suppress(sqlite3.Error):  # si ya se deshizo sola, importa el primer error
                    connection.execute("ROLLBACK")
                raise

    @contextmanager
    def _tolerating(self, what: str) -> Iterator[None]:
        try:
            yield
        except sqlite3.Error as error:
            log.warning("El archivo del buzón de envíos falló al %s: el trabajo sigue igual (%s)", what, error)

    def _store(self, key: str, method: str, resource: str, body: dict[str, Any] | None) -> None:
        """Anota un envío. Si el archivo falla en este momento, queda en memoria y se anota después, en su orden."""
        if self._silent.is_set():
            self._late.add(key)
        with self._filing:
            self._unfiled.append({
                "clave": key, "metodo": method, "ruta": resource, "creado": to_iso(self._clock.now()),
                "cuerpo": json.dumps(body, ensure_ascii=False, default=str) if body is not None else None})
            self._file()

    def _remove(self, key: str) -> None:
        """Olvida un envío entregado. Si no se puede borrar ahora, se borra después: no se entrega de nuevo."""
        with self._filing:
            self._unfiled = [row for row in self._unfiled if row["clave"] != key]
            self._delivered.add(key)
            self._file()

    def _file(self) -> bool:
        """Pasa al archivo lo que quedó en memoria. ``False`` si todavía no se puede."""
        with self._filing:
            if self._unfiled or self._delivered:
                try:
                    with self._transaction() as connection:
                        connection.executemany("INSERT OR IGNORE INTO envio (clave, metodo, ruta, cuerpo, creado)"
                                               " VALUES (:clave, :metodo, :ruta, :cuerpo, :creado)", self._unfiled)
                        connection.executemany("DELETE FROM envio WHERE clave = ?",
                                               [(key,) for key in self._delivered])
                except sqlite3.Error as error:
                    log.warning("No se pudo escribir el buzón de envíos: queda en memoria y se vuelve a intentar (%s)",
                                error)
                    return not self._unfiled
                self._unfiled.clear()
                self._delivered.clear()
            return True

    def _is_filed(self, key: str) -> bool:
        with self._filing:
            return all(row["clave"] != key for row in self._unfiled)

    def _first(self) -> dict[str, Any] | None:
        """El primero por entregar: del archivo y, si no se pudo anotar ahí, de la memoria."""
        with self._filing:
            self._file()
            with closing(self._connect()) as connection:
                for row in connection.execute("SELECT clave, metodo, ruta, cuerpo, creado FROM envio ORDER BY seq"):
                    if row["clave"] not in self._delivered:
                        return dict(row)
            return self._unfiled[0] if self._unfiled else None

    def _note_failure(self, key: str, error: Exception) -> None:
        with self._filing, self._tolerating("anotar la falla de un envío"), self._transaction() as connection:
            connection.execute("UPDATE envio SET intentos = intentos + 1, ultimo_error = ? WHERE clave = ?",
                               (str(error)[:500], key))

    def _reject(self, row: dict[str, Any], error: Exception) -> None:
        code = getattr(error, "error", None)
        stale = code == "item_cambiado"  # el ítem ya no estaba como decía el envío: no es una falla, ya no corresponde
        log.log(logging.WARNING if stale else logging.ERROR,
                "El Control Room rechazó un envío del buzón (%s %s): %s. Queda en el buzón como rechazado para "
                "revisarlo.", row["metodo"], row["ruta"].split("?", 1)[0], error)
        reason = f"{code}: {getattr(error, 'detail', None) or error}" if code else str(error)
        with self._filing, self._tolerating("anotar un envío rechazado"), self._transaction() as connection:
            connection.execute(
                "INSERT INTO rechazado (clave, metodo, ruta, cuerpo, creado, rechazado, error)"
                " VALUES (?, ?, ?, ?, ?, ?, ?)",
                (row["clave"], row["metodo"], row["ruta"], row["cuerpo"], row["creado"], to_iso(self._clock.now()),
                 reason[:2000]))
        self._remove(row["clave"])
