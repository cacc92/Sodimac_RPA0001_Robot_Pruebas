"""Consola de RPA0001: cargar la cola ficticia, trabajarla, mirar la cola y el agente del Control Room.

Desde el agente 3.0.0 cada comando parte con la línea de arranque que le entrega el agente de escritorio por la entrada
estándar (``rpa_core.bootstrap``): la dirección del Control Room, el token del robot y, en una ejecución, quién la
pidió, sus tareas y sus credenciales. Sus variables las pide al Control Room (``settings.DECLARATION``). No lee
archivos de configuración ni el entorno: iniciado a mano, termina con un mensaje que lo explica.

Códigos de salida (los mismos de RPA00166): 0 bien; 3 quedaron ítems en revisión manual; 5 quedaron ítems No
Completado (EX-N01: datos inválidos o, en la tarea «personales», excepciones previstas); 1 error; 70 error no
controlado; 130 cancelado con Ctrl+C.
"""

from __future__ import annotations

import argparse
import logging
import random
from collections.abc import Mapping, Sequence
from typing import IO, Any

from pydantic import ValidationError

from rpa0001 import PROCESS_CODE, PROCESS_NAME, control_room
from rpa0001.loader import LOADER, QUEUE_NAME, load_fake_request, load_personal_request
from rpa0001.settings import (
    DECLARATION,
    FICTITIOUS_ACCOUNT,
    ControlRoomSettings,
    Settings,
    SimulationSettings,
    defaults,
    load,
)
from rpa0001.worker import (
    DATA,
    OK,
    REVIEW,
    ROBOT,
    TECHNICAL,
    Simulator,
    WorkSummary,
    label,
    manual_review_of,
    planned_of,
    process_items,
    workable,
)
from rpa_core.agent import ControlRoomError
from rpa_core.bootstrap import read as read_start
from rpa_core.central import (
    ControlRoomLogHandler,
    ControlRoomQueue,
    NotCentralError,
    RobotPausedError,
    RunBusyError,
    queue_left_here,
)
from rpa_core.cli import (
    EXIT_BAD_INPUT,
    EXIT_ERROR,
    EXIT_EXPCLASS02,
    EXIT_INTERRUPTED,
    EXIT_OK,
    EXIT_UNEXPECTED,
    exit_code_for,
    run_command,
)
from rpa_core.errors import ConfigurationError, RpaError
from rpa_core.locks import single_instance
from rpa_core.logs import mask, setup_logging
from rpa_core.queue import ItemRecord, WorkQueue
from rpa_core.runs import STEP_LOAD, STEP_WORK
from rpa_core.settings import load_variables
from rpa_core.timeutil import from_iso, to_local

log = logging.getLogger(__name__)

_ORIGIN_MAX = 80
CANCELLED = "Ejecución cancelada (Ctrl+C)"
REVIEW_TOTAL = "En revisión manual"

EXIT_LABELS = {
    EXIT_OK: "OK",
    EXIT_BAD_INPUT: "Terminó con ítems No Completado (EX-N01, simulados)",
    EXIT_EXPCLASS02: "Terminó con ítems en revisión manual o con los intentos agotados (fallas simuladas)",
    EXIT_ERROR: "Terminó con error",
    EXIT_UNEXPECTED: "Error no controlado",
    EXIT_INTERRUPTED: CANCELLED,
}
RESULT_TEXT = {OK: "Completado", DATA: "No Completado (EX-N01, dato inválido)", REVIEW: "en revisión manual",
               TECHNICAL: "falla técnica (EX-S01): se reintenta"}
PLANNED_TEXT = "No Completado (EX-N01, excepción prevista)"
PLANNED_DETAIL = {"label": "Excepciones previstas",
                  "value": "En la solicitud con datos personales, las filas pares quedan No Completado (EX-N01)"}


def exit_label(code: int) -> str:
    return f"{EXIT_LABELS.get(code, 'Terminó con error')} (código {code})"


def verdict(code: int, *, open_cases: bool = False) -> str:
    """«OK», «con observaciones» o «con errores», como en RPA00166."""
    if code == EXIT_OK:
        return "con observaciones" if open_cases else "OK"
    return "con observaciones" if code == EXIT_BAD_INPUT else "con errores"


def work_exit_code(summary: WorkSummary) -> int:
    if summary.revision or summary.sistema:
        return EXIT_EXPCLASS02
    return EXIT_BAD_INPUT if summary.negocio else EXIT_OK


# --- Configuración y opciones --------------------------------------------------------------------------

def _settings(args: argparse.Namespace, *, lenient: bool = False) -> Settings:
    """La configuración de este comando: la conexión y las credenciales del arranque, y las variables del Control Room.

    ``lenient`` (el agente): si el Control Room no responde o le falta un valor, sigue con los valores del código, así
    el agente igual manda su latido y aplica comandos.
    """
    def fetch(control: ControlRoomSettings) -> Mapping[str, Any]:
        try:
            return load_variables(control_room.client_for(control), DECLARATION)
        except (ConfigurationError, ControlRoomError) as error:
            if not lenient:
                raise
            log.warning("Sin las variables del Control Room (se usan las del código): %s", error)
            return defaults()

    return load(args.start, fetch)


def _simulation(settings: Settings, args: argparse.Namespace) -> SimulationSettings:
    """La simulación de la configuración con lo que se cambió al ejecutar (porcentajes y ``--rapido``)."""
    changes: dict[str, Any] = {}
    for option, key in (("negocio", "porcentaje_negocio"), ("sistema", "porcentaje_sistema"),
                        ("revision", "porcentaje_revision")):
        if getattr(args, option, None) is not None:
            changes[key] = getattr(args, option)
    if getattr(args, "rapido", False):
        changes.update(segundos_min=0.0, segundos_max=0.0)
    if not changes:
        return settings.simulacion
    try:
        return SimulationSettings.model_validate({**settings.simulacion.model_dump(), **changes})
    except ValidationError as error:
        raise ConfigurationError("Las opciones de la simulación no son válidas", detail=str(error)) from None


def _positive(text: str) -> int:
    value = int(text)
    if value < 1:
        raise argparse.ArgumentTypeError("debe ser un número mayor que cero")
    return value


def _percent(text: str) -> float:
    value = float(text)
    if not 0 <= value <= 100:
        raise argparse.ArgumentTypeError("debe ser un porcentaje entre 0 y 100")
    return value


def _clean_origin(text: str | None) -> str | None:
    value = (text or "").strip()
    if not value or len(value) > _ORIGIN_MAX or any(not char.isprintable() for char in value):
        return None
    return value


def _origin_option(text: str) -> str:
    value = _clean_origin(text)
    if value is None:
        raise argparse.ArgumentTypeError(f"debe ser un texto de una línea de hasta {_ORIGIN_MAX} caracteres")
    return value


def _origin(args: argparse.Namespace, settings: Settings) -> str:
    """Quién lanzó la ejecución: ``--origen``, el que dice el agente de escritorio al partir, o «manual»."""
    return getattr(args, "origen", None) or _clean_origin(settings.origin) or "manual"


def _local(iso_text: str | None) -> str:
    if not iso_text:
        return "—"
    try:
        return f"{to_local(from_iso(iso_text)):%d-%m-%Y %H:%M}"
    except ValueError:
        return iso_text


# --- Pausa y registro de ejecuciones (Control Room) -----------------------------------------------------

def _pause_message(pause: dict[str, Any]) -> str:
    """La pausa del Control Room (``since``, ``by`` y ``reason``) dicha para la consola."""
    reason = f": {pause.get('reason')}" if pause.get("reason") else ""
    since = f" desde el {_local(pause.get('since'))}" if pause.get("since") else ""
    by = pause.get("by") or "una persona"
    return f"El robot está en pausa{since}, pedida por {by} desde el Control Room{reason}."


class RunLog:
    """La ejecución en el Control Room. Empezarla necesita al Control Room (sin él no hay trabajo nuevo); su avance y
    su cierre nunca detienen el trabajo: el avance se anota en el log si falla y el cierre pasa por el buzón."""

    def __init__(self, center: control_room.Center, command: str, origin: str) -> None:
        self._runs = center.runs
        self.run_id: str | None = center.runs.start(command, origin)

    def step(self, step: str, *, done: int | None = None, total: int | None = None) -> None:
        try:
            self._runs.progress(step, done=done, total=total)
        except Exception as error:
            log.warning("No se pudo anotar el avance de la ejecución para el Control Room: %s", error)

    def finish(self, code: int, summary: dict[str, Any]) -> None:
        open_cases = bool(summary.get("totals", {}).get(REVIEW_TOTAL) or summary.get("stopped_by_pause"))
        self._runs.finish(exit_code=code, exit_label=exit_label(code), verdict=verdict(code, open_cases=open_cases),
                          summary=summary)


def requested_tasks(settings: Settings) -> tuple[str, ...] | None:
    """Las tareas que eligió el Control Room (llegan en la línea de arranque), en el orden del catálogo, o ``None`` si
    no eligió. Si no conoce una, ``ValueError`` con el mensaje para la consola (el Control Room lo muestra en el
    resultado de la orden)."""
    if not settings.tasks:
        return None
    wanted = [part.strip() for part in settings.tasks if part.strip()]
    unknown = [task for task in wanted if task not in control_room.TASKS]
    if unknown:
        raise ValueError(f"La tarea «{unknown[0][:40]}» no existe en este robot: las tareas son "
                         f"{', '.join(control_room.TASKS)}. No se trabajó.")
    return tuple(task for task in control_room.TASKS if task in wanted)


def run_summary(queue: WorkQueue, summary: WorkSummary, files: list[dict[str, Any]], simulation: SimulationSettings,
                error: str | None = None, tasks: tuple[str, ...] | None = None) -> dict[str, Any]:
    """El resumen que muestra el Control Room: lo trabajado, cómo quedaron los ítems tomados y sus detalles."""
    totals: dict[str, int] = {}
    for uid in summary.touched:
        try:
            item = queue.item(uid)
        except RpaError:  # el Control Room no responde: el resumen sale sin los totales
            break
        if item is not None:
            key = REVIEW_TOTAL if manual_review_of(item) else item.status
            totals[key] = totals.get(key, 0) + 1
    details = [{"label": "Fallas simuladas",
                "value": f"dato inválido {simulation.porcentaje_negocio:g} %, falla técnica "
                         f"{simulation.porcentaje_sistema:g} %, revisión manual {simulation.porcentaje_revision:g} %"},
               {"label": "Reintentos por fallas técnicas", "value": str(summary.reintentos)}]
    if summary.resumed:
        details.append({"label": "Ítems retomados de una ejecución cortada", "value": str(summary.resumed)})
    if tasks is not None:
        details.insert(0, {"label": "Tareas", "value": ", ".join(control_room.TASKS[task] for task in tasks)})
        if control_room.TASK_PERSONAL in tasks:
            details.append(dict(PLANNED_DETAIL))
    return {"files": files, "processed": summary.processed(), "totals": totals, "retries": summary.reintentos,
            "stopped_by_pause": summary.stopped_by_pause, "error": error, "details": details}


# --- Comandos ------------------------------------------------------------------------------------------

def _center(settings: Settings, component: str) -> control_room.Center:
    return control_room.Center(settings, component)


def cmd_cargar(args: argparse.Namespace) -> int:
    settings = _settings(args)
    count = args.items or settings.simulacion.items_por_carga
    center = _center(settings, "cargar")
    try:
        request = load_fake_request(center.queue(LOADER), count)
    finally:
        center.close()
    print(f"Solicitud {request.request_ref} cargada con {count} ítems ficticios en la cola «{QUEUE_NAME}» del "
          "Control Room.")
    return EXIT_OK


def cmd_cola(args: argparse.Namespace) -> int:
    settings = _settings(args)
    center = _center(settings, "cola")
    try:
        return _show_queue(args, center.queue(ROBOT))
    finally:
        center.close()


def _show_queue(args: argparse.Namespace, queue: Any) -> int:
    if args.solicitud:
        request = queue.request_by_ref(args.solicitud)
        if request is None:
            print(f"No existe la solicitud {args.solicitud} en la cola.")
            return EXIT_BAD_INPUT
        print(f"{request.request_ref}: {request.source_name}, cargada el {_local(request.received_at)}")
        for item in queue.items(request_id=request.request_id):
            state = f"{item.status}, en revisión manual" if manual_review_of(item) else item.status
            code = f" ({item.exception_code})" if item.exception_code else ""
            print(f"  fila {item.row_number:>4}  {item.key:<8}  {state + code:<36}  {item.payload.get('producto', '')}")
        return EXIT_OK
    requests = queue.requests(limit=args.limite)
    if not requests:
        print("La cola no tiene solicitudes: cargue una con «python -m rpa0001 cargar».")
    for request in requests:
        counts = ", ".join(f"{number} {status}"
                           for status, number in queue.counts(request_id=request.request_id).items() if number)
        print(f"{request.request_ref}  {_local(request.received_at)}  {request.source_name}: {counts}")
    return EXIT_OK


def cmd_procesar(args: argparse.Namespace) -> int:
    return _work(args, command="procesar", load=None)


def cmd_ejecutar(args: argparse.Namespace) -> int:
    settings = _settings(args)
    try:
        tasks = requested_tasks(settings)
    except ValueError as error:
        print(error)
        return EXIT_ERROR
    count = args.items or settings.simulacion.items_por_carga
    load_count = None if args.sin_cargar or not settings.simulacion.cargar_al_ejecutar else count
    personal_count = None
    if tasks is not None:  # lo que eligió el Control Room manda sobre la configuración
        load_count = count if control_room.TASK_LOAD in tasks else None
        personal_count = count if control_room.TASK_PERSONAL in tasks else None
    return _work(args, command="ejecutar", load=load_count, personal=personal_count, settings=settings, tasks=tasks)


def _work(args: argparse.Namespace, *, command: str, load: int | None, personal: int | None = None,
          settings: Settings | None = None, tasks: tuple[str, ...] | None = None) -> int:
    """Carga una solicitud ficticia (si ``load``) y una con datos personales (si ``personal``, la tarea
    «personales»), y trabaja los Pendiente, con su registro para el Control Room. Si el Control Room eligió las tareas
    y no está «trabajar», solo trabaja la solicitud con datos personales, si la cargó."""
    settings = settings or _settings(args)
    setup_logging(command, log_dir=settings.paths.logs_dir, console=args.verbose)
    simulation = _simulation(settings, args)
    simulator = Simulator(simulation, rng=random.Random())
    center = _center(settings, command)
    try:
        with single_instance(settings.worker_lock, what="el trabajo del robot"):
            return _work_with(args, center, command=command, load=load, personal=personal, simulation=simulation,
                              simulator=simulator, tasks=tasks, settings=settings)
    finally:
        center.close()


def _work_with(args: argparse.Namespace, center: control_room.Center, *, command: str, load: int | None,
               personal: int | None, simulation: SimulationSettings, simulator: Simulator,
               tasks: tuple[str, ...] | None, settings: Settings) -> int:
    center.outbox.flush()  # lo que quedó en el buzón sale antes que todo lo nuevo
    try:
        if left := queue_left_here(center.client, settings.queue_db, control_room.QUEUE_NAME):
            print(mask(left))
            return EXIT_ERROR
        run = RunLog(center, command, _origin(args, settings))
    except RobotPausedError as paused:
        print(f"{_pause_message(paused.pause)} No se trabaja hasta que se reanude.")
        return EXIT_OK
    except RunBusyError as busy:
        print(f"El robot ya tiene una ejecución en curso en {busy.run.get('host') or 'otra máquina'}: una a la vez.")
        return EXIT_ERROR
    except NotCentralError:
        print("La cola de este robot todavía no pasó al Control Room: la pasa su agente al partir.")
        return EXIT_ERROR
    except ControlRoomError as error:
        print(mask(f"El Control Room no responde: sin él no se trabaja ({error})."))
        return EXIT_ERROR
    center.log_handler.set_run(run.run_id)
    log.info("Ejecución %s en marcha: %s, origen %s", run.run_id, command, _origin(args, settings))
    account = settings.credentials.get(FICTITIOUS_ACCOUNT)
    if account is not None:  # nunca se conecta a nada: solo muestra que la credencial llegó (la clave no se escribe)
        log.info("Cuenta del sistema ficticio recibida del Control Room: usuario %s", account.user or "(sin usuario)")
    queue = center.queue(ROBOT, run.run_id)
    loader_queue = center.queue(LOADER, run.run_id)
    summary = WorkSummary()
    files: list[dict[str, Any]] = []
    try:
        try:
            if load:
                run.step(STEP_LOAD)
                request = load_fake_request(loader_queue, load)
                files.append({"name": request.source_name, "result": "Cargada", "request_ref": request.request_ref,
                              "rows": load, "pending": load, "rejected": 0})
                print(f"Solicitud {request.request_ref} cargada con {load} ítems ficticios.")
            mine = None
            if personal:
                run.step(STEP_LOAD)
                mine = load_personal_request(loader_queue, personal)
                files.append({"name": mine.source_name, "result": "Cargada", "request_ref": mine.request_ref,
                              "rows": personal, "pending": personal, "rejected": 0})
                print(f"Solicitud {mine.request_ref} cargada con {personal} ítems ficticios con datos personales: "
                      "las filas impares terminan Completado y las pares No Completado.")
            if tasks is None or control_room.TASK_WORK in tasks:
                _work_items(args, run, queue, simulator, summary)
            elif mine is not None:  # solo «personales»: trabaja su solicitud, nada más de la cola
                _work_items(args, run, queue, simulator, summary, request_id=mine.request_id)
            else:
                print("No se trabajan los ítems: el Control Room pidió solo cargar.")
        except KeyboardInterrupt:
            run.finish(EXIT_INTERRUPTED, run_summary(queue, summary, files, simulation, error=CANCELLED, tasks=tasks))
            raise
        except Exception as error:
            code = exit_code_for(error) if isinstance(error, RpaError) else EXIT_UNEXPECTED
            run.finish(code, run_summary(queue, summary, files, simulation,
                                         error=mask(f"{type(error).__name__}: {error}"), tasks=tasks))
            raise
        code = work_exit_code(summary)
        log.info("Ejecución %s terminada: %s", run.run_id, exit_label(code))
        run.finish(code, run_summary(queue, summary, files, simulation, tasks=tasks))
        _print_summary(summary, code)  # también en el registro de la ejecución, como todo lo que muestra
    finally:
        center.log_handler.set_run(None)
    return code


def _work_items(args: argparse.Namespace, run: RunLog, queue: ControlRoomQueue, simulator: Simulator,
                summary: WorkSummary, *, request_id: str | None = None) -> None:
    """Trabaja los Pendiente de toda la cola o de la solicitud ``request_id`` (cada uno tomado con préstamo del
    Control Room, que también dice si hay pausa) y anota el avance."""
    run.step(STEP_WORK, done=0, total=len(workable(queue, request_id)))
    process_items(queue, simulator, progress=lambda done, total: run.step(STEP_WORK, done=done, total=total),
                  on_item=_print_item, limit=args.limite, summary=summary, request_id=request_id)


def _print_item(item: ItemRecord, result: str) -> None:
    text = PLANNED_TEXT if result == DATA and planned_of(item) == DATA else RESULT_TEXT[result]
    print(f"  {label(item)}: {text}")


def _print_summary(summary: WorkSummary, code: int) -> None:
    if summary.resumed:
        print(f"Se retomaron {summary.resumed} ítem(s) que quedaron Procesando de una ejecución que se cortó.")
    print(f"Terminado: {summary.ok} completado(s), {summary.negocio} No Completado (EX-N01), {summary.sistema} No "
          f"Completado por intentos agotados (EX-S01), {summary.revision} en revisión manual y {summary.reintentos}"
          f" reintento(s). {exit_label(code)}.")
    if summary.stopped_by_pause:
        print("Se detuvo por la pausa pedida desde el Control Room: el resto queda para cuando se reanude.")


def cmd_agente(args: argparse.Namespace) -> int:
    """Agente del Control Room: envía el latido, la cola y las ejecuciones y aplica los comandos que lleguen."""
    settings = _settings(args, lenient=True)
    setup_logging("agente", log_dir=settings.paths.logs_dir, console=True)
    agent = control_room.build_agent(settings)
    logging.getLogger().addHandler(ControlRoomLogHandler(agent.client, "agente"))  # su registro, también allá
    with single_instance(settings.paths.runtime_dir / "agente.lock", what="el agente del Control Room"):
        if args.una_vez:
            result = agent.cycle()
            print(f"Control Room {agent.client.base_url}: {result.summary()}.")
            try:
                commands = agent.process_commands(0)
            except ControlRoomError as error:
                print(mask(f"No se pudieron pedir los comandos del Control Room: {error}"))
            else:
                if commands:
                    print(f"Comandos del Control Room atendidos: {commands} (el detalle queda en logs\\agente.jsonl).")
            return EXIT_OK
        print(f"Agente del Control Room en marcha: envía el estado del robot a {agent.client.base_url} cada "
              f"{settings.control_room.intervalo_s:g} s y aplica los comandos que lleguen (pausar, reanudar, "
              "reintentar, cerrar). Nunca toca un sistema real. Ctrl+C lo detiene.")
        agent.run_forever()
    return EXIT_OK


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="rpa0001", description=f"{PROCESS_CODE} - {PROCESS_NAME}: cola ficticia "
                                     "para probar el Control Room (no toca ningún sistema real)")
    parser.add_argument("-v", "--verbose", action="store_true", help="muestra los logs en la consola")
    commands = parser.add_subparsers(dest="command", required=True, metavar="comando")

    cargar = commands.add_parser("cargar", help="carga en la cola una solicitud con ítems ficticios")
    cargar.add_argument("--items", type=_positive, help="cuántos ítems (por defecto simulacion.items_por_carga)")
    cargar.set_defaults(handler=cmd_cargar)

    cola = commands.add_parser("cola", help="muestra las últimas solicitudes de la cola o los ítems de una")
    cola.add_argument("--solicitud", help="referencia de la solicitud: R-AAAAMMDD-NNNN")
    cola.add_argument("--limite", type=_positive, default=10, help="cuántas solicitudes (por defecto 10)")
    cola.set_defaults(handler=cmd_cola)

    procesar = commands.add_parser("procesar", help="trabaja los ítems Pendiente de la cola")
    ejecutar = commands.add_parser("ejecutar", help="todo el proceso: carga una solicitud ficticia y trabaja los "
                                                    "Pendiente")
    for work, handler in ((procesar, cmd_procesar), (ejecutar, cmd_ejecutar)):
        work.add_argument("--limite", type=_positive, help="máximo de ítems a terminar (por defecto, todos)")
        work.add_argument("--negocio", type=_percent, help="%% de ítems con dato inválido (EX-N01)")
        work.add_argument("--sistema", type=_percent, help="%% de intentos con falla técnica (EX-S01)")
        work.add_argument("--revision", type=_percent, help="%% de ítems que quedan en revisión manual (EX-S02)")
        work.add_argument("--rapido", action="store_true", help="sin demora por ítem")
        work.add_argument("--origen", type=_origin_option,
                          help="quién la lanza, para el Control Room: programado, manual o control_room:<usuario> "
                               "(por defecto, el que dice el agente de escritorio, o manual)")
        work.set_defaults(handler=handler)
    ejecutar.add_argument("--items", type=_positive, help="ítems de la solicitud que carga (por defecto "
                                                          "simulacion.items_por_carga)")
    ejecutar.add_argument("--sin-cargar", action="store_true", help="no carga una solicitud nueva: solo trabaja")

    agente = commands.add_parser("agente", help="agente del Control Room: envía el estado del robot, la cola y las "
                                                "ejecuciones, y aplica sus comandos")
    agente.add_argument("--una-vez", action="store_true", help="un solo ciclo y termina (para probar la conexión)")
    agente.set_defaults(handler=cmd_agente)

    return parser


def main(argv: Sequence[str] | None = None, *, stdin: IO[str] | None = None) -> int:
    """Lee la línea de arranque (``stdin``; en las pruebas, un texto) y corre el comando."""
    args = build_parser().parse_args(argv)

    def started(parsed: argparse.Namespace) -> int:
        parsed.start = read_start(stdin)
        return int(parsed.handler(parsed))

    return run_command(started, args, command_name=args.command)
