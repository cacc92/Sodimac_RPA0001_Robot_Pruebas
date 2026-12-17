"""RPA0001 en el Control Room: lo que informa y sus comandos (reintentar y cerrar)."""

from __future__ import annotations

import json
import random
import re
from pathlib import Path

import pytest

from rpa0001 import control_room
from rpa0001.control_room import (
    close_item,
    close_request,
    manual_review,
    process_info,
    queue_handlers,
    retry_item,
)
from rpa0001.loader import QUEUE_NAME, load_personal_request
from rpa0001.settings import load
from rpa0001.worker import DATA, EX_CONTROL_ROOM, MANUAL_REVIEW, REVIEW, TECHNICAL, process_items
from rpa_core.agent import NO_CHANGE, OK, REJECTED, Command
from rpa_core.errors import ConfigurationError
from rpa_core.queue import COMPLETED, EXCEPTION, PENDING, WorkQueue
from rpa_core.secrets import MemoryCredentialStore
from tests.fake_control_room import TOKEN, FakeControlRoom
from tests.rpa0001_support import ScriptedSimulator, loaded_queue, write_config


def command(kind: str, **target: str) -> Command:
    return Command(command_id="c1", kind=kind, target=dict(target), requested_by="ana.perez",
                   requested_at="2026-12-11T15:00:00Z", reason="revisado")


def test_informa_su_proceso_y_la_revision_manual():
    info = process_info()
    assert (info.code, info.name, info.queue) == ("RPA0001", "Robot de pruebas", "RPA0001 - Cola de pruebas")
    assert manual_review({"status": PENDING, "progress": {MANUAL_REVIEW: "EX-S02: …"}}) == "EX-S02: …"
    assert manual_review({"status": COMPLETED, "progress": {MANUAL_REVIEW: "EX-S02: …"}}) is None


def test_reintentar_solo_items_en_revision_manual(tmp_path: Path):
    queue, request_id = loaded_queue(tmp_path / "rpa0001.db", 3)
    process_items(queue, ScriptedSimulator([REVIEW, DATA, TECHNICAL, TECHNICAL, TECHNICAL]))
    review, data, exhausted = queue.items(request_id=request_id)
    assert retry_item(command("retry_item"), queue).status == REJECTED
    assert retry_item(command("retry_item", item_uid=data.item_uid), queue).detail.endswith(
        "tiene un dato inválido (EX-N01): no se reintenta")
    assert exhausted.status == EXCEPTION  # los intentos agotados son No Completado: se cambian con change_status
    assert retry_item(command("retry_item", item_uid=exhausted.item_uid), queue).status == REJECTED
    outcome = retry_item(command("retry_item", item_uid=review.item_uid), queue)
    assert outcome.status == OK and "quedó Pendiente" in outcome.detail
    again = queue.item(review.item_uid)
    assert again.status == PENDING and again.attempts == 0 and MANUAL_REVIEW not in again.progress
    assert retry_item(command("retry_item", item_uid=review.item_uid), queue).status == REJECTED  # ya no está
    assert process_items(queue, ScriptedSimulator()).ok == 1  # el robot la toma en la próxima ejecución


def test_cerrar_un_item_y_una_solicitud(tmp_path: Path):
    queue, request_id = loaded_queue(tmp_path / "rpa0001.db", 3)
    first, _second, _third = queue.items(request_id=request_id)
    assert close_item(command("close_item", item_uid=first.item_uid), queue).status == OK
    closed = queue.item(first.item_uid)
    assert (closed.status, closed.exception_code) == (EXCEPTION, EX_CONTROL_ROOM)
    assert close_item(command("close_item", item_uid=first.item_uid), queue).status == NO_CHANGE
    outcome = close_request(command("close_request", request_id=request_id), queue)
    assert outcome.status == OK and outcome.detail.startswith("2 ítem(s)")
    assert close_request(command("close_request", request_id=request_id), queue).status == NO_CHANGE
    assert {item.status for item in queue.items(request_id=request_id)} == {EXCEPTION}


def test_el_token_sale_de_la_variable_o_del_administrador_de_credenciales(tmp_path: Path, monkeypatch):
    settings = load("dev", write_config(tmp_path))
    monkeypatch.setenv(control_room.TOKEN_ENV, "token-de-la-variable")
    assert control_room.control_room_token(settings) == "token-de-la-variable"
    monkeypatch.delenv(control_room.TOKEN_ENV)
    store = MemoryCredentialStore()
    store.set("RPA0001/ControlRoom", "rpa0001", "token-guardado")
    assert control_room.control_room_token(settings, store_factory=lambda: store) == "token-guardado"
    with pytest.raises(ConfigurationError, match="Falta el token"):
        control_room.control_room_token(settings, store_factory=MemoryCredentialStore)


def test_los_textos_del_robot_cumplen_los_largos_del_contrato():
    """Si no, el Control Room ignora todos los textos y muestra los genéricos (contrato, «Textos del robot»)."""
    texts = process_info().texts
    assert texts is control_room.TEXTS
    assert all(len(key) <= 40 and 0 < len(text) <= 80 for key, text in texts["steps"].items())
    assert set(texts["steps"]) == {"carga", "trabajo"}  # los pasos que anota la consola
    for key in ("close_item", "close_request", "stop"):
        assert len(texts[key]) <= 5 and all(0 < len(text) <= 300 for text in texts[key])
    assert 0 < len(texts["review"]) <= 300
    assert set(texts["retry"]) == {"EX-S01", "EX-S02"}  # las revisiones manuales de la simulación
    assert all(0 < len(entry["confirm"]) <= 200 and len(entry["note"]) <= 500 for entry in texts["retry"].values())
    assert texts["request_meta"] == {"items": "Ítems cargados"}
    assert list(texts["tasks"]) == ["cargar", "trabajar", "personales"] and len(texts["tasks"]) <= 20
    assert all(re.fullmatch(r"[A-Za-z0-9_.:-]{1,40}", code) and 0 < len(name) <= 80
               for code, name in texts["tasks"].items())


def test_el_agente_envia_el_telefono_ficticio_y_aplica_los_plazos(tmp_path: Path):
    """De punta a punta contra el Control Room falso: el teléfono viaja en ``personal`` y el agente, con el
    ``control.db`` del ejecutor, aplica los plazos que trae el latido."""
    with FakeControlRoom() as room:
        settings = load("dev", write_config(tmp_path, f'[control_room]\nurl = "{room.url}"\n'))
        _queue, request_id = loaded_queue(settings.queue_db, 2)
        agent = control_room.build_agent(settings, TOKEN)

        result = agent.cycle()

    assert agent.control is not None and result.retention is not None
    assert [room.items[f"{request_id}:{row}"]["personal"] for row in (1, 2)] == [
        {"Teléfono": "+56 9 0000 0001"}, {"Teléfono": "+56 9 0000 0002"}]
    assert agent.control.personal_data().anonymize_after_days == 90


def test_el_agente_envia_los_cuatro_datos_de_la_tarea_personales_solo_en_personal(tmp_path: Path):
    with FakeControlRoom() as room:
        settings = load("dev", write_config(tmp_path, f'[control_room]\nurl = "{room.url}"\n'))
        queue = WorkQueue(settings.queue_db, QUEUE_NAME, actor="ROBOT")
        request = load_personal_request(queue, 2, rng=random.Random(9))
        process_items(queue, ScriptedSimulator())
        control_room.build_agent(settings, TOKEN).cycle()

    sent = [room.items[item.item_uid] for item in queue.items(request_id=request.request_id)]
    assert [list(item["personal"]) for item in sent] == [["Teléfono", "Nombre", "RUT", "Correo"]] * 2
    assert [(item["status"], item["exception_code"]) for item in sent] == [(COMPLETED, None), (EXCEPTION, "EX-N01")]
    for item in sent:
        rest = json.dumps({key: value for key, value in item.items() if key != "personal"}, ensure_ascii=False)
        assert not any(value in rest for value in item["personal"].values())  # en ningún otro campo


# --- Cambiar estado (change_status) -------------------------------------------------------------------------------

def change(to: str, *uids: str) -> Command:
    return Command(command_id="c2", kind="change_status", target={"items": list(uids), "to": to},
                   requested_by="ana.perez", requested_at="2026-12-17T15:00:00Z", reason="Revisado en el sistema")


def test_declara_sus_intentos_pero_no_los_estados():
    info = process_info(5)
    assert info.max_attempts == 5
    assert not hasattr(info, "status_changes")  # «Cambiar estado» es del Control Room


def test_cambia_el_estado_de_varios_items_con_las_reglas_generales(tmp_path: Path):
    queue, request_id = loaded_queue(tmp_path / "rpa0001.db", 5)
    review, data, exhausted, done, pending = queue.items(request_id=request_id)
    queue.update_item(review.item_uid, event="X", progress={MANUAL_REVIEW: "EX-S02: revisión simulada"})
    queue.update_item(data.item_uid, event="X", status=EXCEPTION, exception_code="EX-N01")
    queue.update_item(exhausted.item_uid, event="X", status=EXCEPTION, exception_code="EX-S01", add_attempt=True)
    queue.update_item(done.item_uid, event="X", status=COMPLETED)
    handle = queue_handlers()["change_status"]

    outcome = handle(change("Pendiente", review.item_uid, data.item_uid, exhausted.item_uid, done.item_uid,
                            pending.item_uid, "R0:99"), queue)
    assert outcome.status == OK
    assert outcome.detail == ("3 ítems a Pendiente; 3 no: están Completado (1), ya estaban así (1),"
                              " no están en la cola (1)")
    for uid in (review.item_uid, data.item_uid, exhausted.item_uid):
        item = queue.item(uid)
        assert (item.status, item.exception_code, item.attempts) == (PENDING, None, 0)
        assert MANUAL_REVIEW not in item.progress  # pasar a Pendiente quita la revisión manual
    assert queue.history(review.item_uid)[-1]["actor"] == "CONTROL_ROOM:ana.perez"
    assert queue.history(review.item_uid)[-1]["event"] == "CAMBIO_DE_ESTADO"

    observed = handle(change("Completado con observaciones", data.item_uid), queue)
    item = queue.item(data.item_uid)
    assert observed.status == OK and (item.status, item.observation_code) == (COMPLETED, "OB-M01")
    assert item.observation_detail == "OB-M01: Completado desde el Control Room: Revisado en el sistema"
    assert handle(change("Completado con observaciones", data.item_uid), queue).status == NO_CHANGE
    assert handle(change("Pendiente", done.item_uid), queue).status == REJECTED  # terminó bien: no cambia

    closed = handle(change("No Completado", data.item_uid, exhausted.item_uid), queue)
    assert closed.status == OK and closed.detail == "2 ítems a No Completado"
    item = queue.item(data.item_uid)
    assert (item.status, item.exception_code, item.observation_code) == (EXCEPTION, EX_CONTROL_ROOM, None)


def test_sin_armar_nada_el_manejador_quita_la_revision_manual(tmp_path: Path):
    from rpa_core.agent import status_change_handler

    queue, request_id = loaded_queue(tmp_path / "rpa0001.db", 2)
    review, pending = queue.items(request_id=request_id)
    queue.update_item(review.item_uid, event="X", progress={MANUAL_REVIEW: "EX-S02: revisión simulada"})
    handle = status_change_handler()  # el que registra el agente para cualquier proceso
    outcome = handle(change("Pendiente", review.item_uid, pending.item_uid), queue)
    assert (outcome.status, outcome.detail) == (OK, "1 ítem a Pendiente; 1 no: ya estaban así (1)")
    assert MANUAL_REVIEW not in queue.item(review.item_uid).progress
    assert queue.item(review.item_uid).tag == review.tag  # sin Tags del proceso, queda el que tenía


def test_un_proceso_puede_cambiar_el_avance_de_cada_item(tmp_path: Path):
    from rpa_core.agent import status_change_handler

    queue, request_id = loaded_queue(tmp_path / "rpa0001.db", 2)
    first, second = queue.items(request_id=request_id)
    for item in (first, second):
        queue.update_item(item.item_uid, event="X", progress={MANUAL_REVIEW: "EX-S02: revisar", "etapa": "b"})
    handle = status_change_handler(progress=lambda item, to: {MANUAL_REVIEW: None, "etapa": None}
                                   if item.item_uid == first.item_uid else {MANUAL_REVIEW: None})
    assert handle(change("Pendiente", first.item_uid, second.item_uid), queue).status == OK
    assert "etapa" not in queue.item(first.item_uid).progress
    assert queue.item(second.item_uid).progress.get("etapa") == "b"


def test_un_cambio_de_estado_mal_formado_se_rechaza(tmp_path: Path):
    queue, _ = loaded_queue(tmp_path / "rpa0001.db", 1)
    handle = queue_handlers()["change_status"]
    assert handle(change("Completado"), queue).status == REJECTED
    assert handle(change("Pendiente"), queue).detail == "Faltan los ítems (target.items, de 1 a 1000)"


def test_el_proceso_termina_lo_suyo_despues_y_un_error_suyo_no_deshace_el_cambio(tmp_path: Path):
    from rpa_core.agent import status_change_handler

    queue, request_id = loaded_queue(tmp_path / "rpa0001.db", 2)
    first, second = queue.items(request_id=request_id)
    seen: list[tuple[list[str], str]] = []
    handle = status_change_handler(on_changed=lambda uids, to: seen.append((uids, to)))
    assert handle(change("No Completado", first.item_uid), queue).status == OK
    assert seen == [([first.item_uid], "No Completado")]

    def broken(uids: list[str], to: str) -> None:
        raise RuntimeError("sin disco")

    assert status_change_handler(on_changed=broken)(change("No Completado", second.item_uid), queue).status == OK
    assert queue.item(second.item_uid).status == EXCEPTION
