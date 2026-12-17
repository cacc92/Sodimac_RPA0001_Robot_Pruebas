"""RPA0001 en el Control Room: lo que informa y sus comandos (reintentar y cerrar)."""

from __future__ import annotations

import json
import random
import re
from pathlib import Path

import pytest

from rpa0001 import control_room
from rpa0001.control_room import close_item, close_request, manual_review, process_info, retry_item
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
    for item in (review, exhausted):
        outcome = retry_item(command("retry_item", item_uid=item.item_uid), queue)
        assert outcome.status == OK and "quedó Pendiente" in outcome.detail
        again = queue.item(item.item_uid)
        assert again.status == PENDING and again.attempts == 0 and MANUAL_REVIEW not in again.progress
    assert retry_item(command("retry_item", item_uid=review.item_uid), queue).status == REJECTED  # ya no está
    assert process_items(queue, ScriptedSimulator()).ok == 2  # el robot las toma en la próxima ejecución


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
