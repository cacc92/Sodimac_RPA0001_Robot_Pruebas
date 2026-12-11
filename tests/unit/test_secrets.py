"""Credenciales: la clave nunca se muestra y se registra en el enmascarador."""

import pytest

from rpa_core.errors import CredentialNotFoundError
from rpa_core.logs import mask
from rpa_core.secrets import Credential, MemoryCredentialStore


def test_la_clave_no_aparece_en_repr_ni_en_str():
    credential = Credential("X/Y", "robot", "Cl4ve-Oculta")
    assert "Cl4ve-Oculta" not in repr(credential)
    assert "Cl4ve-Oculta" not in str(credential)


def test_leer_registra_la_clave_en_el_enmascarador(clock):
    store = MemoryCredentialStore(clock=clock)
    store.set("X/Y", "robot", "Registrada-123")
    assert store.get("X/Y").last_written == clock.now()
    assert mask("Registrada-123") == "***"


def test_credencial_inexistente(clock):
    with pytest.raises(CredentialNotFoundError):
        MemoryCredentialStore(clock=clock).get("NO/EXISTE")
