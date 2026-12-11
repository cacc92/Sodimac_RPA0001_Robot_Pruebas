"""Credenciales del robot en el Administrador de credenciales de Windows.

Las claves viven solo ahí, cifradas por Windows para la cuenta que ejecuta el robot. Nunca se
escriben en código, configuración, logs ni capturas. Para operarlas, ver ``rpa_core.cli``.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, Protocol

from rpa_core.errors import ConfigurationError, CredentialNotFoundError, EnvironmentNotReadyError
from rpa_core.logs import register_secret
from rpa_core.timeutil import Clock, SystemClock

_ERROR_NOT_FOUND = 1168


@dataclass(frozen=True)
class Credential:
    target: str
    username: str
    password: str = field(repr=False)
    last_written: datetime | None = None
    """Última vez que se actualizó la credencial (UTC). Sirve para rearmar un ingreso bloqueado."""

    def __str__(self) -> str:
        return f"Credential(target={self.target!r}, username={self.username!r}, password=***)"


class CredentialStore(Protocol):
    def get(self, target: str) -> Credential: ...

    def set(self, target: str, username: str, password: str) -> None: ...

    def delete(self, target: str) -> None: ...


def _validate_target(target: str) -> None:
    if not target or len(target) > 256 or any(char in target for char in "\r\n\t"):
        raise ConfigurationError(f"Nombre de credencial inválido: {target!r}")


class WindowsCredentialStore:
    """Credenciales genéricas del usuario de Windows que ejecuta el robot."""

    def __init__(self) -> None:
        try:
            import pywintypes  # noqa: F401
            import win32cred  # noqa: F401
        except ImportError as exc:  # pragma: no cover - solo fuera de Windows
            raise EnvironmentNotReadyError(
                "pywin32 no está instalado: no se puede usar el Administrador de credenciales"
            ) from exc

    def get(self, target: str) -> Credential:
        import pywintypes
        import win32cred

        _validate_target(target)
        try:
            raw = win32cred.CredRead(Type=win32cred.CRED_TYPE_GENERIC, TargetName=target)
        except pywintypes.error as exc:
            if exc.winerror == _ERROR_NOT_FOUND:
                raise CredentialNotFoundError(
                    f"No existe la credencial {target!r} en el Administrador de credenciales de esta cuenta",
                    detail="créela con el comando 'secrets set'",
                ) from exc
            raise EnvironmentNotReadyError(f"No se pudo leer la credencial {target!r}", detail=str(exc)) from exc
        blob = raw.get("CredentialBlob") or b""
        password = blob.decode("utf-16-le") if isinstance(blob, bytes) else str(blob)
        register_secret(password)
        return Credential(
            target=target,
            username=raw.get("UserName") or "",
            password=password,
            last_written=_to_utc(raw.get("LastWritten")),
        )

    def set(self, target: str, username: str, password: str) -> None:
        import pywintypes
        import win32cred

        _validate_target(target)
        if not username or not password:
            raise ConfigurationError("El usuario y la clave no pueden estar vacíos")
        register_secret(password)
        try:
            win32cred.CredWrite(
                {
                    "Type": win32cred.CRED_TYPE_GENERIC,
                    "TargetName": target,
                    "UserName": username,
                    "CredentialBlob": password,
                    "Persist": win32cred.CRED_PERSIST_LOCAL_MACHINE,
                    "Comment": "Credencial de robot RPA",
                },
                0,
            )
        except pywintypes.error as exc:
            raise EnvironmentNotReadyError(f"No se pudo guardar la credencial {target!r}", detail=str(exc)) from exc

    def delete(self, target: str) -> None:
        import pywintypes
        import win32cred

        _validate_target(target)
        try:
            win32cred.CredDelete(Type=win32cred.CRED_TYPE_GENERIC, TargetName=target)
        except pywintypes.error as exc:
            if exc.winerror != _ERROR_NOT_FOUND:
                raise EnvironmentNotReadyError(f"No se pudo borrar la credencial {target!r}", detail=str(exc)) from exc


class MemoryCredentialStore:
    """Almacén en memoria para pruebas y simulaciones. ``clock`` fija la fecha de actualización."""

    def __init__(self, clock: Clock | None = None) -> None:
        self._items: dict[str, Credential] = {}
        self._clock = clock or SystemClock()

    def get(self, target: str) -> Credential:
        try:
            credential = self._items[target]
        except KeyError:
            raise CredentialNotFoundError(f"No existe la credencial {target!r}") from None
        register_secret(credential.password)
        return credential

    def set(self, target: str, username: str, password: str) -> None:
        _validate_target(target)
        register_secret(password)
        self._items[target] = Credential(target, username, password, self._clock.now())

    def delete(self, target: str) -> None:
        self._items.pop(target, None)


def _to_utc(value: Any) -> datetime | None:
    """Convierte la fecha de pywin32 (subclase de datetime) a un datetime normal en UTC."""
    if value is None:
        return None
    moment = datetime(
        value.year, value.month, value.day, value.hour, value.minute, value.second, value.microsecond,
        tzinfo=value.tzinfo,
    )
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=UTC)
    return moment.astimezone(UTC)
