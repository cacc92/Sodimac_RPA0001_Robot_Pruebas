"""Excepciones del framework, con la semántica de Blue Prism.

- ``BusinessRuleException``: el dato o la regla de negocio impiden seguir. Nunca se reintenta.
- ``SystemException``: falla técnica. ``EXPCLASS01`` detiene el componente y alerta al monitoreo;
  ``EXPCLASS02`` es de bajo impacto y admite reintento.

El framework no conoce los códigos de cada proceso (por ejemplo ``EX-S02``): cada proceso traduce
estas clases a su propio catálogo.
"""

from __future__ import annotations

EXPCLASS01 = "EXPCLASS01"
EXPCLASS02 = "EXPCLASS02"


class RpaError(Exception):
    """Base de todas las excepciones del framework."""

    code: str = "RPA_ERROR"

    def __init__(self, message: str, *, detail: str | None = None) -> None:
        super().__init__(message)
        self.message = message
        self.detail = detail

    def __str__(self) -> str:
        return f"{self.message} ({self.detail})" if self.detail else self.message


class BusinessRuleException(RpaError):
    """Error de negocio: el caso no puede completarse con los datos recibidos."""

    code = "NEGOCIO"


class SystemException(RpaError):
    """Error técnico. ``expclass`` y ``retryable`` indican cómo debe reaccionar el proceso."""

    code = "SISTEMA"
    expclass: str = EXPCLASS02
    retryable: bool = True


class ConfigurationError(SystemException):
    """Configuración ausente o inválida. Se corrige a mano; no se reintenta."""

    code = "CONFIGURACION"
    expclass = EXPCLASS01
    retryable = False


class EnvironmentNotReadyError(SystemException):
    """El entorno del robot no está listo: navegador, dependencias, permisos o carpetas."""

    code = "ENTORNO"
    expclass = EXPCLASS01
    retryable = False


class CredentialNotFoundError(SystemException):
    """La credencial no existe en el Administrador de credenciales de la cuenta del robot."""

    code = "CREDENCIAL_NO_ENCONTRADA"
    expclass = EXPCLASS01
    retryable = False


class ApplicationUnavailableError(SystemException):
    """La aplicación no respondió o respondió con error. Se puede reintentar más tarde."""

    code = "APLICACION_NO_DISPONIBLE"
    expclass = EXPCLASS02
    retryable = True


class UnexpectedScreenError(SystemException):
    """La aplicación mostró una pantalla que el robot no reconoce (posible cambio de interfaz)."""

    code = "PANTALLA_INESPERADA"
    expclass = EXPCLASS02
    retryable = True


class CredentialsRejectedError(SystemException):
    """La aplicación rechazó la credencial: clave inválida, caducada o cuenta bloqueada."""

    code = "CREDENCIALES_RECHAZADAS"
    expclass = EXPCLASS01
    retryable = False

    def __init__(self, message: str, *, outcome: str, detail: str | None = None) -> None:
        super().__init__(message, detail=detail)
        self.outcome = outcome


class LoginBlockedError(SystemException):
    """El ingreso está bloqueado para proteger la cuenta; hay que actualizar la clave o rearmar."""

    code = "INGRESO_BLOQUEADO"
    expclass = EXPCLASS01
    retryable = False
