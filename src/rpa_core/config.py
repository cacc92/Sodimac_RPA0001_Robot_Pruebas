"""Los modelos de configuración del proceso, validados con pydantic.

Desde el agente 3.0.0 (ADR 0005 del Control Room) el robot no lee archivos de configuración: sus variables y sus
credenciales viven en el Control Room (``rpa_core.settings``) y lo necesario para hablar con él llega del agente de
escritorio al partir (``rpa_core.bootstrap``). Aquí queda la base de los modelos con que cada proceso valida lo que
recibe: ``extra='forbid'`` hace que una clave mal escrita sea un error al partir, no un valor ignorado.
"""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict


class StrictModel(BaseModel):
    """Base de toda configuración: inmutable y sin claves desconocidas."""

    model_config = ConfigDict(extra="forbid", frozen=True)
