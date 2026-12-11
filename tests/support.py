"""Datos compartidos por las pruebas."""

from pathlib import Path
from typing import Any

FIXTURES = Path(__file__).parent / "fixtures"
TEST_TARGET = "PRUEBA/SPF"
TEST_USER = "robot.prueba"
TEST_PASSWORD = "Cl4ve-Prueba!"

PAYLOAD: dict[str, Any] = {
    "fila": 2, "accion": "CREAR", "tipo": "Aún + Bajo", "familia": "0313|Baños/Cocinas", "campana": "AUN MAS BAJO",
    "origen": "TIENDA", "tipo_descuento": "No prorratear", "acumulabilidad": "Mejor Descuento", "medio_pago": "TMP",
    "cobertura": "NAC", "fecha_desde": "2026-11-10", "fecha_hasta": "2026-12-07", "objetivo": 64990,
    "nombre_promocion": "AB|LAVAPLATO |1970607",
    "descripcion_promocion": "AB|LAVAPLATO BE FDV NE PIO SQU 1C|53990|TMP|NAC|1970607|64990||",
    "skus": ["1970607"], "advertencias": [],
}
"""Datos de un ítem CREAR tal como los deja el loader en la cola."""
