# RPA0001 · Robot de pruebas

Robot para probar el Control Room y su agente de escritorio sin arriesgar un robot de producción. Carga una
cola ficticia (productos, cantidades y precios inventados) y completa sus ítems simulando el trabajo. **No toca
ningún sistema real**: se puede ejecutar en cualquier máquina y a cualquier hora.

Tiene lo mismo que un robot real hecho sobre el framework de RPA00166: cola con solicitudes, ítems y bitácora;
registro de ejecuciones con su avance; pausa desde el Control Room; «Cambiar estado» de uno o varios ítems (y los
comandos de antes, reintentar y cerrar), y fallas simuladas para ver cómo se muestran las excepciones, los reintentos
y la revisión manual.

## Requisitos

- Windows 10 u 11 (también corre en macOS para desarrollo, sin el candado de instancia única).
- Python 3.12.

## Instalación

```powershell
py -3.12 -m venv .venv
.venv\Scripts\python -m pip install -e .[dev]
```

## Uso

```powershell
.venv\Scripts\python -m rpa0001 cargar --items 20          # una solicitud con 20 ítems ficticios
.venv\Scripts\python -m rpa0001 ejecutar                   # carga una solicitud nueva y trabaja los Pendiente
.venv\Scripts\python -m rpa0001 procesar                   # solo trabaja los Pendiente
.venv\Scripts\python -m rpa0001 cola                       # últimas solicitudes
.venv\Scripts\python -m rpa0001 cola --solicitud R-20261211-0001
```

`ejecutar` y `procesar` aceptan:

| Opción | Qué hace |
|---|---|
| `--negocio 10` | 10 % de los ítems con dato inválido (EX-N01) |
| `--sistema 20` | 20 % de los intentos con falla técnica (EX-S01) |
| `--revision 5` | 5 % de los ítems en revisión manual (EX-S02) |
| `--rapido` | sin la demora de 1 a 3 segundos por ítem |
| `--limite 5` | termina después de 5 ítems |
| `--origen control_room:ana` | quién la lanzó, para el Control Room (por defecto `RPA_ORIGEN` o `manual`) |
| `--items 8`, `--sin-cargar` | solo `ejecutar`: tamaño de la solicitud que carga, o no cargar ninguna |

Los valores por omisión están en `config\dev.toml`, sección `[simulacion]`.

El robot declara tres tareas en el Control Room:

| Tarea | Qué hace |
|---|---|
| `cargar` | Carga una solicitud ficticia |
| `trabajar` | Trabaja los ítems Pendiente de toda la cola, con las fallas simuladas |
| `personales` | Carga una solicitud con datos personales ficticios (ver «Datos personales») y la trabaja: las filas impares terminan Completado y las pares No Completado (EX-N01) |

«Ejecutar ahora» y cada programación del calendario marcan al menos una, y `ejecutar` las recibe en la variable
`RPA_TAREAS` (por ejemplo, `RPA_TAREAS=cargar` o `RPA_TAREAS=personales`): mandan sobre `--sin-cargar` y sobre
`[simulacion]`, y el detalle de la ejecución dice cuáles corrió. `personales` sola trabaja solo su solicitud; con
`trabajar`, toda la cola. Las dos cargas son de `--items` ítems (por omisión, `items_por_carga`: 10, así que
`personales` deja 5 y 5). Una tarea que no existe termina con error, sin trabajar. Sin `RPA_TAREAS` hace lo de siempre.

## Fallas simuladas

| Código | Qué pasa | Cómo se resuelve |
|---|---|---|
| EX-N01 | Dato inválido: el ítem queda No Completado | No se reintenta (como un error de datos en RPA00166) |
| EX-S01 | Falla técnica en un intento: el ítem vuelve a Pendiente y se reintenta en la misma ejecución | Si falla `max_intentos` veces (3), queda No Completado con EX-S01; se pasa a Pendiente con «Cambiar estado» |
| EX-S02 | Revisión manual: el robot no puede decidir solo | «Cambiar estado» desde el Control Room |
| EX-M01 | Cerrado desde el Control Room | — |

Un ítem en revisión manual queda Pendiente, pero el robot no lo vuelve a tomar hasta que alguien le cambie el estado
desde el Control Room. «Cambiar estado» es del Control Room y lo aplica el agente con sus reglas generales: a
Pendiente (desde No Completado, Completado con observaciones o revisión manual, con los intentos en cero), a Completado
con observaciones (OB-M01, con el motivo) o a No Completado (EX-M01). Es un robot de pruebas: no agrega reglas propias,
solo pone el Tag de cada estado. Declara sus intentos (`max_intentos`) en el latido. Una excepción es solo un error del proceso
(EX-S01 con los intentos agotados) o una de negocio (EX-N01). Si una ejecución se corta (Ctrl+C, corte de luz), el ítem en curso vuelve a Pendiente y la
próxima ejecución lo retoma.

Los ítems de la tarea `personales` no tienen fallas simuladas: traen en el `payload` cómo deben terminar
(`resultado_previsto`: Completado o No Completado), los trabaje la ejecución que los trabaje. Los de las filas pares
quedan No Completado con EX-N01 y el motivo «Excepción prevista por la prueba».

## En el Control Room

1. **Registrar el robot**, en el servidor del Control Room (o en Administración → Registro de robots):

   ```powershell
   .venv\Scripts\python -m controlroom robots crear rpa0001 --nombre "Robot de pruebas"
   ```

2. **Guardar el token** en esta máquina, con la cuenta de Windows que corre el robot:

   ```powershell
   .venv\Scripts\python -m rpa0001 secrets set CONTROL_ROOM --usuario rpa0001
   ```

   Queda en el Administrador de credenciales como `RPA0001/ControlRoom`. En desarrollo, la variable
   `RPA0001_CONTROL_ROOM_TOKEN` lo reemplaza.

3. **La dirección del Control Room** va en `config\dev.local.toml` (ver `config\dev.local.toml.ejemplo`). El agente
   de escritorio la escribe solo al guardar la conexión.

4. **En el agente de escritorio**: «Agregar robot» con identificador `rpa0001`, el nombre y la carpeta de este
   repositorio. Lo demás viene por omisión: el comando `python -m rpa0001 agente`, la cola `runtime\rpa0001.db`,
   el registro `runtime\control.db` y el log `logs\agente.jsonl`.

Para probar la conexión sin el agente de escritorio: `.venv\Scripts\python -m rpa0001 agente --una-vez`.

## Datos personales

Cada ítem lleva en `personal` un teléfono **ficticio** que sale de su fila (`+56 9 0000 0001`, `+56 9 0000 0002`…),
para probar cómo el Control Room muestra, busca y anonimiza los datos personales. Los de la tarea `personales` llevan
los mismos cuatro datos que RPA0002, todos a todas luces ficticios:

| Dato | Ejemplo | De dónde sale |
|---|---|---|
| Teléfono | `+56 9 0000 0001` | La fila |
| Nombre | `Ana Modelo Borrador` | Un nombre al azar con dos apellidos que no son de nadie (Prueba, Ejemplo, Muestra…) |
| RUT | `00.000.001-9` | La fila, con ceros adelante y su dígito verificador |
| Correo | `ana.modelo.0001@ejemplo.invalid` | El nombre y la fila; `.invalid` no existe (RFC 2606) |

`personal` es lo único que viaja como dato personal (contrato del agente, «Datos personales»): `payload`, `progress`,
`meta`, los detalles y la bitácora nunca los llevan.

El agente aplica los plazos que el Control Room entrega en cada latido (por omisión, 90 y 365 días), como máximo una
vez por hora: a los X días de terminado un ítem borra su `personal` y a los Y días borra cada solicitud cuyos ítems
terminaron todos, con sus ítems y su bitácora. Los ítems Pendiente y Procesando no se tocan. Los respaldos de los
comandos del Control Room (`runtime\respaldos\`) también los tienen: los de más de 30 días se borran al aplicar el
próximo comando.

## Códigos de salida

| Código | Significado |
|---|---|
| 0 | Terminó bien (o estaba en pausa) |
| 3 | Quedaron ítems en revisión manual o con los intentos agotados (EX-S01) |
| 5 | Quedaron ítems No Completado (EX-N01): datos inválidos simulados o las excepciones previstas de `personales` |
| 2 | Configuración inválida |
| 1 | Error |
| 70 | Error no controlado |
| 130 | Cancelado con Ctrl+C |

## Dónde quedan las cosas

- `runtime\rpa0001.db`: la cola. `runtime\control.db`: las ejecuciones, la pausa, el diario de comandos y los plazos
  de los datos personales (los últimos que entregó el Control Room y cuándo se aplicaron).
  `runtime\respaldos\`: la copia de la cola antes de cada comando del Control Room que la cambia.
- `logs\`: un archivo JSONL por comando (`agente.jsonl`, `ejecutar.jsonl`, `procesar.jsonl`).
- `runtime\`, `logs\` y `config\*.local.toml` no van a git.

## Desarrollo

```powershell
.venv\Scripts\python -m pytest
.venv\Scripts\python -m ruff check src tests
```

`src\rpa_core` es una copia del framework de RPA00166 (repo `Sodimac_RPA00166_Carga_Promociones_Pangui`) con
solo lo que usa un robot sin navegador. Las diferencias con el original: sin los comandos `login-gate`, el paso de
ejecución `trabajo` y el texto del candado de los comandos («el trabajo del robot»), y con los plazos de los datos
personales que aplica el agente (la versión 3 de `control.db`), que todavía no están en RPA00166. La cola (versión
4: datos personales y la observación de un ítem Completado) y «Cambiar estado» (`agent/status_change.py`, que el
agente 1.1.0 registra solo para cualquier proceso con las reglas del Control Room; `max_attempts` en el latido)
son iguales en los dos. `src\rpa0001` es el proceso.
