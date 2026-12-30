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

Desde el agente 3.0.0 (Control Room 0.16.0) el robot se inicia desde el agente de escritorio, que le entrega por su
entrada estándar la dirección del Control Room, su token y, en una ejecución, quién la pidió, sus tareas y sus
credenciales (desde el agente 3.1.0, con la fecha en que se guardó cada clave: `Credential.changed_at`, que usa el
RPA00166 para volver a ingresar después de un rechazo). No lee archivos de configuración ni el entorno: iniciado a
mano desde una consola, termina con un mensaje que lo explica. Los comandos son:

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
| `--origen control_room:ana` | quién la lanzó, para el Control Room (por defecto, el que dice el agente de escritorio, o `manual`) |
| `--items 8`, `--sin-cargar` | solo `ejecutar`: tamaño de la solicitud que carga, o no cargar ninguna |

Sus variables viven en el Control Room, en la pestaña «Variables» del robot, con su valor del código si no se
cambian: `ITEMS_POR_CARGA` (10), `CARGAR_AL_EJECUTAR` (sí), `SEGUNDOS_MIN` y `SEGUNDOS_MAX` (1 y 3),
`MAX_INTENTOS` (3) y `PORCENTAJE_NEGOCIO`, `PORCENTAJE_SISTEMA` y `PORCENTAJE_REVISION` (0). También declara una
credencial opcional, `SISTEMA_FICTICIO`: si llega, la ejecución anota su usuario en el registro (nunca la clave), para
probar la entrega de punta a punta; nunca se conecta a nada.

El robot declara tres tareas en el Control Room:

| Tarea | Qué hace |
|---|---|
| `cargar` | Carga una solicitud ficticia |
| `trabajar` | Trabaja los ítems Pendiente de toda la cola, con las fallas simuladas |
| `personales` | Carga una solicitud con datos personales ficticios (ver «Datos personales») y la trabaja: las filas impares terminan Completado y las pares No Completado (EX-N01) |

«Ejecutar ahora» y cada programación del calendario marcan al menos una, y `ejecutar` las recibe en su línea de
arranque: mandan sobre `--sin-cargar` y sobre `CARGAR_AL_EJECUTAR`, y el detalle de la ejecución dice cuáles corrió. `personales` sola trabaja solo su solicitud; con
`trabajar`, toda la cola. Las dos cargas son de `--items` ítems (por omisión, `items_por_carga`: 10, así que
`personales` deja 5 y 5). Una tarea que no existe termina con error, sin trabajar. Sin tareas hace lo de siempre.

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

2. **En el agente de escritorio**: «Agregar robot» con identificador `rpa0001`, el nombre y la carpeta de este
   repositorio. Lo demás viene por omisión: el comando `python -m rpa0001 agente` y el log `logs\agente.jsonl`. El
   agente de escritorio guarda el token del robot y se lo entrega al iniciarlo.

3. **Si la máquina tenía una configuración de antes** (`config\dev.local.toml`), «Pasar la configuración al Control
   Room…» en el menú del robot la copia y la borra.

## La cola vive en el Control Room

Desde el agente de los robots 2.0.0, la cola, las ejecuciones, la pausa y el registro técnico viven en el Control Room
(su ADR 0003): `cargar`, `cola`, `ejecutar` y `procesar` hablan con él (`rpa_core.central`), y sin él no se trabaja. Al
partir piden ahí sus variables; si no responde, insisten dos veces en 4 segundos (agente 3.1.0).

- **El paso es automático.** Al partir, el agente pregunta si la cola ya vive en el Control Room. Si no, con el
  candado del trabajo tomado manda lo último de su copia y pide que la adopte; después renombra `runtime\rpa0001.db` y
  `runtime\control.db` a `<nombre>.migrada-AAAAMMDD` y las borra a los 30 días. Con un Control Room anterior (no
  conoce la cola central), sigue mandando la copia como antes. Mientras espera pasar no toca la base.
- **Con otra cola en la máquina no se trabaja** (agente 3.1.0). Si la cola ya vive en el Control Room y en `runtime\`
  hay una base que no es la que pasó, la usó una versión anterior después del paso: lo que hizo con ella no está allá,
  donde esos ítems siguen Pendiente, y el robot los haría de nuevo. El agente la deja donde está y lo dice en la página
  del robot, y `ejecutar` y `procesar` terminan con código 1 sin registrar la ejecución (`queue_left_here`). Una persona
  decide cuál vale: la de la máquina, eliminando el robot en el Control Room con su cola, quitándolo de la máquina en el
  agente de escritorio y conectándolo de nuevo; o la del Control Room, sacando la base de la carpeta después de poner al
  día lo que esa versión hizo. El aviso se va solo.
- **Cada ítem se toma con préstamo** (`take_next`): dos ejecuciones nunca reciben el mismo, y si la ejecución muere, el
  Control Room lo devuelve a Pendiente solo. Una ejecución a la vez, en cualquier máquina. Si el Control Room no responde
  al tomar el siguiente, lo espera unos 2 minutos antes de detenerse (agente 3.0.1): un reinicio no corta la ejecución.
- **La pausa es del Control Room**: `ejecutar` no empieza y deja de tomar ítems apenas la ponen.
- **El buzón** (`runtime\buzon.db`, y `runtime\buzon-agente.db` del agente) guarda lo que el Control Room no recibió
  (por ejemplo, el resultado de un ítem durante un corte de red) y lo entrega apenas responde, en orden y una sola
  vez. En operación normal está vacío. Desde el agente 3.0.1 lo entrega otro hilo: con el Control Room colgado, el
  trabajo lo espera a lo más una vez (unos 20 segundos) y sigue. Si contesta, pero muy lento, un cambio del que
  necesita la respuesta espera a que salgan los anteriores, hasta un minuto. El avance de la ejecución no se espera
  nunca. Al terminar, ya sin trabajo que demorar, el cierre de la ejecución insiste una vez más con todo lo que quede.
- **El registro técnico** también llega al Control Room, en lotes de pocos segundos; `logs\` sigue igual. Desde el agente
  2.1.0, lo que la ejecución muestra en la consola (cada solicitud cargada, el resultado de cada ítem, el resumen
  final) también va a su registro, línea por línea y sin secretos, con el logger `consola`: en la pestaña «Registro» de
  la ejecución se ve qué hizo en cada paso.
- «Cambiar estado» lo aplica el agente contra la cola del Control Room, sin respaldo local: el Control Room es la única
  copia y un comando repetido no se aplica dos veces.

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

Con la cola en el Control Room, los plazos (por omisión, 90 y 365 días) los aplica el Control Room: a los X días de
terminado un ítem borra su `personal` y a los Y días borra cada solicitud cuyos ítems terminaron todos. Mientras el
robot manda una copia (un Control Room anterior), los aplica el agente en su base, como antes.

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

- En el Control Room: la cola, las ejecuciones, la pausa y el registro técnico.
- `runtime\buzon.db` y `runtime\buzon-agente.db`: lo que el Control Room todavía no recibió (vacíos en operación
  normal). `runtime\*.migrada-AAAAMMDD`: las bases de antes del paso, por 30 días.
- `logs\`: un archivo JSONL por comando (`agente.jsonl`, `ejecutar.jsonl`, `procesar.jsonl`).
- `runtime\` y `logs\` no van a git. Desde la 3.0.0 no hay archivos de configuración: la configuración vive en el
  Control Room.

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
agente registra solo para cualquier proceso con las reglas del Control Room; `max_attempts` en el latido) son iguales
en los dos. `rpa_core/central` (la cola en el Control Room, el buzón, las ejecuciones, el registro técnico y el paso
de la cola; agente 2.0.0) se escribió aquí y se copia igual a los demás robots. Lo que agregaron los otros robots
también está aquí: el proceso puede fijar el `request_id` de una carga (RPA0002 sigue anotando sus avisos aunque el
Control Room no responda), una carga o un cambio de muchos ítems queda entero en el buzón, `update_items` acepta lo
propio de cada ítem (detalle, avance, datos personales y completos) y parte por tamaño, y `take_next` toma solo entre
los ítems que elige el proceso (`item_uids`, también en revisión manual si se pide esa fila: RPA00166). Con
`ControlRoomQueue.without_waiting()` (agente 3.0.1) un robot avisa lo que ya hizo sin esperar la respuesta y sin
cortarse si el Control Room la rechaza: así conectarlo no cambia cómo trabaja (RPA0002 y RPA00166). Con
`ControlRoomQueue.only_if(...)` sus avisos valen solo mientras el ítem siga como se dijo: uno que sale tarde del buzón
no cambia un ítem que ya tomó otra máquina, y con `only_statuses` una marca antes de un clic irreversible vale solo si
nadie cerró el ítem (RPA00166). `src\rpa0001` es el proceso. Las pruebas usan un Control Room falso con la cola
central (`tests/fake_central.py`).
