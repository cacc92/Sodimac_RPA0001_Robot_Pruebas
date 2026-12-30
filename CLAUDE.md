# RPA0001 · Robot de pruebas — instrucciones para Claude Code

Robot en Python 3.12 que carga una cola ficticia y completa sus ítems simulando el trabajo, para probar el Control
Room (`../Sodimac_ControlRoom_RPA`) y su agente de escritorio (`../Sodimac_ControlRoom_Agente`). Ver README.md.

## Reglas

- Responder en español, claro y breve. El equipo viene de Blue Prism: cola, ítem, Tag y excepción son términos
  conocidos.
- **Nunca conectar este robot a un sistema real.** Su gracia es que se puede ejecutar sin riesgo: los datos son
  inventados (productos, cantidades, precios, un teléfono ficticio por ítem y, en la tarea `personales`, también
  nombre, RUT y correo) y nunca son datos de personas: un dato personal nuevo debe verse ficticio a la primera.
- **No escribir en el repo de RPA00166** (`../Sodimac_RPA00166_Carga_Promociones_Pangui`) sin un pedido explícito.
  Leerlo sí. `src/rpa_core` es una copia de su framework: si cambia algo genérico aquí, avísele al usuario que
  quizá convenga llevarlo allá, y anote en el README las diferencias con el original.
- **Conectar un robot no cambia cómo trabaja, solo dónde se guardan las cosas** (regla del usuario, 29-12-2026).
  `rpa_core/central` la cuida: lo que el robot ya hizo se avisa sin esperar ni cortarse
  (`ControlRoomQueue.without_waiting`). Un cambio aquí llega a los robots que lo copian: revíselo con esa regla.
- La cola vive en el Control Room (agente 2.0.0): la cambian el robot, por la API de la cola central
  (`rpa_core/central`), y los comandos del Control Room que aplica el agente (`rpa_core/agent/commands.py`: candado,
  claves fijas por comando y la historia con el usuario). En la máquina solo queda el buzón de envíos.
- Tokens y claves: nunca en archivos del repo, en logs ni en el chat. Desde el agente 3.0.0 (Control Room 0.16.0, su
  ADR 0005) el robot no lee nada de su máquina: sus variables y credenciales viven en el Control Room (regla del
  usuario, 22-12-2026, que no puede violarse) y lo necesario para hablar con él llega del agente de escritorio en la
  línea de arranque (`rpa_core/bootstrap.py`). `tests/unit/test_architecture.py` prohíbe leer el entorno, `.toml`,
  `.env` o el Administrador de credenciales.
- Dependencias con versión exacta, publicadas hace al menos 14 días (hoy, las mismas de RPA00166).
- Git: usar las skills `git-commit` y `git-workflow-and-versioning` de `.claude/skills/`. Commits convencionales en
  español, separados por tema, solo con la autoría del usuario: sin `Co-Authored-By` ni menciones a Claude o IA.
  Commit al cerrar una tarea que el usuario encargó; push solo cuando lo pida.
- **Cada cambio se documenta** (regla del usuario, 17-12-2026): el README y este archivo en el mismo trabajo. Si cambia
  el agente (`rpa_core/agent`: lo que manda o lo que hace), sube `AGENT_VERSION` (corrección → x.y.Z, función nueva →
  x.Y.0), agrega su entrada al principio de «Agente de los robots» en `docs/versiones.md` del repo del Control Room (se
  ve en su «Documentación» › «Versiones») y lleve el cambio a los robots que copian `rpa_core`.
- Trabajos grandes o reglas nuevas: mostrar primero qué se va a construir y esperar la aprobación.

## Mapa

- `src/rpa_core/`: framework copiado de RPA00166 (cola SQLite, registro de ejecuciones y pausa en `runs.py`,
  agente del Control Room en `agent/`, candado, la línea de arranque en `bootstrap.py`, la declaración de su
  configuración en `settings.py` y logs). `central/` es la cola en el Control Room: `ControlRoomQueue` (las mismas
  funciones de `WorkQueue`, más `take_next`; `without_waiting`, que avisa sin esperar; y `only_if`, cuyos cambios valen
  solo si el ítem sigue como se dijo), el buzón `Outbox` (lo entrega otro hilo, que cede el turno a quien espera una
  respuesta), `CentralRuns`, `ControlRoomLogHandler` (también la consola de cada ejecución, logger `consola`) y
  `Adoption` (el paso de la cola, que hace el agente; mientras espera, nadie toca la base) y `queue_left_here` (después
  del paso, una base que no es la que pasó: la usó una versión anterior y lo que hizo se haría otra vez; el agente lo
  avisa con `stranded` y cada robot lo pregunta antes de registrar una ejecución y no trabaja). No conoce al proceso:
  `tests/unit/test_architecture.py` lo revisa.
- `src/rpa0001/`: el proceso.
  - `settings.py`: la conexión de la línea de arranque, sus variables (`DECLARATION`: la simulación, con los valores
    del código, y la credencial opcional ficticia `SISTEMA_FICTICIO`) y las carpetas de trabajo, las de la carpeta
    donde lo inicia el agente de escritorio.
  - `loader.py`: la solicitud ficticia (`QUEUE_NAME`, productos inventados y el teléfono ficticio de `personal`) y
    la de la tarea `personales` (teléfono, nombre, RUT y correo ficticios, y `resultado_previsto` en el `payload`).
  - `worker.py`: el trabajo con fallas simuladas (EX-N01, EX-S01, EX-S02), reintentos hasta `max_intentos` (después,
    No Completado con EX-S01), revisión manual, pausa y ejecuciones cortadas; un ítem con `resultado_previsto`
    termina como dice, sin fallas simuladas.
  - `control_room.py`: lo que informa al Control Room (con sus tareas `cargar`, `trabajar` y `personales`, sus
    intentos) y sus comandos (`change_status`, «Cambiar estado», es del Control Room: lo aplica el agente con las
    reglas generales de `rpa_core/agent/status_change.py` y este robot solo pone sus Tags; y los de antes:
    reintentar, cerrar ítem o solicitud).
  - `cli.py`: `cargar`, `cola`, `procesar`, `ejecutar` y `agente`; todos necesitan la línea de arranque.

## Contratos con otros repos

- Control Room: el contrato del agente (`docs/contrato-agente.md` del repo del Control Room), que implementa
  `rpa_core/agent`. El Control Room no tiene nada escrito de este robot: sus textos (pasos, qué confirmar antes
  de reintentar EX-S01 o EX-S02, qué pasa al cerrar, qué datos de una solicitud mostrar) van en
  `control_room.TEXTS` y los detalles de cada ejecución en `summary.details` (contrato, «Textos del robot»). Un dato
  personal solo viaja en `personal` del ítem, y el agente aplica sus plazos en la cola (contrato, «Datos personales»).
- Agente de escritorio: el comando `python -m rpa0001 agente` (y `ejecutar`), la línea de arranque por la entrada
  estándar (dirección y token del Control Room, `ca_bundle`, origen, tareas y credenciales), `logs/agente.jsonl` y los
  mensajes que lee su `classify_exit`. El agente de escritorio lo reconoce como 3.0.0 por
  `src/rpa_core/bootstrap.py`. Mientras el robot manda una copia (un Control Room anterior), también
  `runtime/rpa0001.db` y `runtime/control.db`.

## Comandos

```powershell
.venv\Scripts\python -m pytest
.venv\Scripts\python -m ruff check src tests
```

El robot se ejecuta desde el Control Room («Ejecutar ahora»), con su agente de escritorio: a mano, desde una consola, no
parte. Las fallas y demoras que simula se cambian en sus «Variables» (`PORCENTAJE_…`, `SEGUNDOS_…`).

En macOS: `.venv/bin/python` y el candado de instancia única no funciona (usa `msvcrt`).
