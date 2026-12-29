# API multiagente y monitoreo — pre-entrega 7

API para solicitar análisis técnico sobre datos ficticios, seguir su ejecución y aprobar operaciones críticas.

**Estado:** las cinco solicitudes concurrentes se completaron con el modelo simulado. La validación con un modelo real está en proceso.<br>
**Tipo:** API con worker independiente  
**Stack:** Python 3.14, FastAPI, LangGraph, Redis y Phoenix

## Overview

Reutiliza una copia independiente del orquestador de la entrega 6. Un supervisor coordina investigación, cálculos, validación y síntesis. Esta entrega agrega una API que encola la solicitud y devuelve un job_id mientras el trabajo continúa fuera de la petición HTTP.

Redis conserva la cola, los estados y los checkpoints. Phoenix recibe las trazas. El modo mock permite probar el flujo sin credenciales de OpenAI ni consumo de saldo. Los precios y referencias son ficticios: el sistema es un ejercicio de ingeniería y no ofrece cotizaciones actuales.

La guía del curso desarrolla observabilidad en páginas 71–74 y arquitectura asíncrona y Redis en 75–77. Se consultaron las APIs instaladas cuando difieren de los ejemplos de clase.

## Pasos de Soporte

Completar Pasos de Soporte.

## Arquitectura

1. FastAPI valida, autentica y guarda PENDING junto con el mensaje en Redis Streams
2. Un worker reserva la tarea y renueva su lease mientras ejecuta el grafo
3. Una operación crítica pausa el grafo mediante interrupt; la decisión externa encola la continuación
4. El equipo investiga, calcula y valida antes de sintetizar la respuesta
5. El worker guarda DONE, REJECTED o FAILED y reconoce el mensaje
6. La instrumentación exporta trazas a Phoenix y el mantenimiento limpia checkpoints terminales vencidos

| Componente | Responsabilidad |
| --- | --- |
| `app/main.py` | Endpoints y autenticación |
| `app/jobs.py` | Transacciones, idempotencia, reservas y cola |
| `app/worker.py` | Ejecución, heartbeat y recuperación |
| `app/graph.py` y `app/hitl.py` | Checkpoints, pausa y continuación |
| `app/maintenance.py` | Retención de checkpoints terminales |
| `app/observability.py` | Instrumentación y exportación filtrada |
| `orchestrator/` | Equipo y herramientas de la entrega anterior |

## Diagrama de Flujo

```mermaid
flowchart TD
    Cliente --> API[POST tasks]
    API --> Redis[Persistir y encolar]
    Redis --> Worker
    Worker --> Critica{¿Requiere aprobación?}
    Critica -->|Sí| Pausa[interrupt y WAITING_APPROVAL]
    Pausa --> Decision[POST approve]
    Decision --> Redis
    Critica -->|No o aprobada| Equipo[Supervisor y especialistas]
    Critica -->|Rechazada| Rechazo[REJECTED]
    Equipo --> Resultado[DONE o FAILED]
    Worker -. Trazas .-> Phoenix
```

## Requisitos

Python 3.14 y pip para ejecutar localmente. Docker con Compose para levantar los servicios. El servidor Redis necesita JSON y Search; un Redis antiguo sin esos módulos no alcanza para el saver.

El Compose publica sus servicios solo en la interfaz local y deja Phoenix sin autenticación para la práctica. No debe exponerse directamente a Internet. El código usa autenticación compartida por API key; no implementa usuarios individuales, TLS ni un gateway de producción.

El build y el arranque de los cuatro servicios se verificaron con Docker real. También se comprobaron JSON y Search, la conexión de la API, la recepción de trazas en Phoenix y la persistencia de una pausa HITL después de reiniciar API, worker y Redis. Estas pruebas usaron modelos simulados y no consumieron saldo de OpenAI.

## Instalación

Desde un directorio distinto, para reproducir el clon:

```powershell
git clone https://github.com/FedeGonzalo16/-API-de-producci-n-y-monitoreo-activo.git
Set-Location -LiteralPath './-API-de-producci-n-y-monitoreo-activo'
```

Desde la raíz del proyecto, en PowerShell:

```powershell
py -3.14 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
New-Item -ItemType Directory -Force config | Out-Null
Copy-Item .env.example config/.env
```

Copiá la plantilla solo si todavía no tenés configuración local. Editá `config/.env` y completá tu clave de acceso a la API. Conservá `MOCK_MODE=true` para trabajar sin saldo.

Para levantar todo en contenedores:

```powershell
docker compose up -d --build
docker compose ps
docker compose logs --tail 100 api worker
```

La imagen de la aplicación usa un usuario sin privilegios. Las imágenes base de Python, Redis y Phoenix están fijadas por digest consultado en el registro oficial. `app_data` conserva conocimiento local e informes; los otros volúmenes conservan Redis y Phoenix. `docker compose down` detiene los servicios conservando esos volúmenes.

Si preferís ejecutar Python fuera de Docker, levantá únicamente la infraestructura:

```powershell
docker compose up -d redis phoenix
```

## Configuración

| Variable | Uso | Obligatoria |
| --- | --- | --- |
| `API_ACCESS_KEY` | Clave propia de al menos 16 caracteres para autenticar los endpoints | Sí |
| `REDIS_URL` | Conexión de cola, estado y checkpoints | Sí; valor local por defecto |
| `MOCK_MODE` | Usa respuestas simuladas cuando está habilitado | No; habilitado por defecto |
| `OPENAI_API_KEY` | Credencial del proveedor | Solo en modo real |
| `OPENAI_MODEL` | Modelo usado por el backend real | No |
| `PHOENIX_COLLECTOR_ENDPOINT` | Destino OTLP HTTP | No |
| `PHOENIX_PROJECT_NAME` | Proyecto de las trazas | No |
| `OBSERVABILITY_ENABLED` | Activa instrumentación y exportación | No |
| `WORKER_CONCURRENCY` | Máximo de consumidores simultáneos por proceso | No |
| `MAX_ACTIVE_JOBS` | Límite de tareas pendientes, en curso o pausadas | No |
| `MAX_JOB_ATTEMPTS` | Máximo de recuperaciones de una tarea abandonada | No |
| `JOB_RETENTION_SECONDS` | Retención del estado terminal y plazo para limpiar checkpoints | No |
| `LEASE_SECONDS` | Duración de la reserva renovable del worker | No |
| `REDIS_NAMESPACE` | Separa datos e índices de esta aplicación | No |
| `REPORTS_DIR` | Directorio de informes elegido por el servidor | No |

API y worker deben compartir configuración. Compose reemplaza únicamente las direcciones de Redis y Phoenix por los nombres de sus servicios. No incluyas secretos en el repositorio.

## Testing

```powershell
python -m unittest discover -s tests -v
python -m pip check
```

La suite contiene 58 pruebas: 56 se ejecutan sin servicios externos en Windows, una comprueba SIGTERM real en Linux y otra requiere Redis real de forma optativa. Comprueba contratos, autenticación, cinco POST concurrentes, idempotencia, límites de cola, leases, recuperación, errores controlados, aprobación y rechazo, exportación idempotente, instrumentación, retención y cierre del worker. Usa fakeredis y un InMemorySaver con el serializador Redis real. No se ha medido porcentaje de cobertura.

La prueba optativa abre un saver Redis, pausa una tarea, cierra la conexión y la reabre para aprobar y terminar el grafo. Verifica además que los decimales mantengan su valor. Usa modelos simulados y un namespace propio; no vacía la base compartida.

Con Redis real disponible:

```powershell
$env:RUN_REDIS_INTEGRATION = "1"
python -m unittest tests.test_redis_integration -v
Remove-Item Env:RUN_REDIS_INTEGRATION
```

`TEST_REDIS_URL` permite elegir otra conexión de pruebas. La integración con Redis real pasó. La suite también se ejecutó dentro de Linux/Docker: 57 pruebas aprobadas y una integración optativa omitida, que se ejecutó por separado. Además se verificó una pausa HITL a través de reinicios reales de API, worker y servidor Redis.

### Pruebas automáticas en GitHub

`.github/workflows/tests.yml` prepara las pruebas para cada push, pull request o ejecución manual. Ejecuta Python 3.14 en Linux y Windows, comprueba dependencias y agrega un job Linux con Redis real y modelos simulados. No necesita secretos de OpenAI. Las acciones están fijadas por SHA y el token tiene permisos de lectura del repositorio.

El test de SIGTERM real corre en Linux; en Windows se prueban la adaptación del manejador y el cierre mediante el evento de parada. La integración Redis usa un namespace temporal y no hace FLUSHDB. Los jobs no levantan Phoenix ni generan evidencia de costos. El workflow ya se ejecutó en GitHub: los jobs de Linux y Redis real pasaron en la primera corrida. El estado de Windows y de las ejecuciones posteriores se consulta en [Actions](https://github.com/FedeGonzalo16/-API-de-producci-n-y-monitoreo-activo/actions).

### Resultados comprobados con infraestructura real

La publicación se verificó desde un clon limpio de GitHub: build correcto y 58 pruebas aprobadas en Linux/Docker, incluyendo Redis real y la señal SIGTERM, sin omisiones.

Se enviaron cinco solicitudes concurrentes a FastAPI. Las cinco terminaron en DONE. Redis, el worker y Phoenix eran servicios reales en Docker; el backend del modelo era mock y los contenedores de prueba recibieron la clave de OpenAI vacía.

| Medida | Resultado | Origen |
| --- | --- | --- |
| Solicitudes completadas | 5 de 5 | API y script de carga |
| p95 de aceptación HTTP | 58,948 ms | Cliente, rango más cercano |
| p95 de extremo a extremo | 572,874 ms | Cliente; incluye cola y polling |
| p95 de las trazas | Aproximadamente 0,28 s | Tooltip de Phoenix |
| Costo de llamadas al proveedor | Pendiente | No se hicieron llamadas a OpenAI |

La captura del p95 se tomó cuando el proyecto de Phoenix contenía solamente las cinco trazas de esa corrida. Después se ejecutaron pruebas HITL adicionales; una vista actual de todo el proyecto puede incluir esas trazas y mostrar otro percentil. No comparar directamente el p95 del cliente con el del worker: miden intervalos distintos y usan el cálculo de su respectiva herramienta.

También se verificó que una tarea crítica conserve WAITING_APPROVAL después de detener API y worker y reiniciar Redis. La aprobación duplicada devolvió 409; al iniciar el worker, el checkpoint continuó hasta DONE y generó el informe. Otra tarea rechazada terminó en REJECTED sin resultado.

Las [capturas y sus condiciones](screenshots/README.md) y el [registro de resultados](screenshots/resultados-mock.json) permiten revisar la corrida. La evidencia de costo por ejecución con un proveedor real sigue pendiente.

### Correspondencia con la consigna

| Requisito | Implementación y verificación | Estado |
| --- | --- | --- |
| Endpoint asíncrono que devuelve job_id | app/main.py y tests/test_api.py | Verificado contra la API real con modelo mock |
| Cola y estado persistidos en Redis | app/jobs.py y tests/test_jobs.py | Verificado con Redis real, incluido reinicio del servidor |
| Checkpoints Redis y recuperación | app/checkpoints.py, app/graph.py y tests/test_redis_integration.py | Integración real aprobada y continuación tras reinicios |
| FAILED ante errores | app/worker.py y tests/test_worker.py | Verificado con mocks |
| Aprobación humana y continuación | app/hitl.py, app/graph.py y endpoint approve | Pausa, aprobación, continuación y rechazo comprobados con servicios reales |
| Trazas por nodo | app/observability.py y tests/test_observability.py | Recibidas en Phoenix; capturas de la corrida mock incluidas |
| Cinco solicitudes concurrentes | scripts/load_test.py y tests/test_load.py | Cinco DONE con API, worker y Redis reales; modelo mock |
| Capturas de costo y p95 | screenshots/README.md | p95 mock capturado; costo y corrida con proveedor pendientes |
| README y dependencias | README.md y requirements.txt | Preparados |
| Repo público y clone limpio | Repositorio público, clon desde GitHub y build Docker | Verificado; 58 pruebas aprobadas desde el clon limpio |

## Uso

### API y worker locales

Con Redis disponible, configurá `API_ACCESS_KEY` en `config/.env` con una clave propia de al menos 16 caracteres. Es la credencial de acceso a esta API, distinta de la clave de OpenAI. No se necesita saldo de OpenAI para esta etapa.

```powershell
python -m uvicorn app.main:app --host 127.0.0.1 --port 8000
```

La documentación interactiva queda en http://127.0.0.1:8000/docs. Usá la cabecera `X-API-Key` en los endpoints de tareas.

| Endpoint | Comportamiento actual |
| --- | --- |
| `POST /tasks` | Guarda PENDING y encola en Redis Streams; devuelve 202 |
| `GET /tasks/{job_id}` | Devuelve estado, fechas, intentos, resultado y error |
| `POST /tasks/{job_id}/approve` | Registra una decisión de una pausa existente y encola su continuación |
| `GET /health` | Comprueba que el proceso responda |
| `GET /ready` | Comprueba la conexión con Redis |

La solicitud usa `query`, `export_report` opcional y `batch_id` opcional. `Idempotency-Key` permite reenviar una solicitud sin crear otro trabajo; reutilizar la clave con otro contenido devuelve 409. Las entradas inválidas devuelven 422, una credencial inválida 401, un trabajo inexistente 404 y un fallo de almacenamiento 503.

La transacción de creación guarda el estado inicial y el mensaje juntos. Los workers reservan trabajos con un lease, lo renuevan con heartbeat y recuperan mensajes no reconocidos. Un worker que perdió su reserva no puede sobrescribir el resultado. Los mensajes incluyen una generación para que un mensaje viejo no reejecute una tarea que ya está esperando una continuación.

La política del servidor exige aprobación para exportar informes y para usar el modelo real. El cliente no puede marcar una operación crítica como segura. Una aprobación o un rechazo encola `resume`; el worker reanuda el checkpoint con esa decisión y guarda DONE o REJECTED según corresponda. La pausa real usa interrupt() de LangGraph y no una espera activa dentro del endpoint.

Los estados terminales tienen retención configurable. Los trabajos activos no expiran mientras están en cola, ejecución o esperando aprobación. La clave de idempotencia se conserva durante ese mismo período y pasa a tener retención cuando termina el trabajo.

En otra terminal, con el mismo entorno y archivo de configuración que la API:

```powershell
python -m app.worker
```

El worker usa Redis real por defecto: no activa un servidor simulado automáticamente. Redis debe disponer de JSON y búsqueda para inicializar los índices de `AsyncRedisSaver`; la configuración Compose de desarrollo usa Redis 8. Los cuatro servicios se levantaron y verificaron en este equipo.

El worker crea hasta `WORKER_CONCURRENCY` consumidores. Cada trabajo obtiene su propio backend y un thread de LangGraph estable basado en su job_id. La cola y los registros de trabajos están separados de los prefijos de checkpoints. La construcción del equipo anterior admite ahora un checkpointer, y su subgrafo hereda el del flujo principal.

```mermaid
flowchart TD
    Cola[Mensaje de Redis] --> Reserva[Reservar trabajo y mantener heartbeat]
    Reserva --> Aprobacion{¿Requiere aprobación?}
    Aprobacion -->|Sí, sin decisión| Pausa[interrupt y WAITING_APPROVAL]
    Pausa --> API[POST approve: registrar decisión y encolar resume]
    API --> Reserva
    Aprobacion -->|Aprobado o no crítico| Equipo[Investigador, analista, validación y síntesis]
    Aprobacion -->|Rechazado| Rechazado[REJECTED]
    Equipo --> Exportar{¿Se pidió exportar?}
    Exportar -->|Sí y resultado completo| Archivo[Publicar informe idempotente]
    Archivo --> Listo[DONE]
    Exportar -->|No y resultado completo| Listo
    Equipo -->|Resultado incompleto o error| Fallo[FAILED]
```

Para probar una aprobación desde la documentación interactiva:

1. Creá una tarea con `export_report: true`
2. Consultá su estado hasta `WAITING_APPROVAL`; todavía no se llama al modelo ni se crea el informe
3. Copiá el `interrupt_id` devuelto en `approval_request`
4. Enviá ese identificador y `approved: true` a `/tasks/{job_id}/approve`
5. Consultá hasta `DONE`; el resultado indica el nombre de `report_file`

Con `approved: false`, el trabajo termina en `REJECTED` sin ejecutar el equipo ni generar un archivo. El actor registrado como `api-key` identifica la credencial compartida de esta práctica; no prueba la identidad individual de una persona.

Los informes se guardan en `REPORTS_DIR`, por defecto `artifacts/reports`, con un nombre generado desde el job_id. Se publica un archivo completo de forma exclusiva: una recuperación reutiliza el archivo si su contenido coincide, y no sobrescribe uno distinto. El cliente no elige una ruta arbitraria. El método de publicación requiere soporte de enlaces de archivos en el sistema de archivos del directorio; se probó en los directorios temporales locales de Windows.

Si una tarea se pausa, se guarda su estado, se libera el lease y se reconoce el mensaje. Si falla su ejecución, se guarda FAILED antes de reconocerlo. Si cae el proceso o se pierde la reserva, el mensaje queda pendiente y puede reclamarse después. No se promete ejecución exactamente una vez; la exportación se protege con idempotencia.

La recuperación consulta primero el checkpoint: si el grafo ya terminó, publica el resultado guardado sin volver a llamar al modelo. Si estaba dentro del equipo, continúa desde sus checkpoints internos. Si se aprobó una tarea pero desapareció su checkpoint, falla de forma controlada en vez de empezar de nuevo. API y worker deben compartir modo y política; cambiarlos durante un trabajo no está permitido.

### Detención y recuperación del worker

En el contenedor Linux, SIGTERM solicita el cierre del servicio. Se cancelan los consumidores y el mantenimiento, se espera el cierre de la ejecución y su backend, y luego se cierran Redis y la exportación de trazas. Ctrl+C conserva el cierre por cancelación de asyncio.

Una tarea interrumpida no se marca FAILED por el solo hecho de apagar el worker. Su mensaje queda sin ACK y su lease deja de renovarse. Otro worker puede recuperarla cuando venza el lease y el mensaje cumpla el tiempo mínimo de inactividad. Los trabajos que todavía estaban en cola no se toman durante el cierre.

Compose concede 30 segundos de gracia al worker. Si el proceso no termina dentro de ese plazo, Docker puede forzar la parada; por eso la recuperación depende de checkpoints y mensajes persistidos, no de prometer que toda tarea termine durante el apagado. Las pruebas verifican el cierre, el backend, la conservación del mensaje y la continuación desde el checkpoint del análisis. Se comprobó docker compose stop con servicios reales: el worker terminó con código 0 y la tarea pausada pudo continuar después de arrancarlo nuevamente.

### Serialización y retención

Se detectó en una prueba aislada que el serializador Redis instalado recuperaba un Decimal sin conservar su valor. `app/checkpoints.py` conserva explícitamente su representación decimal y autoriza solo los contratos propios necesarios para reconstruir el estado. Las pruebas comprueban el roundtrip de números, fechas y modelos completos, y ejecutan el grafo con ese serializador. La prueba de integración también comprobó ese valor con el saver y un servidor Redis real.

Los checkpoints activos se conservan sin TTL para no perder aprobaciones pendientes. Al terminar un trabajo se programa su limpieza en la misma transacción que guarda el estado terminal. Cada minuto el worker elimina checkpoints cuyo plazo JOB_RETENTION_SECONDS venció, incluso si el registro del job ya expiró. El mantenimiento verifica que el trabajo no siga activo ni pausado y conserva el marcador si el borrado falla. Los informes exportados se conservan por separado; no se borran automáticamente.

La instrumentación se verificó tanto en memoria como en Phoenix real. El script de carga completó cinco tareas contra la API y el worker en contenedores. Las capturas muestran latencia de infraestructura con modelos simulados; no representan latencia ni costo de un proveedor real.

### Observabilidad con Phoenix

`app/observability.py` configura OpenTelemetry con exportación OTLP HTTP en batch hacia `PHOENIX_COLLECTOR_ENDPOINT`. El recurso identifica el proyecto mediante `PHOENIX_PROJECT_NAME`. `OBSERVABILITY_ENABLED=true` activa esta integración al iniciar el worker; los tests pueden desactivarla o inyectar un exportador en memoria.

Se instrumenta LangChain/OpenInference para ver nodos, herramientas y llamadas reales al modelo. El backend está decorado para registrar también las llamadas por rol. Cada intento del worker tiene una raíz `job.execute` con job_id, thread_id, batch_id, modo, generación y versión de prompts. Al reanudar una aprobación o recuperar un trabajo, la nueva ejecución enlaza la traza previa y conserva el mismo job_id. La API de consulta no expone el contexto interno de trazado.

Las reanudaciones producen segmentos de traza separados, enlazados entre sí. La duración de un segmento mide ese intento; no incluye la espera entre la pausa y la aprobación. Para las estadísticas de cinco trabajos completos, distinguir los segmentos con `job.status=DONE` de los segmentos `WAITING_APPROVAL` y de los reintentos.

El exportador filtra entradas, salidas, cabeceras y textos de excepciones. Conserva los nombres de modelo, tokens y metadatos numéricos de costo del instrumentador. No fabrica tokens ni costos en el mock. Phoenix puede estimar costos de llamadas reales cuando reconoce el modelo y dispone de su tarifa. Esos valores no son una factura del proveedor.

El código usa la API estándar OTLP con el atributo de proyecto OpenInference que Phoenix reconoce; no requiere credenciales de una cuenta externa para la instancia local. Las trazas no se envían a LangSmith: el contexto del worker desactiva ese envío aunque hubiera variables de LangSmith en el entorno. Al apagar se vacían los buffers y se cierra el exportador fuera del event loop.

La exportación en memoria ya se probó, incluido un transporte HTTP simulado del SDK que conserva tokens. La recepción en Phoenix real también se verificó: las cinco raíces job.execute tienen el mismo batch_id y estado DONE, y el detalle muestra supervisor, investigación, cálculo, validación y síntesis.

### Cinco solicitudes concurrentes

Con Redis, Phoenix, la API y el worker levantados y con la misma clave configurada:

```powershell
python -m scripts.load_test
```

El script lee `API_ACCESS_KEY` desde la configuración local; no la guarda en el informe. Envía exactamente cinco solicitudes concurrentes con el mismo batch_id y distintas claves de idempotencia, y hace polling hasta el resultado. Guarda el informe en `artifacts/load_report.json`, excluido de Git.

Para demostrar HITL con informes exportados y autorizar explícitamente esas cinco tareas:

```powershell
python -m scripts.load_test --export-report --approve-critical --output artifacts/load_hitl.json
```

Sin `--approve-critical`, una tarea crítica queda pausada y el informe indica `approval_required`. En modo real, esa opción permite consultas que pueden consumir saldo: usarla solo cuando se quiera autorizar la corrida. El script no cambia el modo del servidor ni puede desactivar su política.

Opciones útiles: `--url` para elegir la API, `--timeout` para limitar la espera de cada petición y `--poll-interval` para ajustar el sondeo. Un timeout del cliente no convierte el trabajo en FAILED ni cancela automáticamente su ejecución.

El informe distingue el p95 de aceptación HTTP y el p95 de extremo a extremo medido desde el cliente. Usa rango más cercano: con cinco muestras, el p95 es el máximo. El tiempo de extremo a extremo incluye cola, polling y aprobaciones; no es la duración de un span del worker. No se publica ese p95 como corrida completa si no terminaron las cinco tareas en DONE.

Los campos de costo y p95 del dashboard quedan en null: el script no los calcula ni los sustituye por sus tiempos locales. Para la evidencia obligatoria, se deben capturar en Phoenix.

## Cómo probarlo

Con los cuatro servicios levantados:

```powershell
python -m scripts.check_services
python -m scripts.load_test
```

El primer comando comprueba Redis, JSON, Search, la respuesta HTTP de Phoenix y la disponibilidad de la API. No comprueba por sí solo que el worker esté vivo o que Phoenix haya recibido spans. El segundo envía cinco peticiones y espera sus resultados. En el navegador, abrí la documentación interactiva de FastAPI y el dashboard local de Phoenix usando los puertos publicados por Compose.

En Phoenix, localizar el proyecto y la corrida por su batch_id. Confirmar los cinco trabajos, los nodos y las llamadas al modelo, y revisar los segmentos terminados en DONE. Las pausas y los reintentos deben distinguirse de esas cinco ejecuciones completas.

Guardar en screenshots/ capturas de la lista de trazas, una traza detallada, el costo por ejecución y el p95. Antes de usar una estadística del dashboard, comprobar que su filtro corresponda a la misma corrida y a las cinco ejecuciones completas; una estadística de todo el proyecto con otras trazas no cumple ese objetivo. Si la vista no aplica ese filtro a la estadística, ajustar la captura o la corrida antes de dar la evidencia por completa.

### Próxima prueba con Gemini

Las capturas actuales muestran las cinco ejecuciones con el modelo simulado en Phoenix. El p95 de 0,28 s corresponde a esa prueba. Como no hubo llamadas a un modelo real, los campos de costo aparecen en cero o vacíos.

El próximo paso es integrar Google Gemini y repetir las cinco solicitudes concurrentes con su cuota gratuita. Una vez verificada la corrida, se actualizará este README y se agregarán en `screenshots/` las trazas, el consumo de tokens, el costo estimado por ejecución y la latencia p95 del mismo lote. El costo estimado por Phoenix se distinguirá del importe facturado por el proveedor.

El [repositorio es público](https://github.com/FedeGonzalo16/-API-de-producci-n-y-monitoreo-activo) y se verificó un git clone desde GitHub, el build de esa copia y las 58 pruebas dentro de su imagen, con Redis real y sin omisiones. Lo pendiente de la consigna es la corrida con un proveedor real y su evidencia de costo por ejecución y latencia.

## Estructura de carpetas

```text
.github/workflows/   Pruebas automáticas sin OpenAI
app/                 API, cola, worker, checkpoints, HITL y observabilidad
orchestrator/        Orquestador multiagente reutilizado
  agents/            Especialistas, validación, prompts y herramientas
  core/              Estado, esquemas y configuración del equipo
  services/          Backend real, mock y repositorio de datos
config/              Configuración local excluida de Git
data/                Datos ficticios de precios y referencias
scripts/             Prueba de carga y comprobación de servicios
tests/               Pruebas simuladas e integración Redis optativa
screenshots/         Capturas reales del dashboard con modelo mock y resultados
artifacts/           Archivos generados excluidos de Git
Dockerfile
docker-compose.yml
requirements.txt
.env.example
```

## Troubleshooting

| Síntoma | Qué revisar |
| --- | --- |
| La API no inicia | config/.env, clave de acceso y conexión Redis |
| Respuesta 401 | Cabecera X-API-Key y clave compartida |
| Respuesta 503 | Disponibilidad de Redis o capacidad de la cola |
| PENDING no avanza | Proceso worker, logs y misma configuración que la API |
| WAITING_APPROVAL | Registrar una decisión con el interrupt_id actual |
| Error al inicializar el saver | JSON y Search en Redis y permisos para crear índices |
| No aparecen trazas | OBSERVABILITY_ENABLED, endpoint OTLP y logs del worker |
| No aparece costo en mock | Es esperado; no se inventa consumo del modelo |
| La carga termina por timeout | Consultar el job; el timeout del cliente no lo cancela |

## Changelog

| Versión | Cambio |
| --- | --- |
| Pre-entrega 7 | API, Redis, HITL y trazas verificados en Docker; cinco tareas mock completas y capturas incluidas |
