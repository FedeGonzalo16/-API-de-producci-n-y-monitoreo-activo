# Evidencias con infraestructura real y modelo mock

Estas capturas provienen de Phoenix local ejecutado en Docker. La API, el worker, Redis y el colector eran servicios reales. El modelo fue simulado: no se usó saldo de OpenAI y no hay evidencia de costos de un proveedor real.

## Capturas incluidas

| Archivo | Qué muestra |
| --- | --- |
| [01-trazas-cinco-mock.png](01-trazas-cinco-mock.png) | Cinco raíces job.execute terminadas correctamente |
| [02-detalle-traza-mock.png](02-detalle-traza-mock.png) | Supervisor, especialistas, herramientas y atributos mode=mock y batch_id |
| [03-latencia-p95-mock.png](03-latencia-p95-mock.png) | Cinco trazas y tooltip p95 de aproximadamente 0,28 s |
| [04-hitl-pausa-mock.png](04-hitl-pausa-mock.png) | Traza de la tarea con WAITING_APPROVAL |
| [05-hitl-reanudacion-mock.png](05-hitl-reanudacion-mock.png) | La misma tarea en DONE después de aprobar y reiniciar el worker |

## Condiciones de la corrida

El batch_id fue load-e89a118bc9604a74a2d2959fd615414c. Antes de ejecutar HITL, Phoenix contenía únicamente las cinco trazas de esa corrida. Las primeras tres capturas se guardaron en ese momento. El p95 mostrado pertenece a esas cinco ejecuciones completas con modelos simulados.

El script de carga registró p95 de aceptación HTTP de 58,948 ms y p95 de extremo a extremo de 572,874 ms. Estos tiempos incluyen intervalos distintos de la duración de las trazas; no sustituyen la medición del dashboard. El registro [resultados-mock.json](resultados-mock.json) conserva las referencias de la verificación.

Las pruebas HITL posteriores comprobaron persistencia después de reiniciar API, worker y Redis, aprobación duplicada rechazada con 409, continuación hasta DONE, informe persistido y rechazo con REJECTED. La gráfica actual de todo el proyecto puede incluir esas trazas adicionales y diferir de la captura inicial.

## Qué sigue pendiente

Falta ejecutar cinco solicitudes con un proveedor real y capturar su costo por ejecución y su p95. Los campos de costo vacíos o en cero de estas imágenes reflejan ausencia de consumo del modelo; no representan una medición de costo real.

Para repetir la evidencia, usar una corrida identificable y filtrar el mismo batch_id y las raíces DONE. Separar pausas WAITING_APPROVAL y reintentos. No usar estadísticas generales que mezclen otras corridas. No incluir claves ni cabeceras de autenticación en las capturas.
