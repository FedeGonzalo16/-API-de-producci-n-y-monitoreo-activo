import asyncio
import logging
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from uuid import uuid4
from langgraph.checkpoint.base import BaseCheckpointSaver
from langgraph.checkpoint.redis.aio import AsyncRedisSaver
from redis.asyncio import Redis
from redis.exceptions import RedisError
from opentelemetry.trace import Status, StatusCode
from app.checkpoints import CheckpointSerializer
from app.errors import AttemptsExhausted, JobConflict, JobNotFound, LeaseLost
from app.graph import GraphRunner, Outcome, build_workflow
from app.jobs import JobStore
from app.lifecycle import termination_event
from app.maintenance import maintain_checkpoints
from app.observability import ObservedBackend, Telemetry, configure_observability
from app.schemas import JobError, JobRecord, JobStatus, QueueMessage, TERMINAL_STATUSES
from app.settings import Settings, load_settings
from orchestrator.services.backend import open_backend
from orchestrator.services.repository import KnowledgeStore, MarketRepository

logger = logging.getLogger(__name__)

class Worker:
    # Cada trabajo obtiene su propio backend; el mock no comparte contadores entre solicitudes
    def __init__(self, store: JobStore, runner_factory: Callable, settings: Settings, telemetry: Telemetry | None = None):
        self.store = store
        self.runner_factory = runner_factory
        self.settings = settings
        self.telemetry = telemetry or Telemetry.disabled()

    # Renueva la reserva mientras la ejecución y su escritura final siguen activas
    async def heartbeat(self, job: JobRecord, token: str) -> None:
        while True:
            await asyncio.sleep(self.settings.lease_seconds / 3)
            await self.store.heartbeat(job.job_id, token)

    # El timeout también cubre la preparación y cierre del backend de ese trabajo
    async def execute(self, job: JobRecord) -> Outcome:
        async with asyncio.timeout(self.settings.run_timeout):
            async with self.runner_factory() as runner:
                return await runner.execute(job)

    # Un mensaje duplicado nunca debe iniciar una segunda ejecución simultánea
    async def process(self, message: QueueMessage, consumer: str) -> None:
        try:
            job, token = await self.store.start(message.job_id, consumer, generation=message.generation)
        except (AttemptsExhausted, JobNotFound):
            await self.store.acknowledge(message.message_id)
            return
        except JobConflict:
            try:
                current = await self.store.get(message.job_id)
            except JobNotFound:
                await self.store.acknowledge(message.message_id)
                return
            if (current.generation != message.generation or current.status in TERMINAL_STATUSES
                    or current.status == JobStatus.WAITING_APPROVAL):
                await self.store.acknowledge(message.message_id)
            return

        with self.telemetry.job_span(job, self.settings.mock_mode) as span:
            try:
                carrier = self.telemetry.carrier()
                if carrier:
                    await self.store.save_trace_context(job.job_id, token, carrier)
                await self.process_reserved(job, token, message, span)
            except BaseException as error:
                span.set_status(Status(StatusCode.ERROR))
                span.set_attribute("error.type", type(error).__name__)
                raise

    # Mantiene la reserva durante la ejecución y publica su estado antes del ACK
    async def process_reserved(self, job: JobRecord, token: str, message: QueueMessage, span) -> None:
        execution = asyncio.create_task(self.execute(job))
        renewal = asyncio.create_task(self.heartbeat(job, token))
        try:
            finished, _ = await asyncio.wait({execution, renewal}, return_when=asyncio.FIRST_COMPLETED)
            if renewal in finished:
                await renewal
                raise LeaseLost("Se interrumpió la renovación de la reserva.")
            outcome = await execution
            await self.store.update_running(job.job_id, token, status=outcome.status,
                result=outcome.result, error=outcome.error, approval_request=outcome.approval_request)
            span.set_attribute("job.status", outcome.status.value)
            span.set_status(Status(StatusCode.ERROR if outcome.status == JobStatus.FAILED else StatusCode.OK))
            await self.store.acknowledge(message.message_id)
        except (LeaseLost, RedisError):
            # El mensaje queda pendiente para otro intento; este worker ya no debe publicar resultados
            raise
        except Exception as error:
            span.set_status(Status(StatusCode.ERROR))
            span.set_attribute("error.type", type(error).__name__)
            span.set_attribute("job.status", "FAILED")
            logger.warning("Falló el trabajo %s (%s)", job.job_id, type(error).__name__)
            code = "execution_timeout" if isinstance(error, TimeoutError) else "execution_failed"
            await self.store.update_running(job.job_id, token, status=JobStatus.FAILED,
                error=JobError(code=code, message="No se pudo completar la tarea."))
            await self.store.acknowledge(message.message_id)
        finally:
            execution.cancel()
            renewal.cancel()
            await asyncio.gather(execution, renewal, return_exceptions=True)

    # Cada consumidor procesa un trabajo a la vez y recupera mensajes abandonados
    async def consume(self, consumer: str) -> None:
        cursor = "0-0"
        while True:
            try:
                cursor, messages = await self.store.reclaim(consumer,
                    min_idle_ms=self.settings.lease_seconds * 1000, start_id=cursor, count=1)
                if not messages:
                    messages = await self.store.read(consumer, count=1, block_ms=1000)
                for message in messages:
                    try:
                        await self.process(message, consumer)
                    except LeaseLost:
                        logger.info("Se perdió una reserva; el mensaje queda pendiente de recuperación")
            except RedisError:
                logger.warning("Redis no está disponible; se reintentará la lectura de la cola")
                await asyncio.sleep(1)

    # El número de consumidores limita la concurrencia sin sacar trabajos de más de la cola
    async def serve(self) -> None:
        async with asyncio.TaskGroup() as group:
            for index in range(self.settings.worker_concurrency):
                group.create_task(self.consume(f"{uuid4().hex}-{index}"))

# Espera una petición de cierre y cancela consumidores y mantenimiento antes de cerrar Redis
async def serve_until_stopped(worker: Worker, jobs: JobStore, saver: BaseCheckpointSaver, stop: asyncio.Event) -> None:
    async with asyncio.TaskGroup() as group:
        consumers = group.create_task(worker.serve())
        maintenance = group.create_task(maintain_checkpoints(jobs, saver))
        await stop.wait()
        consumers.cancel()
        maintenance.cancel()

# El worker usa Redis real tanto para la cola como para los checkpoints
async def run_worker(stop: asyncio.Event) -> None:
    settings = load_settings()
    telemetry = configure_observability(settings)
    client = Redis.from_url(settings.redis_url.get_secret_value(), decode_responses=True,
                            socket_connect_timeout=3, socket_timeout=5)
    try:
        jobs = JobStore(client, settings)
        await jobs.setup()
        knowledge = KnowledgeStore(settings.knowledge_path)
        await knowledge.setup()
        repository = await MarketRepository.load()
        async with AsyncRedisSaver.from_conn_string(settings.redis_url.get_secret_value(),
                checkpoint_prefix=f"{settings.redis_namespace}_checkpoint",
                checkpoint_write_prefix=f"{settings.redis_namespace}_writes") as saver:
            saver.serde = CheckpointSerializer()
            await saver.asetup()

            # Reutiliza los datos locales, pero crea un contexto de modelo por solicitud
            @asynccontextmanager
            async def runner_factory() -> AsyncIterator[GraphRunner]:
                async with open_backend(settings, mock=settings.mock_mode) as backend:
                    graph = build_workflow(ObservedBackend(backend, telemetry, settings.mock_mode), knowledge, repository, settings, saver)
                    yield GraphRunner(graph, settings)

            await serve_until_stopped(Worker(jobs, runner_factory, settings, telemetry), jobs, saver, stop)
    finally:
        try:
            await client.aclose()
        finally:
            await telemetry.close()

# Instala el cierre por SIGTERM; Ctrl+C mantiene el comportamiento de asyncio.run
async def worker_main() -> None:
    with termination_event() as stop:
        await run_worker(stop)

# Mantiene los detalles de infraestructura fuera de los mensajes de consola
if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    try:
        asyncio.run(worker_main())
    except KeyboardInterrupt:
        logger.info("Worker detenido; los mensajes sin confirmar quedan recuperables")
    except Exception as error:
        logger.error("No se pudo iniciar o mantener el worker (%s)", type(error).__name__)
        raise SystemExit(1)
