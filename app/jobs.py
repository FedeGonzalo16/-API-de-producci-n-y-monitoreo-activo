import asyncio
import hashlib
import re
from datetime import datetime, timezone
from uuid import UUID, uuid4
from pydantic import ValidationError
from redis.asyncio import Redis
from redis.exceptions import ResponseError, WatchError
from app.errors import AttemptsExhausted, JobConflict, JobNotFound, LeaseLost, QueueFull, StoredDataError
from app.schemas import (
    ApprovalDecision, ApprovalRecord, ApprovalRequest, JobError, JobRecord,
    JobStatus, QueueMessage, TaskRequest, TERMINAL_STATUSES,
)
from app.settings import Settings

class JobStore:
    # Recibe el cliente para poder probar la lógica sin reemplazarla por otro almacén
    def __init__(self, redis: Redis, settings: Settings):
        self.redis = redis
        self.settings = settings
        self.prefix = settings.redis_namespace
        self.stream = f"{self.prefix}:queue"
        self.active = f"{self.prefix}:active"
        self.cleanup_queue = f"{self.prefix}:checkpoint_cleanup"
        self.group = "workers"

    # Inicializa el grupo sin borrar mensajes que ya estaban en la cola
    async def setup(self) -> None:
        try:
            await self.redis.xgroup_create(self.stream, self.group, id="0-0", mkstream=True)
        except ResponseError as error:
            if not str(error).startswith("BUSYGROUP"):
                raise

    def job_key(self, job_id: UUID) -> str:
        return f"{self.prefix}:job:{job_id}"

    def lease_key(self, job_id: UUID) -> str:
        return f"{self.prefix}:lease:{job_id}"

    def idempotency_key(self, value: str) -> str:
        return f"{self.prefix}:idempotency:{value}"

    # Los datos dañados en Redis no deben aparecer como un trabajo inexistente
    def decode(self, raw: str | None) -> JobRecord:
        if raw is None:
            raise JobNotFound("No existe el trabajo solicitado.")
        try:
            return JobRecord.model_validate_json(raw)
        except ValidationError as error:
            raise StoredDataError("No se pudo leer el estado guardado.") from error

    async def get(self, job_id: UUID) -> JobRecord:
        return self.decode(await self.redis.get(self.job_key(job_id)))

    # Guarda PENDING y el mensaje en una sola transacción
    async def create(self, request: TaskRequest, idempotency_key: str | None = None) -> tuple[JobRecord, bool]:
        if idempotency_key is not None and not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", idempotency_key):
            raise ValueError("Idempotency-Key admite hasta 128 letras, números, guiones o guiones bajos.")
        fingerprint = hashlib.sha256(request.model_dump_json().encode()).hexdigest()
        idem = self.idempotency_key(idempotency_key) if idempotency_key else None
        now = datetime.now(timezone.utc)
        record = JobRecord(job_id=uuid4(), request=request, requires_approval=(not self.settings.mock_mode or request.export_report),
                           created_at=now, updated_at=now, idempotency_key=idempotency_key)
        for _ in range(32):
            async with self.redis.pipeline(transaction=True) as pipe:
                try:
                    await pipe.watch(self.active, *([idem] if idem else []))
                    previous = await pipe.get(idem) if idem else None
                    if previous:
                        old_id, old_fingerprint = previous.split(":", 1)
                        if fingerprint != old_fingerprint:
                            raise JobConflict("Esa clave de idempotencia ya se usó con otra solicitud.")
                        return await self.get(UUID(old_id)), True
                    if await pipe.scard(self.active) >= self.settings.max_active_jobs:
                        raise QueueFull("Se alcanzó la cantidad máxima de trabajos activos.")
                    pipe.multi()
                    pipe.set(self.job_key(record.job_id), record.model_dump_json())
                    pipe.sadd(self.active, str(record.job_id))
                    pipe.xadd(self.stream, {"job_id": str(record.job_id), "operation": "run", "generation": "0"})
                    if idem:
                        pipe.set(idem, f"{record.job_id}:{fingerprint}")
                    await pipe.execute()
                    return record, False
                except WatchError:
                    await asyncio.sleep(0)
        raise JobConflict("La cola está recibiendo cambios simultáneos; reintentá la solicitud.")

    # Obtiene trabajos nuevos; los abandonados se recuperan con reclaim
    async def read(self, consumer: str, count: int = 1, block_ms: int = 1000) -> list[QueueMessage]:
        rows = await self.redis.xreadgroup(self.group, consumer, {self.stream: ">"}, count=count, block=block_ms)
        return [QueueMessage(message_id=message_id, **fields) for _, messages in rows for message_id, fields in messages]

    async def reclaim(self, consumer: str, min_idle_ms: int, start_id: str = "0-0", count: int = 10) -> tuple[str, list[QueueMessage]]:
        rows = await self.redis.xautoclaim(self.stream, self.group, consumer, min_idle_ms, start_id=start_id, count=count)
        return rows[0], [QueueMessage(message_id=message_id, **fields) for message_id, fields in rows[1]]

    # Se reconoce el mensaje después de guardar el estado de su ejecución
    async def acknowledge(self, message_id: str) -> None:
        await self.redis.xack(self.stream, self.group, message_id)
        await self.redis.xdel(self.stream, message_id)

    # El lease impide que dos consumidores procesen el mismo trabajo a la vez
    async def start(self, job_id: UUID, consumer: str, *, generation: int = 0) -> tuple[JobRecord, str]:
        key, lease = self.job_key(job_id), self.lease_key(job_id)
        token = f"{consumer}:{uuid4()}"
        for _ in range(32):
            async with self.redis.pipeline(transaction=True) as pipe:
                try:
                    await pipe.watch(key, lease)
                    job = self.decode(await pipe.get(key))
                    if generation != job.generation:
                        raise JobConflict("El mensaje pertenece a una ejecución anterior del trabajo.")
                    if job.status not in {JobStatus.PENDING, JobStatus.RUNNING}:
                        raise JobConflict("El trabajo no está disponible para ejecutarse.")
                    if await pipe.exists(lease):
                        raise JobConflict("Otro worker está procesando el trabajo.")
                    if job.attempts >= self.settings.max_job_attempts:
                        job = JobRecord.model_validate(job.model_dump() | {
                            "status": JobStatus.FAILED,
                            "updated_at": datetime.now(timezone.utc),
                            "error": JobError(code="attempts_exhausted", message="El trabajo agotó sus intentos de recuperación."),
                        })
                        pipe.multi()
                        pipe.set(key, job.model_dump_json(), ex=self.settings.job_retention_seconds)
                        pipe.srem(self.active, str(job_id))
                        pipe.zadd(self.cleanup_queue, {str(job_id): job.updated_at.timestamp() + self.settings.job_retention_seconds})
                        if job.idempotency_key:
                            pipe.expire(self.idempotency_key(job.idempotency_key), self.settings.job_retention_seconds)
                        await pipe.execute()
                        raise AttemptsExhausted("El trabajo agotó sus intentos y quedó en FAILED.")
                    job = JobRecord.model_validate(job.model_dump() | {"status": JobStatus.RUNNING,
                        "attempts": job.attempts + 1, "updated_at": datetime.now(timezone.utc)})
                    pipe.multi()
                    pipe.set(key, job.model_dump_json())
                    pipe.set(lease, token, ex=self.settings.lease_seconds)
                    await pipe.execute()
                    return job, token
                except WatchError:
                    await asyncio.sleep(0)
        raise JobConflict("No se pudo reservar el trabajo por cambios concurrentes.")

    # Conserva el contexto de la traza para enlazar una recuperación o aprobación posterior
    async def save_trace_context(self, job_id: UUID, token: str, carrier: dict[str, str]) -> None:
        key, lease = self.job_key(job_id), self.lease_key(job_id)
        for _ in range(32):
            async with self.redis.pipeline(transaction=True) as pipe:
                try:
                    await pipe.watch(key, lease)
                    job = self.decode(await pipe.get(key))
                    if job.status != JobStatus.RUNNING or await pipe.get(lease) != token:
                        raise LeaseLost("No se puede guardar la traza de una ejecución sin reserva.")
                    job.trace_context = {name: value for name, value in carrier.items() if name == "traceparent"}
                    pipe.multi()
                    pipe.set(key, job.model_dump_json())
                    await pipe.execute()
                    return
                except WatchError:
                    await asyncio.sleep(0)
        raise LeaseLost("Cambió la reserva mientras se guardaba la traza.")

    # Solo el dueño del lease puede extenderlo
    async def heartbeat(self, job_id: UUID, token: str) -> None:
        lease = self.lease_key(job_id)
        for _ in range(32):
            async with self.redis.pipeline(transaction=True) as pipe:
                try:
                    await pipe.watch(lease)
                    if await pipe.get(lease) != token:
                        raise LeaseLost("El worker perdió la reserva del trabajo.")
                    pipe.multi()
                    pipe.expire(lease, self.settings.lease_seconds)
                    await pipe.execute()
                    return
                except WatchError:
                    await asyncio.sleep(0)
        raise LeaseLost("No se pudo renovar la reserva del trabajo.")

    # Reintenta si un heartbeat cambió el TTL, pero rechaza un dueño o estado distintos
    async def update_running(self, job_id: UUID, token: str, *, status: JobStatus,
                             result: dict | None = None, error: JobError | None = None,
                             approval_request: ApprovalRequest | None = None) -> JobRecord:
        if status not in TERMINAL_STATUSES | {JobStatus.WAITING_APPROVAL}:
            raise ValueError("La transición solicitada no está permitida.")
        key, lease = self.job_key(job_id), self.lease_key(job_id)
        for _ in range(32):
            async with self.redis.pipeline(transaction=True) as pipe:
                try:
                    await pipe.watch(key, lease)
                    job = self.decode(await pipe.get(key))
                    if job.status != JobStatus.RUNNING or await pipe.get(lease) != token:
                        raise LeaseLost("El worker ya no puede actualizar este trabajo.")
                    job = JobRecord.model_validate(job.model_dump() | {"status": status, "result": result,
                        "error": error, "approval_request": approval_request, "updated_at": datetime.now(timezone.utc)})
                    pipe.multi()
                    pipe.set(key, job.model_dump_json())
                    pipe.delete(lease)
                    if status in TERMINAL_STATUSES:
                        pipe.srem(self.active, str(job_id))
                        pipe.zadd(self.cleanup_queue, {str(job_id): job.updated_at.timestamp() + self.settings.job_retention_seconds})
                        pipe.expire(key, self.settings.job_retention_seconds)
                        if job.idempotency_key:
                            pipe.expire(self.idempotency_key(job.idempotency_key), self.settings.job_retention_seconds)
                    await pipe.execute()
                    return job
                except WatchError:
                    await asyncio.sleep(0)
        raise LeaseLost("No se pudo guardar el resultado por cambios concurrentes.")

    # Registra la decisión y encola una continuación; no ejecuta el grafo en la API
    async def approve(self, job_id: UUID, decision: ApprovalDecision, actor: str) -> JobRecord:
        key = self.job_key(job_id)
        async with self.redis.pipeline(transaction=True) as pipe:
            try:
                await pipe.watch(key)
                job = self.decode(await pipe.get(key))
                if job.status != JobStatus.WAITING_APPROVAL or job.approval_request is None:
                    raise JobConflict("El trabajo no está esperando aprobación.")
                if decision.interrupt_id != job.approval_request.interrupt_id:
                    raise JobConflict("La aprobación no corresponde a la pausa actual.")
                job = JobRecord.model_validate(job.model_dump() | {"status": JobStatus.PENDING,
                    "approval": ApprovalRecord(**decision.model_dump(), actor=actor, decided_at=datetime.now(timezone.utc)),
                    "updated_at": datetime.now(timezone.utc), "attempts": 0, "generation": job.generation + 1})
                pipe.multi()
                pipe.set(key, job.model_dump_json())
                pipe.xadd(self.stream, {"job_id": str(job_id), "operation": "resume", "generation": str(job.generation)})
                await pipe.execute()
                return job
            except WatchError as error:
                raise JobConflict("La decisión ya fue registrada por otra petición.") from error
