import asyncio
import logging
import time
from uuid import UUID
from app.errors import JobNotFound
from app.jobs import JobStore
from app.schemas import TERMINAL_STATUSES

logger = logging.getLogger(__name__)

# Borra únicamente checkpoints de trabajos terminales cuyo plazo de retención venció
async def cleanup_checkpoints(store: JobStore, saver, *, now: float | None = None) -> int:
    deadline = time.time() if now is None else now
    candidates = await store.redis.zrangebyscore(store.cleanup_queue, "-inf", deadline, start=0, num=50)
    deleted = 0
    for value in candidates:
        try:
            job_id = UUID(value)
            if await store.redis.sismember(store.active, value):
                continue
            try:
                job = await store.get(job_id)
            except JobNotFound:
                job = None
            if job is not None and job.status not in TERMINAL_STATUSES:
                continue
            # El marcador se guarda junto al estado terminal y sobrevive al TTL del registro
            await saver.adelete_thread(str(job_id))
            config = {"configurable": {"thread_id": str(job_id)}}
            async for _ in saver.alist(config, limit=1):
                raise RuntimeError("Todavía quedan checkpoints del trabajo")
            await store.redis.zrem(store.cleanup_queue, value)
            deleted += 1
        except asyncio.CancelledError:
            raise
        except Exception as error:
            # Conserva el marcador para volver a intentar sin ocultar el fallo ni suscribir datos privados
            logger.warning("No se pudo limpiar un checkpoint (%s)", type(error).__name__)
    return deleted

# Ejecuta mantenimiento sin ocupar consumidores de la cola de trabajos
async def maintain_checkpoints(store: JobStore, saver) -> None:
    while True:
        try:
            await cleanup_checkpoints(store, saver)
        except Exception as error:
            logger.warning("Mantenimiento de checkpoints no disponible (%s)", type(error).__name__)
        await asyncio.sleep(60)
