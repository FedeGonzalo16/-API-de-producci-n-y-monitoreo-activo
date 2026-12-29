import unittest
from unittest.mock import AsyncMock

import fakeredis.aioredis

from app.jobs import JobStore
from app.maintenance import cleanup_checkpoints
from app.schemas import ApprovalRequest, JobStatus, TaskRequest
from app.settings import Settings


class MaintenanceTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
        self.store = JobStore(self.redis, Settings(api_access_key="clave-local-para-pruebas", job_retention_seconds=60))
        await self.store.setup()
        self.saver = AsyncMock()
        self.saver.alist = self.empty_checkpoints

    async def asyncTearDown(self):
        await self.redis.aclose()

    async def empty_checkpoints(self, *args, **kwargs):
        for value in []:
            yield value

    async def create(self):
        job, _ = await self.store.create(TaskRequest(query="Comparar ALFA y BETA"))
        _, token = await self.store.start(job.job_id, "test")
        return job, token

    async def test_cleanup_waits_for_retention_then_removes_marker(self):
        job, token = await self.create()
        done = await self.store.update_running(job.job_id, token, status=JobStatus.DONE, result={"answer": "Listo"})
        deadline = done.updated_at.timestamp() + 60
        self.assertEqual(await cleanup_checkpoints(self.store, self.saver, now=deadline - 1), 0)
        self.saver.adelete_thread.assert_not_awaited()
        self.assertEqual(await cleanup_checkpoints(self.store, self.saver, now=deadline + 1), 1)
        self.saver.adelete_thread.assert_awaited_once_with(str(job.job_id))
        self.assertEqual(await self.redis.zcard(self.store.cleanup_queue), 0)

    async def test_expired_job_record_keeps_durable_cleanup_schedule(self):
        job, token = await self.create()
        await self.store.update_running(job.job_id, token, status=JobStatus.DONE, result={"answer": "Listo"})
        await self.redis.delete(self.store.job_key(job.job_id))
        self.assertEqual(await cleanup_checkpoints(self.store, self.saver, now=float("inf")), 1)

    async def test_waiting_approval_and_running_jobs_are_never_deleted(self):
        job, token = await self.create()
        await self.redis.zadd(self.store.cleanup_queue, {str(job.job_id): 0})
        self.assertEqual(await cleanup_checkpoints(self.store, self.saver), 0)
        await self.store.update_running(job.job_id, token, status=JobStatus.WAITING_APPROVAL,
            approval_request=ApprovalRequest(interrupt_id="pause", reason="Aprobar informe"))
        self.assertEqual(await cleanup_checkpoints(self.store, self.saver), 0)
        await self.redis.srem(self.store.active, str(job.job_id))
        self.assertEqual(await cleanup_checkpoints(self.store, self.saver), 0)
        self.saver.adelete_thread.assert_not_awaited()

    async def test_cleanup_failure_is_retryable(self):
        job, token = await self.create()
        await self.store.update_running(job.job_id, token, status=JobStatus.DONE, result={"answer": "Listo"})
        self.saver.adelete_thread.side_effect = RuntimeError("simulado")
        self.assertEqual(await cleanup_checkpoints(self.store, self.saver, now=float("inf")), 0)
        self.assertEqual(await self.redis.zcard(self.store.cleanup_queue), 1)
        self.saver.adelete_thread.side_effect = None
        self.assertEqual(await cleanup_checkpoints(self.store, self.saver, now=float("inf")), 1)

    async def test_remaining_checkpoints_keep_cleanup_marker(self):
        job, token = await self.create()
        await self.store.update_running(job.job_id, token, status=JobStatus.DONE, result={"answer": "Listo"})

        async def remaining(*args, **kwargs):
            yield object()

        self.saver.alist = remaining
        self.assertEqual(await cleanup_checkpoints(self.store, self.saver, now=float("inf")), 0)
        self.assertEqual(await self.redis.zcard(self.store.cleanup_queue), 1)

    async def test_exhausted_recovery_also_schedules_cleanup(self):
        from app.errors import AttemptsExhausted
        job, _ = await self.create()
        for attempt in range(self.store.settings.max_job_attempts - 1):
            await self.redis.delete(self.store.lease_key(job.job_id))
            await self.store.start(job.job_id, "recovered")
        await self.redis.delete(self.store.lease_key(job.job_id))
        with self.assertRaises(AttemptsExhausted):
            await self.store.start(job.job_id, "exhausted")
        self.assertIsNotNone(await self.redis.zscore(self.store.cleanup_queue, str(job.job_id)))
