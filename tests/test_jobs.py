import asyncio
import unittest
from unittest.mock import patch
from uuid import uuid4

import fakeredis.aioredis
from pydantic import ValidationError

from app.errors import AttemptsExhausted, JobConflict, JobNotFound, LeaseLost, QueueFull
from app.jobs import JobStore
from app.schemas import ApprovalDecision, ApprovalRequest, JobError, JobStatus, TaskRequest
from app.settings import Settings


class JobStoreTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
        self.settings = Settings(api_access_key="clave-local-para-pruebas", max_job_attempts=2)
        self.store = JobStore(self.redis, self.settings)
        await self.store.setup()

    async def asyncTearDown(self):
        await self.redis.aclose()

    async def create(self, **kwargs):
        return (await self.store.create(TaskRequest(query="Compará ALFA y BETA", **kwargs)))[0]

    async def paused(self):
        job = await self.create(export_report=True)
        _, token = await self.store.start(job.job_id, "worker")
        await self.store.update_running(job.job_id, token, status=JobStatus.WAITING_APPROVAL,
                                       approval_request=ApprovalRequest(interrupt_id="pause-1", reason="Exportar informe"))
        return job

    async def test_creation_persists_before_worker_reads(self):
        job = await self.create()
        message = (await self.store.read("worker"))[0]
        saved = await self.store.get(message.job_id)
        self.assertEqual(saved.job_id, job.job_id)
        self.assertEqual(saved.status, JobStatus.PENDING)
        self.assertEqual(await self.redis.ttl(self.store.job_key(job.job_id)), -1)
        self.assertEqual(await self.redis.scard(self.store.active), 1)

    async def test_idempotency_deduplicates_concurrent_requests(self):
        request = TaskRequest(query="Compará ALFA y BETA")
        results = await asyncio.gather(*(self.store.create(request, "same-request") for _ in range(12)))
        self.assertEqual(len({job.job_id for job, _ in results}), 1)
        self.assertEqual(sum(not replayed for _, replayed in results), 1)
        self.assertEqual(await self.redis.xlen(self.store.stream), 1)

    async def test_idempotency_key_cannot_change_request(self):
        await self.store.create(TaskRequest(query="ALFA"), "one")
        with self.assertRaises(JobConflict):
            await self.store.create(TaskRequest(query="BETA"), "one")
        self.assertEqual(await self.redis.xlen(self.store.stream), 1)

    async def test_capacity_remains_bounded_under_concurrent_submissions(self):
        self.settings.max_active_jobs = 2
        results = await asyncio.gather(*(self.create() for _ in range(5)), return_exceptions=True)
        self.assertEqual(sum(isinstance(result, QueueFull) for result in results), 3)
        self.assertEqual(await self.redis.xlen(self.store.stream), 2)

    async def test_two_workers_cannot_reserve_same_job(self):
        job = await self.create()
        results = await asyncio.gather(self.store.start(job.job_id, "a"), self.store.start(job.job_id, "b"), return_exceptions=True)
        self.assertEqual(sum(isinstance(result, JobConflict) for result in results), 1)
        self.assertEqual((await self.store.get(job.job_id)).attempts, 1)

    async def test_heartbeat_requires_current_lease(self):
        job = await self.create()
        _, token = await self.store.start(job.job_id, "worker")
        await self.store.heartbeat(job.job_id, token)
        with self.assertRaises(LeaseLost):
            await self.store.heartbeat(job.job_id, "old-owner")
        await self.redis.delete(self.store.lease_key(job.job_id))
        _, new_token = await self.store.start(job.job_id, "new-worker")
        with self.assertRaises(LeaseLost):
            await self.store.update_running(job.job_id, token, status=JobStatus.DONE, result={"ok": True})
        await self.store.heartbeat(job.job_id, new_token)

    async def test_abandoned_job_has_limited_recovery_attempts(self):
        job = await self.create()
        for _ in range(2):
            await self.store.start(job.job_id, "worker")
            await self.redis.delete(self.store.lease_key(job.job_id))
        with self.assertRaises(AttemptsExhausted):
            await self.store.start(job.job_id, "third-worker")
        saved = await self.store.get(job.job_id)
        self.assertEqual(saved.status, JobStatus.FAILED)
        self.assertEqual(saved.error.code, "attempts_exhausted")
        self.assertEqual(await self.redis.scard(self.store.active), 0)

    async def test_terminal_job_is_retained_and_cannot_be_overwritten(self):
        job = (await self.store.create(TaskRequest(query="ALFA"), "finished"))[0]
        _, token = await self.store.start(job.job_id, "worker")
        await self.store.update_running(job.job_id, token, status=JobStatus.DONE, result={"answer": "ok"})
        self.assertGreater(await self.redis.ttl(self.store.job_key(job.job_id)), 0)
        self.assertGreater(await self.redis.ttl(self.store.idempotency_key("finished")), 0)
        with self.assertRaises(JobConflict):
            await self.store.start(job.job_id, "duplicate")
        with self.assertRaises(LeaseLost):
            await self.store.update_running(job.job_id, token, status=JobStatus.FAILED, error=JobError(code="late", message="Late"))
        replayed, flag = await self.store.create(TaskRequest(query="ALFA"), "finished")
        self.assertTrue(flag)
        self.assertEqual(replayed.status, JobStatus.DONE)

    async def test_approval_is_atomic_and_resumes_only_once(self):
        job = await self.paused()
        decision = ApprovalDecision(interrupt_id="pause-1", approved=True)
        results = await asyncio.gather(*(self.store.approve(job.job_id, decision, "api-key") for _ in range(2)), return_exceptions=True)
        self.assertEqual(sum(isinstance(result, JobConflict) for result in results), 1)
        messages = await self.store.read("worker", count=10)
        self.assertEqual([message.operation for message in messages], ["run", "resume"])
        saved = await self.store.get(job.job_id)
        self.assertEqual(saved.status, JobStatus.PENDING)
        self.assertTrue(saved.approval.approved)
        self.assertEqual(saved.generation, 1)
        with self.assertRaises(JobConflict):
            await self.store.start(job.job_id, "stale-message", generation=0)
        resumed, _ = await self.store.start(job.job_id, "worker", generation=1)
        self.assertTrue(resumed.approval.approved)

    async def test_rejection_is_a_negative_resume_decision(self):
        job = await self.paused()
        saved = await self.store.approve(job.job_id, ApprovalDecision(interrupt_id="pause-1", approved=False), "api-key")
        self.assertFalse(saved.approval.approved)
        self.assertEqual(saved.status, JobStatus.PENDING)

    async def test_wrong_interrupt_or_wrong_status_cannot_be_approved(self):
        job = await self.create()
        with self.assertRaises(JobConflict):
            await self.store.approve(job.job_id, ApprovalDecision(interrupt_id="wrong", approved=True), "api-key")
        paused = await self.paused()
        with self.assertRaises(JobConflict):
            await self.store.approve(paused.job_id, ApprovalDecision(interrupt_id="old", approved=True), "api-key")
        self.assertEqual((await self.store.get(paused.job_id)).status, JobStatus.WAITING_APPROVAL)

    async def test_unacknowledged_message_can_be_reclaimed(self):
        await self.create()
        message = (await self.store.read("old-worker"))[0]
        _, reclaimed = await self.store.reclaim("new-worker", min_idle_ms=0)
        self.assertEqual(reclaimed[0].message_id, message.message_id)
        await self.store.acknowledge(message.message_id)
        self.assertEqual((await self.redis.xpending(self.store.stream, self.store.group))["pending"], 0)
        self.assertEqual(await self.redis.xlen(self.store.stream), 0)

    async def test_criticality_is_set_by_server_policy(self):
        self.assertFalse((await self.create()).requires_approval)
        self.assertTrue((await self.create(export_report=True)).requires_approval)
        self.settings.mock_mode = False
        self.assertTrue((await self.create()).requires_approval)

    async def test_missing_job_is_distinct_from_queue_failure(self):
        with self.assertRaises(JobNotFound):
            await self.store.get(uuid4())


class ContractTests(unittest.TestCase):
    def test_invalid_inputs_are_rejected(self):
        for data in ({"query": "  "}, {"query": "ALFA", "critical": False}, {"query": "ALFA", "export_report": "false"}):
            with self.subTest(data=data), self.assertRaises(ValidationError):
                TaskRequest.model_validate(data)
        with self.assertRaises(ValidationError):
            ApprovalDecision(interrupt_id="id", approved="false")

    def test_access_key_is_required_and_masked(self):
        with self.assertRaises(ValidationError):
            Settings(api_access_key="short")
        settings = Settings(api_access_key="clave-local-para-pruebas")
        self.assertNotIn("clave-local-para-pruebas", repr(settings))

    def test_invalid_configuration_error_does_not_echo_secrets(self):
        from app.settings import load_settings
        with patch("app.settings.dotenv_values", return_value={"API_ACCESS_KEY": "short", "OPENAI_API_KEY": "CLAVE_PRIVADA_DE_PRUEBA"}), patch.dict("os.environ", {}, clear=True):
            with self.assertRaises(ValueError) as raised:
                load_settings()
        self.assertNotIn("CLAVE_PRIVADA_DE_PRUEBA", str(raised.exception))
        self.assertTrue(raised.exception.__suppress_context__)
