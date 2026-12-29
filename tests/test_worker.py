import asyncio
import json
import unittest
from contextlib import asynccontextmanager
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import AsyncMock, patch

import fakeredis.aioredis
import httpx
from langgraph.checkpoint.memory import InMemorySaver

from app.checkpoints import CheckpointSerializer
from app.errors import LeaseLost
from app.graph import GraphRunner, build_workflow
from app.jobs import JobStore
from app.main import create_app
from app.schemas import ApprovalDecision, JobStatus, TaskRequest
from app.settings import Settings
from app.worker import Worker, serve_until_stopped
from orchestrator.core.schemas import CalculationInput
from orchestrator.runtime import DEMO_QUERY
from orchestrator.services.mock_backend import MockBackend
from orchestrator.services.repository import KnowledgeStore, MarketRepository


class WorkerTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.settings = Settings(api_access_key="clave-local-para-pruebas",
            knowledge_db=Path(self.temp.name) / "knowledge.sqlite", reports_dir=Path(self.temp.name) / "reports")
        self.redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
        self.store = JobStore(self.redis, self.settings)
        await self.store.setup()
        self.knowledge = KnowledgeStore(self.settings.knowledge_path)
        await self.knowledge.setup()
        self.repository = await MarketRepository.load()
        self.saver = InMemorySaver(serde=CheckpointSerializer())
        self.backends = []
        self.active = 0
        self.maximum_active = 0
        self.worker = Worker(self.store, self.runner_factory, self.settings)

    async def asyncTearDown(self):
        await self.redis.aclose()

    @asynccontextmanager
    async def runner_factory(self):
        backend = MockBackend()
        self.backends.append(backend)
        graph = build_workflow(backend, self.knowledge, self.repository, self.settings, self.saver)
        self.active += 1
        self.maximum_active = max(self.maximum_active, self.active)
        try:
            yield GraphRunner(graph, self.settings)
        finally:
            self.active -= 1

    async def create(self, export=False):
        return (await self.store.create(TaskRequest(query=DEMO_QUERY, export_report=export)))[0]

    async def process_next(self):
        message = (await self.store.read("test-worker"))[0]
        await self.worker.process(message, "test-worker")
        return message

    async def approve(self, job, approved=True):
        current = await self.store.get(job.job_id)
        return await self.store.approve(job.job_id, ApprovalDecision(
            interrupt_id=current.approval_request.interrupt_id, approved=approved), "api-key")

    async def test_noncritical_task_runs_complete_team(self):
        job = await self.create()
        await self.process_next()
        result = await self.store.get(job.job_id)
        self.assertEqual(result.status, JobStatus.DONE)
        self.assertEqual(result.result["calculations"]["metrics"][0]["rsi"], "71.87")
        self.assertIsNone(result.result["report_file"])
        self.assertEqual((await self.redis.xpending(self.store.stream, self.store.group))["pending"], 0)

    async def test_export_pauses_then_resumes_with_new_worker_and_backend(self):
        job = await self.create(export=True)
        await self.process_next()
        pending = await self.store.get(job.job_id)
        self.assertEqual(pending.status, JobStatus.WAITING_APPROVAL)
        self.assertEqual(self.backends[0].calls, [])
        self.assertFalse(self.settings.reports_path.exists())
        self.assertFalse(await self.redis.exists(self.store.lease_key(job.job_id)))
        await self.approve(job)
        self.worker = Worker(self.store, self.runner_factory, self.settings)
        message = await self.process_next()
        done = await self.store.get(job.job_id)
        self.assertEqual(done.status, JobStatus.DONE)
        report = self.settings.reports_path / done.result["report_file"]
        self.assertEqual(json.loads(report.read_text(encoding="utf-8"))["analysis"]["calculations"]["metrics"][0]["rsi"], "71.87")
        modified = report.stat().st_mtime_ns
        await self.worker.process(message, "duplicate-worker")
        self.assertEqual(report.stat().st_mtime_ns, modified)
        self.assertEqual(len(list(self.settings.reports_path.iterdir())), 1)

    async def test_rejection_does_not_call_model_or_export(self):
        job = await self.create(export=True)
        await self.process_next()
        await self.approve(job, approved=False)
        await self.process_next()
        self.assertEqual((await self.store.get(job.job_id)).status, JobStatus.REJECTED)
        self.assertTrue(all(not backend.calls for backend in self.backends))
        self.assertFalse(self.settings.reports_path.exists())

    async def test_backend_failure_becomes_failed_without_private_details(self):
        @asynccontextmanager
        async def broken_factory():
            raise RuntimeError("CLAVE_PRIVADA")
            yield
        self.worker = Worker(self.store, broken_factory, self.settings)
        job = await self.create()
        await self.process_next()
        failed = await self.store.get(job.job_id)
        self.assertEqual(failed.status, JobStatus.FAILED)
        self.assertEqual(failed.error.code, "execution_failed")
        self.assertNotIn("CLAVE_PRIVADA", failed.model_dump_json())

    async def test_timeout_becomes_failed(self):
        class Slow:
            async def execute(self, job):
                await asyncio.sleep(1)
        @asynccontextmanager
        async def factory():
            yield Slow()
        self.settings.run_timeout = 0.03
        self.worker = Worker(self.store, factory, self.settings)
        job = await self.create()
        await self.process_next()
        result = await self.store.get(job.job_id)
        self.assertEqual(result.status, JobStatus.FAILED)
        self.assertEqual(result.error.code, "execution_timeout")

    async def test_checkpoint_survives_cancel_after_export_before_job_update(self):
        job = await self.create(export=True)
        await self.process_next()
        await self.approve(job)
        message = (await self.store.read("old-worker"))[0]
        with patch.object(self.store, "update_running", new=AsyncMock(side_effect=asyncio.CancelledError())):
            with self.assertRaises(asyncio.CancelledError):
                await self.worker.process(message, "old-worker")
        report = self.settings.reports_path / f"{job.job_id}.json"
        self.assertTrue(report.exists())
        modified = report.stat().st_mtime_ns
        self.assertEqual((await self.store.get(job.job_id)).status, JobStatus.RUNNING)
        await self.redis.delete(self.store.lease_key(job.job_id))
        _, messages = await self.store.reclaim("new-worker", min_idle_ms=0)
        restarted = Worker(self.store, self.runner_factory, self.settings)
        await restarted.process(messages[0], "new-worker")
        self.assertEqual((await self.store.get(job.job_id)).status, JobStatus.DONE)
        self.assertEqual(self.backends[-1].calls, [])
        self.assertEqual(report.stat().st_mtime_ns, modified)

    async def test_missing_approval_checkpoint_fails_closed(self):
        job = await self.create(export=True)
        await self.process_next()
        await self.approve(job)
        self.saver = InMemorySaver(serde=CheckpointSerializer())
        await self.process_next()
        self.assertEqual((await self.store.get(job.job_id)).status, JobStatus.FAILED)
        self.assertFalse(self.settings.reports_path.exists())

    async def test_worker_policy_cannot_silently_change_between_api_and_execution(self):
        job = await self.create()
        self.settings.mock_mode = False
        await self.process_next()
        self.assertEqual((await self.store.get(job.job_id)).status, JobStatus.FAILED)
        self.assertTrue(all(not backend.calls for backend in self.backends))

    async def test_model_cost_policy_pauses_before_calling_backend(self):
        self.settings.mock_mode = False
        job = await self.create()
        await self.process_next()
        self.assertEqual((await self.store.get(job.job_id)).status, JobStatus.WAITING_APPROVAL)
        self.assertEqual(self.backends[0].calls, [])

    async def test_five_api_requests_finish_with_bounded_worker_concurrency(self):
        app = create_app(self.settings, self.store)
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test",
                                        headers={"X-API-Key": self.settings.api_access_key.get_secret_value()}) as client:
                responses = await asyncio.gather(*(client.post("/tasks", json={"query": DEMO_QUERY, "batch_id": "mock-five"}) for _ in range(5)))
                self.assertTrue(all(response.status_code == 202 for response in responses))
                service = asyncio.create_task(self.worker.serve())
                try:
                    async with asyncio.timeout(15):
                        while True:
                            states = await asyncio.gather(*(client.get(response.json()["status_url"]) for response in responses))
                            if all(state.json()["status"] == "DONE" for state in states):
                                break
                            await asyncio.sleep(0.02)
                finally:
                    service.cancel()
                    await asyncio.gather(service, return_exceptions=True)
        self.assertLessEqual(self.maximum_active, self.settings.worker_concurrency)
        self.assertEqual(len(self.backends), 5)
        self.assertTrue(all(len(backend.calls) == 10 for backend in self.backends))

    async def test_checkpoint_serializer_preserves_numbers_dates_and_models(self):
        serializer = CheckpointSerializer()
        for value in (Decimal("71.87"), Decimal("0.000000000123"),
                      await self.repository.calculate(CalculationInput(symbols=["ALFA", "BETA"]))):
            restored = serializer.loads_typed(serializer.dumps_typed(value))
            self.assertEqual(restored, value)
            self.assertEqual(type(restored), type(value))

    async def test_cancelled_analysis_resumes_from_nested_checkpoint(self):
        entered = asyncio.Event()
        class InterruptedBackend(MockBackend):
            async def ask(self, role, schema, prompt, context):
                if role == "analysis_plan":
                    entered.set()
                    await asyncio.Event().wait()
                return await super().ask(role, schema, prompt, context)
        @asynccontextmanager
        async def factory():
            graph = build_workflow(InterruptedBackend(), self.knowledge, self.repository, self.settings, self.saver)
            yield GraphRunner(graph, self.settings)
        job = await self.create()
        message = (await self.store.read("old-worker"))[0]
        task = asyncio.create_task(Worker(self.store, factory, self.settings).process(message, "old-worker"))
        await asyncio.wait_for(entered.wait(), timeout=5)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        await self.redis.delete(self.store.lease_key(job.job_id))
        _, messages = await self.store.reclaim("new-worker", min_idle_ms=0)
        await self.worker.process(messages[0], "new-worker")
        result = await self.store.get(job.job_id)
        self.assertEqual(result.status, JobStatus.DONE)
        self.assertEqual(result.result["calculations"]["metrics"][0]["rsi"], "71.87")
        roles = {call["role"] for call in self.backends[-1].calls}
        self.assertNotIn("research_plan", roles)
        self.assertNotIn("research_note", roles)

    async def test_lost_lease_cancels_execution_without_acknowledging_message(self):
        class LostLeaseWorker(Worker):
            async def heartbeat(worker, job, token):
                await self.redis.delete(self.store.lease_key(job.job_id))
                raise LeaseLost("Reserva perdida en la prueba")
        job = await self.create()
        message = (await self.store.read("old-worker"))[0]
        worker = LostLeaseWorker(self.store, self.runner_factory, self.settings)
        with self.assertRaises(LeaseLost):
            await worker.process(message, "old-worker")
        self.assertEqual((await self.store.get(job.job_id)).status, JobStatus.RUNNING)
        self.assertEqual((await self.redis.xpending(self.store.stream, self.store.group))["pending"], 1)
        _, messages = await self.store.reclaim("new-worker", min_idle_ms=0)
        await self.worker.process(messages[0], "new-worker")
        self.assertEqual((await self.store.get(job.job_id)).status, JobStatus.DONE)

    async def test_shutdown_preserves_running_job_and_leaves_queued_job_untouched(self):
        entered, execution_closed, backend_closed = asyncio.Event(), asyncio.Event(), asyncio.Event()

        class PausedRunner:
            async def execute(self, job):
                entered.set()
                try:
                    await asyncio.Event().wait()
                finally:
                    execution_closed.set()

        @asynccontextmanager
        async def factory():
            try:
                yield PausedRunner()
            finally:
                backend_closed.set()

        self.settings.worker_concurrency = 1
        first = await self.create()
        second = await self.create()
        stop = asyncio.Event()
        worker = Worker(self.store, factory, self.settings)
        service = asyncio.create_task(serve_until_stopped(worker, self.store, self.saver, stop))
        try:
            await asyncio.wait_for(entered.wait(), timeout=5)
            stop.set()
            await asyncio.wait_for(service, timeout=5)
        finally:
            service.cancel()
            await asyncio.gather(service, return_exceptions=True)
        self.assertTrue(execution_closed.is_set())
        self.assertTrue(backend_closed.is_set())
        running = await self.store.get(first.job_id)
        pending = await self.store.get(second.job_id)
        self.assertEqual(running.status, JobStatus.RUNNING)
        self.assertIsNone(running.error)
        self.assertEqual(pending.status, JobStatus.PENDING)
        self.assertEqual(pending.attempts, 0)
        self.assertEqual((await self.redis.xpending(self.store.stream, self.store.group))["pending"], 1)
        self.assertEqual(await self.redis.xlen(self.store.stream), 2)
        # Simula el vencimiento del lease sin esperar su TTL real
        await self.redis.delete(self.store.lease_key(first.job_id))
        _, messages = await self.store.reclaim("restarted", min_idle_ms=0)
        await self.worker.process(messages[0], "restarted")
        self.assertEqual((await self.store.get(first.job_id)).status, JobStatus.DONE)
        self.assertEqual((await self.store.get(second.job_id)).status, JobStatus.PENDING)

    async def test_shutdown_during_analysis_keeps_checkpoint_for_next_worker(self):
        entered = asyncio.Event()

        class PausedBackend(MockBackend):
            async def ask(self, role, schema, prompt, context):
                if role == "analysis_plan":
                    entered.set()
                    await asyncio.Event().wait()
                return await super().ask(role, schema, prompt, context)

        @asynccontextmanager
        async def factory():
            graph = build_workflow(PausedBackend(), self.knowledge, self.repository, self.settings, self.saver)
            yield GraphRunner(graph, self.settings)

        self.settings.worker_concurrency = 1
        job = await self.create()
        stop = asyncio.Event()
        service = asyncio.create_task(serve_until_stopped(Worker(self.store, factory, self.settings), self.store, self.saver, stop))
        try:
            await asyncio.wait_for(entered.wait(), timeout=5)
            stop.set()
            await asyncio.wait_for(service, timeout=5)
        finally:
            service.cancel()
            await asyncio.gather(service, return_exceptions=True)
        self.assertEqual((await self.store.get(job.job_id)).status, JobStatus.RUNNING)
        await self.redis.delete(self.store.lease_key(job.job_id))
        _, messages = await self.store.reclaim("restarted", min_idle_ms=0)
        await self.worker.process(messages[0], "restarted")
        self.assertEqual((await self.store.get(job.job_id)).status, JobStatus.DONE)
        self.assertNotIn("research_plan", {call["role"] for call in self.backends[-1].calls})
