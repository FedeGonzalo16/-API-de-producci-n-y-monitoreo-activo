import asyncio
import unittest
from contextlib import asynccontextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

import fakeredis.aioredis
import httpx
from langgraph.checkpoint.memory import InMemorySaver

from app.checkpoints import CheckpointSerializer
from app.graph import GraphRunner, build_workflow
from app.jobs import JobStore
from app.main import create_app
from app.schemas import JobStatus
from app.settings import Settings
from app.worker import Worker
from orchestrator.services.mock_backend import MockBackend
from orchestrator.services.repository import KnowledgeStore, MarketRepository
from scripts.load_test import nearest_rank_p95, run_load


class LoadTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.settings = Settings(api_access_key="clave-local-para-pruebas", knowledge_db=Path(self.temp.name)/"knowledge.sqlite",
                                 reports_dir=Path(self.temp.name)/"reports")
        self.redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
        self.store = JobStore(self.redis, self.settings)
        self.app = create_app(self.settings, self.store)
        self.lifespan = self.app.router.lifespan_context(self.app)
        await self.lifespan.__aenter__()
        self.client = httpx.AsyncClient(transport=httpx.ASGITransport(app=self.app), base_url="http://test",
                                       headers={"X-API-Key": self.settings.api_access_key.get_secret_value()})
        knowledge = KnowledgeStore(self.settings.knowledge_path)
        await knowledge.setup()
        repository = await MarketRepository.load()
        saver = InMemorySaver(serde=CheckpointSerializer())
        @asynccontextmanager
        async def factory():
            yield GraphRunner(build_workflow(MockBackend(), knowledge, repository, self.settings, saver), self.settings)
        self.worker = Worker(self.store, factory, self.settings)
        self.service = None

    async def asyncTearDown(self):
        if self.service:
            self.service.cancel()
            await asyncio.gather(self.service, return_exceptions=True)
        await self.client.aclose()
        await self.lifespan.__aexit__(None, None, None)
        await self.redis.aclose()

    async def test_script_completes_five_jobs_and_does_not_invent_dashboard_metrics(self):
        self.service = asyncio.create_task(self.worker.serve())
        report = await run_load(self.client, poll_interval=0.01, timeout=10)
        self.assertTrue(report["all_done"])
        self.assertEqual(report["completed_count"], 5)
        self.assertEqual(report["mode"], "mock")
        self.assertEqual(len({item["job_id"] for item in report["results"]}), 5)
        self.assertIsNone(report["dashboard_cost_per_execution"])
        self.assertIsNone(report["dashboard_p95_ms"])
        self.assertEqual(report["client_end_to_end_p95_ms"], max(item["end_to_end_ms"] for item in report["results"]))

    async def test_critical_jobs_stay_paused_without_explicit_permission(self):
        self.service = asyncio.create_task(self.worker.serve())
        report = await run_load(self.client, export_report=True, poll_interval=0.01, timeout=10)
        self.assertFalse(report["all_done"])
        self.assertTrue(all(item["status"] == "WAITING_APPROVAL" for item in report["results"]))
        self.assertTrue(all(item["error"] == "approval_required" for item in report["results"]))
        self.assertFalse(self.settings.reports_path.exists())

    async def test_explicit_approval_resumes_and_exports_only_those_five_jobs(self):
        self.service = asyncio.create_task(self.worker.serve())
        report = await run_load(self.client, export_report=True, approve_critical=True, poll_interval=0.01, timeout=10)
        self.assertTrue(report["all_done"])
        self.assertTrue(report["auto_approval_enabled"])
        self.assertEqual(len(list(self.settings.reports_path.glob("*.json"))), 5)

    async def test_client_timeout_does_not_mark_worker_job_failed(self):
        class Slow:
            async def execute(self, job):
                await asyncio.Event().wait()
        @asynccontextmanager
        async def factory():
            yield Slow()
        self.worker = Worker(self.store, factory, self.settings)
        self.service = asyncio.create_task(self.worker.serve())
        report = await run_load(self.client, poll_interval=0.005, timeout=0.08)
        self.assertFalse(report["all_done"])
        self.assertTrue(all(item["error"] == "polling_timeout" for item in report["results"]))
        self.assertIsNone(report["client_end_to_end_p95_ms"])
        for item in report["results"]:
            if item["job_id"]:
                from uuid import UUID
                job = await self.store.get(UUID(item["job_id"]))
                self.assertNotEqual(job.status, JobStatus.FAILED)


class PercentileTests(unittest.TestCase):
    def test_p95_uses_the_declared_nearest_rank_method(self):
        self.assertEqual(nearest_rank_p95([4, 1, 5, 2, 3]), 5)
        self.assertIsNone(nearest_rank_p95([]))
