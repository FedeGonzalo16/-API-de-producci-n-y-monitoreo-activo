import os
import unittest
from contextlib import asynccontextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from langgraph.checkpoint.redis.aio import AsyncRedisSaver
from redis.asyncio import Redis
from redis.exceptions import ResponseError

from app.checkpoints import CheckpointSerializer
from app.graph import GraphRunner, build_workflow
from app.jobs import JobStore
from app.schemas import ApprovalDecision, JobStatus, TaskRequest
from app.settings import Settings
from app.worker import Worker
from orchestrator.runtime import DEMO_QUERY
from orchestrator.services.mock_backend import MockBackend
from orchestrator.services.repository import KnowledgeStore, MarketRepository


@unittest.skipUnless(os.getenv("RUN_REDIS_INTEGRATION") == "1", "Requiere Redis real y RUN_REDIS_INTEGRATION=1")
class RedisIntegrationTests(unittest.IsolatedAsyncioTestCase):
    # Reabre el saver y el worker para comprobar la persistencia fuera de sus objetos
    async def test_real_checkpoint_survives_reconnection_and_approval(self):
        namespace = "integration_" + uuid4().hex[:20]
        url = os.getenv("TEST_REDIS_URL", "redis://localhost:6379/0")
        client = Redis.from_url(url, decode_responses=True, socket_connect_timeout=3, socket_timeout=5)
        try:
            with TemporaryDirectory() as directory:
                settings = Settings(api_access_key="clave-local-para-pruebas", redis_namespace=namespace,
                    knowledge_db=Path(directory) / "knowledge.sqlite", reports_dir=Path(directory) / "reports")
                store = JobStore(client, settings)
                await store.setup()
                knowledge = KnowledgeStore(settings.knowledge_path)
                await knowledge.setup()
                repository = await MarketRepository.load()
                job, _ = await store.create(TaskRequest(query=DEMO_QUERY, export_report=True))
                for attempt in range(2):
                    async with AsyncRedisSaver.from_conn_string(url,
                            checkpoint_prefix=f"{namespace}_checkpoint", checkpoint_write_prefix=f"{namespace}_writes") as saver:
                        saver.serde = CheckpointSerializer()
                        await saver.asetup()

                        @asynccontextmanager
                        async def factory():
                            yield GraphRunner(build_workflow(MockBackend(), knowledge, repository, settings, saver), settings)

                        message = (await store.read("integration", block_ms=1000))[0]
                        await Worker(store, factory, settings).process(message, "integration")
                        saved = await store.get(job.job_id)
                        if attempt == 0:
                            self.assertEqual(saved.status, JobStatus.WAITING_APPROVAL)
                            await store.approve(job.job_id, ApprovalDecision(
                                interrupt_id=saved.approval_request.interrupt_id, approved=True), "integration-test")
                        else:
                            self.assertEqual(saved.status, JobStatus.DONE)
                            self.assertEqual(saved.result["calculations"]["metrics"][0]["rsi"], "71.87")
                            await saver.adelete_thread(str(job.job_id))
        finally:
            # Cada corrida usa su propio prefijo; nunca vacía la base compartida
            for name in (f"{namespace}_checkpoint", f"{namespace}_writes"):
                try:
                    await client.execute_command("FT.DROPINDEX", name)
                except ResponseError as error:
                    if "unknown index" not in str(error).lower() and "no such index" not in str(error).lower():
                        raise
            keys = [key async for key in client.scan_iter(match=f"{namespace}*")]
            if keys:
                await client.delete(*keys)
            await client.aclose()
