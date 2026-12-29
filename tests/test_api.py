import asyncio
import unittest
from uuid import uuid4
from unittest.mock import AsyncMock, patch

import fakeredis.aioredis
import httpx
from redis.exceptions import ConnectionError

from app.jobs import JobStore
from app.main import create_app
from app.schemas import ApprovalRequest, JobError, JobStatus, TaskRequest
from app.settings import Settings


class APITests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.settings = Settings(api_access_key="clave-local-para-pruebas")
        self.redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
        self.store = JobStore(self.redis, self.settings)
        self.app = create_app(self.settings, self.store)
        self.lifespan = self.app.router.lifespan_context(self.app)
        await self.lifespan.__aenter__()
        self.client = httpx.AsyncClient(transport=httpx.ASGITransport(app=self.app), base_url="http://test",
                                      headers={"X-API-Key": self.settings.api_access_key.get_secret_value()})

    async def asyncTearDown(self):
        await self.client.aclose()
        await self.lifespan.__aexit__(None, None, None)
        await self.redis.aclose()

    async def test_five_concurrent_requests_are_queued_without_executing_model(self):
        responses = await asyncio.gather(*(self.client.post("/tasks", json={"query": f"Consulta {i}"}) for i in range(5)))
        self.assertTrue(all(response.status_code == 202 for response in responses))
        self.assertEqual(len({response.json()["job_id"] for response in responses}), 5)
        self.assertTrue(all(response.json()["status"] == "PENDING" for response in responses))
        self.assertEqual(await self.redis.xlen(self.store.stream), 5)
        self.assertEqual((await self.client.get("/ready")).status_code, 200)

    async def test_task_polling_and_idempotent_creation(self):
        first = await self.client.post("/tasks", json={"query": "ALFA"}, headers={"Idempotency-Key": "request-1"})
        second = await self.client.post("/tasks", json={"query": "ALFA"}, headers={"Idempotency-Key": "request-1"})
        self.assertEqual(first.json()["job_id"], second.json()["job_id"])
        self.assertTrue(second.json()["replayed"])
        status = await self.client.get(first.json()["status_url"])
        self.assertEqual(status.status_code, 200)
        self.assertEqual(status.json()["status"], "PENDING")
        self.assertNotIn("idempotency_key", status.json())

    async def test_job_is_shared_between_store_instances(self):
        response = await self.client.post("/tasks", json={"query": "ALFA"})
        from uuid import UUID
        second = JobStore(self.redis, self.settings)
        job = await second.get(UUID(response.json()["job_id"]))
        self.assertEqual(job.request.query, "ALFA")

    async def test_approval_route_resumes_and_prevents_duplicates(self):
        job, _ = await self.store.create(TaskRequest(query="ALFA", export_report=True))
        _, token = await self.store.start(job.job_id, "test-worker")
        await self.store.update_running(job.job_id, token, status=JobStatus.WAITING_APPROVAL,
                                       approval_request=ApprovalRequest(interrupt_id="one", reason="Exportar"))
        body = {"interrupt_id": "one", "approved": True}
        path = f"/tasks/{job.job_id}/approve"
        self.assertEqual((await self.client.post(path, json=body)).status_code, 202)
        self.assertEqual((await self.client.post(path, json=body)).status_code, 409)

    async def test_failure_state_is_visible_to_polling(self):
        job, _ = await self.store.create(TaskRequest(query="ALFA"))
        _, token = await self.store.start(job.job_id, "test-worker")
        await self.store.update_running(job.job_id, token, status=JobStatus.FAILED,
                                       error=JobError(code="execution_failed", message="No se pudo completar la tarea."))
        response = await self.client.get(f"/tasks/{job.job_id}")
        self.assertEqual(response.json()["status"], "FAILED")
        self.assertEqual(response.json()["error"]["code"], "execution_failed")

    async def test_unauthorized_calls_are_rejected_before_enqueue(self):
        for headers in ({"X-API-Key": "wrong"}, {"X-API-Key": ""}):
            response = await self.client.post("/tasks", json={"query": "ALFA"}, headers=headers)
            self.assertEqual(response.status_code, 401)
        self.assertEqual(await self.redis.xlen(self.store.stream), 0)

    async def test_invalid_inputs_and_unknown_jobs(self):
        self.assertEqual((await self.client.post("/tasks", json={"query": " "})).status_code, 422)
        self.assertEqual((await self.client.post("/tasks", json={"query": "ALFA", "mock_mode": True})).status_code, 422)
        self.assertEqual((await self.client.get(f"/tasks/{uuid4()}")).status_code, 404)
        self.assertEqual((await self.client.get("/tasks/not-a-uuid")).status_code, 422)

    async def test_redis_unavailable_returns_safe_503(self):
        with patch.object(self.redis, "get", new=AsyncMock(side_effect=ConnectionError("DETALLE_PRIVADO"))):
            response = await self.client.get(f"/tasks/{uuid4()}")
        self.assertEqual(response.status_code, 503)
        self.assertNotIn("DETALLE_PRIVADO", response.text)
