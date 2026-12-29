import asyncio
import unittest
from contextlib import asynccontextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

import fakeredis.aioredis
from langgraph.checkpoint.memory import InMemorySaver
from openinference.instrumentation import TraceConfig
from openinference.instrumentation.langchain import LangChainInstrumentor
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import Status, StatusCode

from app.checkpoints import CheckpointSerializer
from app.graph import GraphRunner, build_workflow
from app.jobs import JobStore
from app.observability import ObservedBackend, SafeExporter, Telemetry
from app.schemas import ApprovalDecision, TaskRequest
from app.settings import Settings
from app.worker import Worker
from orchestrator.runtime import DEMO_QUERY
from orchestrator.services.mock_backend import MockBackend
from orchestrator.services.repository import KnowledgeStore, MarketRepository


class ExporterTests(unittest.TestCase):
    def test_secrets_are_removed_but_token_metadata_is_preserved(self):
        memory = InMemorySpanExporter()
        provider = TracerProvider(resource=Resource({"openinference.project.name": "test", "secret": "PRIVATE_RESOURCE"}))
        provider.add_span_processor(SimpleSpanProcessor(SafeExporter(memory)))
        with provider.get_tracer(__name__).start_as_current_span("test", attributes={
            "mode": "mock", "llm.model_name": "test-model", "llm.token_count.prompt": 21,
            "llm.token_count.completion": 8, "input.value": "PRIVATE_INPUT", "authorization": "PRIVATE_KEY"}) as span:
            span.set_status(Status(StatusCode.ERROR, "PRIVATE_STATUS"))
            span.add_event("exception", {"exception.type": "ValueError", "exception.message": "PRIVATE_ERROR",
                                         "exception.stacktrace": "PRIVATE_STACK"})
        clean = memory.get_finished_spans()[0]
        self.assertEqual(clean.attributes["llm.token_count.prompt"], 21)
        self.assertEqual(clean.attributes["llm.token_count.completion"], 8)
        self.assertNotIn("PRIVATE", clean.to_json())
        self.assertEqual(clean.status.status_code, StatusCode.ERROR)
        provider.shutdown()


class TelemetryTests(unittest.IsolatedAsyncioTestCase):
    async def test_graph_roles_and_approval_resume_have_correlated_traces(self):
        with TemporaryDirectory() as temporary:
            settings = Settings(api_access_key="clave-local-para-pruebas", knowledge_db=Path(temporary)/"knowledge.sqlite",
                                reports_dir=Path(temporary)/"reports")
            memory = InMemorySpanExporter()
            provider = TracerProvider()
            provider.add_span_processor(SimpleSpanProcessor(SafeExporter(memory)))
            instrumentor = LangChainInstrumentor()
            instrumentor.instrument(tracer_provider=provider, config=TraceConfig(hide_inputs=True, hide_outputs=True))
            telemetry = Telemetry(provider.get_tracer(__name__), provider, instrumentor)
            redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
            try:
                store = JobStore(redis, settings)
                await store.setup()
                knowledge = KnowledgeStore(settings.knowledge_path)
                await knowledge.setup()
                repository = await MarketRepository.load()
                saver = InMemorySaver(serde=CheckpointSerializer())
                @asynccontextmanager
                async def factory():
                    backend = ObservedBackend(MockBackend(), telemetry, mock_mode=True)
                    yield GraphRunner(build_workflow(backend, knowledge, repository, settings, saver), settings)
                worker = Worker(store, factory, settings, telemetry)
                job, _ = await store.create(TaskRequest(query=DEMO_QUERY, export_report=True, batch_id="trace-test"))
                first = (await store.read("test"))[0]
                await worker.process(first, "test")
                paused = await store.get(job.job_id)
                self.assertTrue(paused.trace_context["traceparent"])
                await store.approve(job.job_id, ApprovalDecision(interrupt_id=paused.approval_request.interrupt_id, approved=True), "api-key")
                await worker.process((await store.read("test"))[0], "test")
                spans = memory.get_finished_spans()
                roots = [span for span in spans if span.name == "job.execute"]
                self.assertEqual(len(roots), 2)
                self.assertEqual([span.attributes["job.status"] for span in roots], ["WAITING_APPROVAL", "DONE"])
                self.assertEqual(roots[1].links[0].context.trace_id, roots[0].context.trace_id)
                self.assertTrue(all(span.attributes["batch_id"] == "trace-test" for span in roots))
                names = {span.name for span in spans}
                self.assertIn("agent.supervisor", names)
                self.assertIn("agent.analysis_plan", names)
                self.assertIn("researcher", names)
                self.assertIn("synthesis", names)
                self.assertFalse(any("llm.token_count.prompt" in span.attributes for span in spans))
                self.assertEqual(len([span for span in spans if span.name.startswith("agent.")]), 10)
            finally:
                await redis.aclose()
                await telemetry.close()

    async def test_sdk_token_counts_reach_exporter_without_prompts_or_credentials(self):
        import httpx2
        from langchain_openai import ChatOpenAI
        from langsmith import tracing_context
        from app.observability import ObservedBackend
        from orchestrator.services.backend import OpenAIBackend
        from orchestrator.core.schemas import RouteDecision
        memory = InMemorySpanExporter()
        provider = TracerProvider()
        provider.add_span_processor(SimpleSpanProcessor(SafeExporter(memory)))
        instrumentor = LangChainInstrumentor()
        instrumentor.instrument(tracer_provider=provider, config=TraceConfig(hide_inputs=True, hide_outputs=True,
            hide_llm_invocation_parameters=True, hide_llm_tools=True, hide_prompts=True))
        telemetry = Telemetry(provider.get_tracer(__name__), provider, instrumentor)
        def respond(request):
            import json
            data = json.loads(request.content)
            name = data["tools"][0]["function"]["name"]
            return httpx2.Response(200, json={"id": "mock-completion", "object": "chat.completion", "created": 0,
                "model": data["model"], "choices": [{"index": 0, "finish_reason": "tool_calls", "message": {
                    "role": "assistant", "content": None, "tool_calls": [{"id": "mock-call", "type": "function",
                        "function": {"name": name, "arguments": json.dumps({"next_agent": "researcher", "instruction": "Buscar referencias"})}}]}}],
                "usage": {"prompt_tokens": 15, "completion_tokens": 7, "total_tokens": 22}})
        try:
            async with httpx2.AsyncClient(transport=httpx2.MockTransport(respond)) as client:
                model = ChatOpenAI(model="gpt-4o-mini", api_key="PRIVATE_API_KEY_FOR_TEST", http_async_client=client)
                try:
                    backend = ObservedBackend(OpenAIBackend(model), telemetry, mock_mode=True)
                    with tracing_context(enabled=False):
                        result = await backend.ask("supervisor", RouteDecision, "PRIVATE_PROMPT", {"private": "PRIVATE_CONTEXT"})
                    self.assertEqual(result.next_agent, "researcher")
                finally:
                    await model.root_async_client.close()
                    model.root_client.close()
            spans = memory.get_finished_spans()
            llm = [span for span in spans if span.attributes.get("openinference.span.kind") == "LLM"]
            self.assertEqual(len(llm), 1)
            self.assertEqual(llm[0].attributes["llm.token_count.prompt"], 15)
            self.assertEqual(llm[0].attributes["llm.token_count.completion"], 7)
            self.assertEqual(llm[0].attributes["llm.model_name"], "gpt-4o-mini")
            self.assertFalse(any("PRIVATE" in span.to_json() for span in spans))
        finally:
            await telemetry.close()
