import asyncio
from contextlib import contextmanager
from functools import wraps
from langsmith import tracing_context
from openinference.instrumentation import TraceConfig
from openinference.instrumentation.langchain import LangChainInstrumentor
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import Event, ReadableSpan, TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor, SpanExporter
from opentelemetry.trace import Link, Status, StatusCode
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from app.schemas import JobRecord
from app.settings import Settings

PROMPT_VERSION = "m7-v1"
SAFE_ATTRIBUTES = {
    "openinference.span.kind", "llm.model_name", "llm.provider", "llm.system",
    "gen_ai.request.model", "gen_ai.response.model", "gen_ai.system",
    "job_id", "thread_id", "batch_id", "mode", "generation", "job.status",
    "prompt.version", "error.type", "exception.type", "worker.recoverable",
}

# Conserva metadatos útiles para latencia y costo; descarta entradas, respuestas y credenciales
def safe_attributes(attributes):
    return {key: value for key, value in (attributes or {}).items()
            if key in SAFE_ATTRIBUTES or key.startswith(("llm.token_count.", "llm.cost.", "gen_ai.usage."))}

class SafeExporter(SpanExporter):
    def __init__(self, exporter: SpanExporter):
        self.exporter = exporter

    # También limpia los errores que pueda registrar la instrumentación automática
    def export(self, spans):
        clean = []
        for span in spans:
            resource = Resource({key: value for key, value in span.resource.attributes.items()
                                 if key in {"service.name", "service.version", "openinference.project.name"}
                                 or key.startswith("telemetry.sdk.")})
            events = [Event("exception", safe_attributes(event.attributes), event.timestamp)
                      for event in span.events if event.name == "exception"]
            links = [Link(link.context, attributes=safe_attributes(link.attributes)) for link in span.links]
            clean.append(ReadableSpan(name=span.name, context=span.context, parent=span.parent,
                resource=resource, attributes=safe_attributes(span.attributes), events=events, links=links,
                kind=span.kind, status=Status(span.status.status_code), start_time=span.start_time,
                end_time=span.end_time, instrumentation_scope=span.instrumentation_scope))
        return self.exporter.export(clean)

    def shutdown(self):
        self.exporter.shutdown()

    def force_flush(self, timeout_millis=30000):
        return self.exporter.force_flush(timeout_millis)

class Telemetry:
    def __init__(self, tracer, provider=None, instrumentor=None):
        self.tracer = tracer
        self.provider = provider
        self.instrumentor = instrumentor

    # El código de pruebas puede omitir telemetría sin conectarse a Phoenix
    @classmethod
    def disabled(cls):
        return cls(trace.NoOpTracer())

    # Cada intento tiene su duración propia y enlaza la ejecución previa, si existe
    @contextmanager
    def job_span(self, job: JobRecord, mock_mode: bool):
        links = []
        if job.trace_context:
            previous = trace.get_current_span(TraceContextTextMapPropagator().extract(job.trace_context)).get_span_context()
            if previous.is_valid:
                links.append(Link(previous))
        attributes = {"openinference.span.kind": "AGENT", "job_id": str(job.job_id),
                      "thread_id": str(job.job_id), "batch_id": job.request.batch_id or "",
                      "mode": "mock" if mock_mode else "real", "generation": job.generation,
                      "prompt.version": PROMPT_VERSION}
        with self.tracer.start_as_current_span("job.execute", attributes=attributes, links=links,
                record_exception=False, set_status_on_exception=False) as span:
            with tracing_context(enabled=False):
                yield span

    # Guarda únicamente el identificador de contexto, nunca cabeceras de acceso
    def carrier(self):
        carrier = {}
        TraceContextTextMapPropagator().inject(carrier)
        return {key: value for key, value in carrier.items() if key == "traceparent"}

    async def close(self):
        if self.instrumentor is not None:
            self.instrumentor.uninstrument()
        if self.provider is not None:
            await asyncio.to_thread(self.provider.force_flush, timeout_millis=10000)
            await asyncio.to_thread(self.provider.shutdown)

# Decora las llamadas por rol sin etiquetar como LLM un mock que no usa tokens
def trace_role(function):
    @wraps(function)
    async def wrapped(self, role, *args, **kwargs):
        with self.telemetry.tracer.start_as_current_span(f"agent.{role}", attributes={
            "openinference.span.kind": "AGENT", "mode": "mock" if self.mock_mode else "real",
            "prompt.version": PROMPT_VERSION}, record_exception=False, set_status_on_exception=False) as span:
            try:
                return await function(self, role, *args, **kwargs)
            except Exception as error:
                span.set_status(Status(StatusCode.ERROR))
                span.set_attribute("error.type", type(error).__name__)
                raise
    return wrapped

class ObservedBackend:
    def __init__(self, backend, telemetry: Telemetry, mock_mode: bool):
        self.backend = backend
        self.telemetry = telemetry
        self.mock_mode = mock_mode

    @trace_role
    async def ask(self, role, schema, prompt, context):
        return await self.backend.ask(role, schema, prompt, context)

# Activa la instrumentación una vez por proceso y exporta en batch por OTLP HTTP
def configure_observability(settings: Settings) -> Telemetry:
    if not settings.observability_enabled:
        return Telemetry.disabled()
    instrumentor = LangChainInstrumentor()
    if instrumentor.is_instrumented_by_opentelemetry:
        raise RuntimeError("La instrumentación ya está activa en este proceso.")
    provider = TracerProvider(resource=Resource({"service.name": "multiagent-worker",
        "service.version": PROMPT_VERSION, "openinference.project.name": settings.phoenix_project_name}))
    exporter = OTLPSpanExporter(endpoint=settings.phoenix_collector_endpoint, timeout=5, headers={})
    provider.add_span_processor(BatchSpanProcessor(SafeExporter(exporter)))
    try:
        instrumentor.instrument(tracer_provider=provider,
            config=TraceConfig(hide_inputs=True, hide_outputs=True, hide_llm_invocation_parameters=True,
                               hide_llm_tools=True, hide_prompts=True))
    except Exception:
        provider.shutdown()
        raise
    return Telemetry(provider.get_tracer(__name__), provider, instrumentor)
