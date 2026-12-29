import secrets
from contextlib import asynccontextmanager
from uuid import UUID
from fastapi import Depends, FastAPI, Header, HTTPException, Request
from fastapi.responses import JSONResponse
from fastapi.security import APIKeyHeader
from redis.asyncio import Redis
from redis.exceptions import RedisError
from app.errors import JobConflict, JobNotFound, QueueFull, StoredDataError
from app.jobs import JobStore
from app.schemas import ApprovalDecision, TaskAccepted, TaskRequest, TaskView
from app.settings import Settings, load_settings

access_header = APIKeyHeader(name="X-API-Key", auto_error=False)

# Comprueba la credencial sin permitir que el cliente elija la identidad del aprobador
async def require_access(request: Request, value: str | None = Depends(access_header)) -> str:
    expected = request.app.state.settings.api_access_key.get_secret_value()
    if value is None or not secrets.compare_digest(value.encode(), expected.encode()):
        raise HTTPException(status_code=401, detail="Credencial de acceso inválida.")
    return "api-key"

# Crea la aplicación; las conexiones se abren y cierran durante su ciclo de vida
def create_app(settings: Settings | None = None, store: JobStore | None = None) -> FastAPI:
    @asynccontextmanager
    async def lifespan(application: FastAPI):
        selected = settings if settings is not None else load_settings()
        client = None
        try:
            if store is None:
                client = Redis.from_url(selected.redis_url.get_secret_value(), decode_responses=True,
                                        socket_connect_timeout=3, socket_timeout=5)
                selected_store = JobStore(client, selected)
            else:
                selected_store = store
            await selected_store.setup()
            application.state.settings = selected
            application.state.jobs = selected_store
            yield
        finally:
            if client is not None:
                await client.aclose()

    application = FastAPI(title="API multiagente", version="0.1.0", lifespan=lifespan)

    # Los errores de infraestructura se comunican sin mostrar URLs ni credenciales
    @application.exception_handler(RedisError)
    @application.exception_handler(StoredDataError)
    async def unavailable(request: Request, error: Exception):
        return JSONResponse(status_code=503, content={"detail": "El almacenamiento no está disponible."})

    @application.exception_handler(JobNotFound)
    async def not_found(request: Request, error: JobNotFound):
        return JSONResponse(status_code=404, content={"detail": "No existe el trabajo solicitado."})

    @application.exception_handler(JobConflict)
    async def conflict(request: Request, error: JobConflict):
        return JSONResponse(status_code=409, content={"detail": str(error)})

    @application.exception_handler(QueueFull)
    async def queue_full(request: Request, error: QueueFull):
        return JSONResponse(status_code=503, content={"detail": str(error)})

    # Solo valida y encola; el worker ejecutará el trabajo fuera de la petición
    @application.post("/tasks", response_model=TaskAccepted, status_code=202, dependencies=[Depends(require_access)])
    async def create_task(body: TaskRequest, request: Request,
                          idempotency_key: str | None = Header(default=None, alias="Idempotency-Key")):
        try:
            job, replayed = await request.app.state.jobs.create(body, idempotency_key)
        except ValueError as error:
            raise HTTPException(status_code=422, detail=str(error)) from error
        return TaskAccepted(job_id=job.job_id, status=job.status, status_url=f"/tasks/{job.job_id}",
                            requires_approval=job.requires_approval, replayed=replayed)

    # Devuelve el estado persistido; no consulta al modelo
    @application.get("/tasks/{job_id}", response_model=TaskView, dependencies=[Depends(require_access)])
    async def get_task(job_id: UUID, request: Request):
        job = await request.app.state.jobs.get(job_id)
        return TaskView.model_validate(job.model_dump(), extra="ignore")

    # Aprobar y rechazar producen una continuación que procesará el worker
    @application.post("/tasks/{job_id}/approve", response_model=TaskAccepted, status_code=202)
    async def approve_task(job_id: UUID, body: ApprovalDecision, request: Request,
                           actor: str = Depends(require_access)):
        job = await request.app.state.jobs.approve(job_id, body, actor)
        return TaskAccepted(job_id=job.job_id, status=job.status, status_url=f"/tasks/{job.job_id}",
                            requires_approval=job.requires_approval)

    @application.get("/health")
    async def health():
        return {"status": "ok"}

    @application.get("/ready")
    async def ready(request: Request):
        await request.app.state.jobs.redis.ping()
        return {"status": "ready"}

    return application

app = create_app()
