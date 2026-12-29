import asyncio
import json
from contextlib import asynccontextmanager
from typing import AsyncIterator, Protocol, TypeVar
from langchain_core.messages import HumanMessage, SystemMessage
from langchain_core.exceptions import OutputParserException
from langchain_core.runnables import RunnableLambda
from langchain_openai import ChatOpenAI
from pydantic import BaseModel, ValidationError
from orchestrator.core.settings import Settings
from orchestrator.agents.prompts import SAFETY

Result = TypeVar("Result", bound=BaseModel)

class Backend(Protocol):
    # Define la llamada que deben ofrecer tanto OpenAI como el mock
    async def ask(self, role: str, schema: type[Result], prompt: str, context: dict) -> Result: ...

class OpenAIBackend:
    """Llama a OpenAI con el prompt y el esquema de cada rol"""

    # Guarda el modelo para usarlo con los distintos roles
    def __init__(self, model: ChatOpenAI):
        self.model = model

    # Pide una respuesta del rol y comprueba que cumpla su esquema
    async def ask(self, role: str, schema: type[Result], prompt: str, context: dict) -> Result:
        # La validación va dentro de la cadena para reintentar también las salidas vacías
        structured = (
            self.model.with_structured_output(schema, method="function_calling")
            | RunnableLambda(schema.model_validate)
        ).with_retry(
            retry_if_exception_type=(ValidationError, OutputParserException),
            stop_after_attempt=2,
            wait_exponential_jitter=False,
        )
        return await structured.ainvoke([
            SystemMessage(content=prompt + "\n" + SAFETY),
            HumanMessage(content=json.dumps(context, ensure_ascii=False, default=str)),
        ], config={"run_name": role})

# Crea el modo elegido y cierra los clientes al terminar
@asynccontextmanager
async def open_backend(settings: Settings, *, mock: bool = False, refine: bool = False) -> AsyncIterator[Backend]:
    if mock:
        from orchestrator.services.mock_backend import MockBackend
        yield MockBackend(refine=refine)
        return
    model = ChatOpenAI(model=settings.openai_model, api_key=settings.require_api_key(),
                       temperature=0, timeout=settings.model_timeout, max_retries=settings.model_max_retries)
    try:
        yield OpenAIBackend(model)
    finally:
        try:
            await model.root_async_client.close()
        finally:
            await asyncio.to_thread(model.root_client.close)
