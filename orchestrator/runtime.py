import asyncio
from typing import cast
from langgraph.errors import GraphRecursionError
from openai import OpenAIError
from orchestrator.core.errors import ExecutionError
from orchestrator.core.settings import Settings
from orchestrator.core.state import State
from orchestrator.graph import build_graph, initial_state
from orchestrator.services.backend import Backend
from orchestrator.services.repository import KnowledgeStore, MarketRepository

DEMO_QUERY = "Investigá cómo se interpretan RSI14 y SMA20 y compará esos indicadores y la variación de precios de ALFA y BETA en el dataset ficticio. Incluí las fuentes y limitaciones."

# Carga los datos y ejecuta el grafo
async def run_query(query: str, settings: Settings, backend: Backend) -> tuple[State, str]:
    state = initial_state(query)
    store = KnowledgeStore(settings.knowledge_path)
    try:
        async with asyncio.timeout(settings.run_timeout):
            repository = await MarketRepository.load()
            await store.setup()
            graph = build_graph(backend, store, repository, settings)
            result = await graph.ainvoke(state, config={"recursion_limit": settings.recursion_limit})
            return cast(State, result), graph.get_graph().draw_mermaid()
    except TimeoutError as error:
        raise ExecutionError("Se alcanzó el tiempo máximo de ejecución.") from error
    except GraphRecursionError as error:
        raise ExecutionError("Se alcanzó el límite de pasos del grafo.") from error
    except OpenAIError as error:
        raise ExecutionError("No se pudo consultar OpenAI. Revisá conexión, credenciales y disponibilidad de la API.") from error

# Prepara el resultado y los aportes de cada agente para guardarlos en JSON
def trace_payload(state: State, mode: str, diagram: str) -> dict:
    return {"mode": mode, "notice": "Modelo simulado; no demuestra decisiones de un LLM real." if mode == "mock" else "Modelo real",
            "request": state["request"], "task_completed": state["task_completed"],
            "response": state["messages"][-1].content, "feedback": state["feedback"],
            "supervisor_steps": state["supervisor_steps"],
            "contributions": [item.model_dump(mode="json") for item in state["contributions"]],
            "research": state["research"].model_dump(mode="json") if state["research"] else None,
            "analysis": state["analysis"].model_dump(mode="json") if state["analysis"] else None,
            "validation": state["validation"].model_dump(mode="json") if state["validation"] else None,
            "final": state["final"].model_dump(mode="json") if state["final"] else None,
            "diagram": diagram}
