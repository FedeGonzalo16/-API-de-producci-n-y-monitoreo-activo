from functools import partial
from typing import Literal
from langchain_core.exceptions import OutputParserException
from langchain_core.messages import AIMessage, HumanMessage
from langgraph.checkpoint.base import BaseCheckpointSaver
from langgraph.graph import END, START, StateGraph
from langgraph.graph.state import CompiledStateGraph
from pydantic import ValidationError
from orchestrator.agents.analyst_agent import run_analyst_agent
from orchestrator.agents.research_agent import run_research_agent
from orchestrator.agents.validation import approval_is_current, run_validation
from orchestrator.services.backend import Backend
from orchestrator.core.settings import Settings
from orchestrator.core.errors import ToolQueryError
from orchestrator.agents.prompts import SUPERVISOR, SYNTHESIS
from orchestrator.services.repository import KnowledgeStore, MarketRepository
from orchestrator.core.schemas import Contribution, FinalNarrative, RouteDecision
from orchestrator.core.state import State

# Crea un estado nuevo para cada solicitud
def initial_state(query: str) -> State:
    if not isinstance(query, str) or not query.strip() or len(query) > 4000:
        raise ValueError("La solicitud debe tener entre 1 y 4000 caracteres.")
    return State(messages=[HumanMessage(content=query.strip())], request=query.strip(), next_agent="supervisor", instruction="",
                 supervisor_steps=0, research_runs=0, analysis_runs=0, research=None,
                 analysis=None, validation=None, final=None, feedback="", task_completed=False,
                 contributions=[])

# Envía el flujo al nodo elegido por el supervisor
def route_supervisor(state: State) -> Literal["supervisor", "researcher", "analyst", "validation", "synthesis", "stop"]:
    return state["next_agent"]

# Termina si la respuesta está lista o vuelve al supervisor para corregirla
def route_synthesis(state: State) -> Literal["supervisor", "__end__"]:
    return "__end__" if state["task_completed"] else "supervisor"

# Arma las conexiones entre el supervisor y los demás nodos
def build_graph(backend: Backend, store: KnowledgeStore, repository: MarketRepository, settings: Settings, checkpointer: BaseCheckpointSaver | bool | None = None) -> CompiledStateGraph:
    # Revisa los aportes y pide al modelo que elija el siguiente paso
    async def supervisor(state: State) -> dict:
        step = state["supervisor_steps"] + 1
        if step > settings.max_supervisor_steps:
            return {"next_agent": "stop", "feedback": "Se alcanzó el límite de decisiones del supervisor."}
        # El supervisor recibe resúmenes y revisiones, no todo el historial de cada agente
        context = {
            "request": state["request"], "feedback": state["feedback"],
            "available_dataset": repository.dataset.dataset_id,
            "available_symbols": [series.symbol for series in repository.dataset.series],
            "supported_periods": {"rsi": [2, 20], "sma": [2, 20]},
            "research": state["research"].note.model_dump(mode="json") if state["research"] else None,
            "analysis": state["analysis"].note.model_dump(mode="json") if state["analysis"] else None,
            "analysis_stale": bool(state["research"] and state["analysis"] and
                                   state["analysis"].research_revision != state["research"].revision),
            "validation": state["validation"].model_dump(mode="json") if state["validation"] else None,
            "approval_current": approval_is_current(state),
            "budget": {"supervisor_steps": step, "max_supervisor_steps": settings.max_supervisor_steps,
                       "research_runs": state["research_runs"], "analysis_runs": state["analysis_runs"],
                       "max_agent_runs": settings.max_agent_runs},
        }
        try:
            decision = await backend.ask("supervisor", RouteDecision, SUPERVISOR, context)
        except (ValidationError, OutputParserException):
            message = "El supervisor devolvió una respuesta con formato inválido."
            return {
                "supervisor_steps": step,
                "next_agent": "supervisor",
                "feedback": message,
                "contributions": [Contribution(
                    agent="supervisor", revision=step, status="error", summary=message,
                    details={"next_agent": "supervisor"},
                )],
            }
        target = decision.next_agent
        issue = ""
        if target == "analyst" and state["research"] is None:
            issue = "El analista necesita una investigación previa."
        elif target == "validation" and (state["research"] is None or state["analysis"] is None):
            issue = "Faltan aportes de uno o ambos especialistas."
        elif target == "synthesis" and not approval_is_current(state):
            issue = "La síntesis requiere una validación aprobada de las revisiones vigentes."
        exhausted = ((target == "researcher" and state["research_runs"] >= settings.max_agent_runs)
                     or (target == "analyst" and state["analysis_runs"] >= settings.max_agent_runs))
        if exhausted:
            target = "stop"
            issue = "Se alcanzó el límite de revisiones del especialista solicitado."
        next_agent = "supervisor" if issue and not exhausted else target
        feedback = issue or state["feedback"]
        if target == "stop" and not exhausted:
            feedback = decision.instruction
        return {
            "supervisor_steps": step, "next_agent": next_agent,
            "instruction": decision.instruction, "feedback": feedback,
            "contributions": [Contribution(agent="supervisor", revision=step,
                status="rejected" if issue else "ok", summary=issue or decision.instruction,
                details={"requested_agent": decision.next_agent,
                         "next_agent": next_agent})],
        }

    # Ejecuta el especialista y registra los fallos esperados
    async def specialist(state: State, name: str) -> dict:
        counter = "research_runs" if name == "researcher" else "analysis_runs"
        try:
            if name == "researcher":
                return await run_research_agent(state, backend, store)
            return await run_analyst_agent(state, backend, repository)
        except (ToolQueryError, ValidationError, OutputParserException) as error:
            message = str(error) if isinstance(error, ToolQueryError) else "El especialista devolvió un formato inválido."
            return {counter: state[counter] + 1, "feedback": message,
                    "contributions": [Contribution(agent=name, revision=state[counter] + 1,
                        status="error", summary=message)]}

    # Valida los aportes y devuelve el control si falla el formato
    async def validation(state: State) -> dict:
        try:
            return await run_validation(state, backend, repository)
        except (ToolQueryError, ValidationError, OutputParserException):
            message = "No se pudo leer el resultado de la validación."
            return {
                "feedback": message,
                "validation": None,
                "contributions": [Contribution(
                    agent="validation", revision=state["supervisor_steps"],
                    status="error", summary=message,
                )],
            }

    # Redacta la respuesta con los aportes que tienen aprobación vigente
    async def synthesis(state: State) -> dict:
        if not approval_is_current(state):
            return {"feedback": "La aprobación quedó desactualizada.", "task_completed": False}
        research, analysis = state["research"], state["analysis"]
        try:
            final = await backend.ask("synthesis", FinalNarrative, SYNTHESIS, {
                "request": state["request"], "research": research.model_dump(mode="json"),
                "analysis": analysis.model_dump(mode="json"),
            })
            allowed = {source.source_id for source in research.sources} | {"prices.json"}
            if not set(final.references) <= allowed or "prices.json" not in final.references:
                raise ToolQueryError("La síntesis debe citar el dataset y fuentes recuperadas.")
        except (ToolQueryError, ValidationError, OutputParserException):
            message = "La respuesta final tiene un problema de formato o de fuentes."
            return {
                "feedback": message,
                "task_completed": False,
                "contributions": [Contribution(
                    agent="synthesis", revision=state["supervisor_steps"],
                    status="error", summary=message,
                )],
            }
        return {"final": final, "task_completed": True, "feedback": "", "messages": [AIMessage(content=final.answer)],
                "contributions": [Contribution(agent="synthesis", revision=state["supervisor_steps"],
                    status="ok", summary=final.answer, references=final.references)]}

    # Devuelve el motivo por el que la solicitud quedó incompleta
    async def stop(state: State) -> dict:
        reason = state["feedback"] or state["instruction"] or "Falta información para completar la tarea."
        return {"task_completed": False, "messages": [AIMessage(content="No se completó la solicitud. " + reason)]}

    builder = StateGraph(State)
    builder.add_node("supervisor", supervisor)
    builder.add_node("researcher", partial(specialist, name="researcher"))
    builder.add_node("analyst", partial(specialist, name="analyst"))
    builder.add_node("validation", validation)
    builder.add_node("synthesis", synthesis)
    builder.add_node("stop", stop)
    builder.add_edge(START, "supervisor")
    builder.add_conditional_edges("supervisor", route_supervisor)
    for name in ("researcher", "analyst", "validation"):
        builder.add_edge(name, "supervisor")
    builder.add_conditional_edges("synthesis", route_synthesis)
    builder.add_edge("stop", END)
    return builder.compile(checkpointer=checkpointer)
