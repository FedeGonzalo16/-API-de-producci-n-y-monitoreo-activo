from orchestrator.services.backend import Backend
from orchestrator.agents.common import use_tool
from orchestrator.core.errors import ToolQueryError
from orchestrator.agents.prompts import ANALYSIS_NOTE, ANALYSIS_PLAN
from orchestrator.services.repository import MarketRepository
from orchestrator.core.schemas import AnalysisReport, CalculationInput, CalculationResult, Contribution, SpecialistNote
from orchestrator.core.state import State
from orchestrator.agents.tools import analyst_tools

# Calcula los indicadores y los interpreta con las referencias recibidas
async def run_analyst_agent(state: State, backend: Backend, repository: MarketRepository) -> dict:
    research = state["research"]
    if research is None:
        raise ToolQueryError("El analista necesita primero una investigación válida.")
    revision = state["analysis_runs"] + 1
    context = {"request": state["request"], "instruction": state["instruction"], "feedback": state["feedback"],
               "research": research.note.model_dump(mode="json"), "available_symbols": [s.symbol for s in repository.dataset.series]}
    # El modelo elige los parámetros, pero los números los calcula Python
    plan = await backend.ask("analysis_plan", CalculationInput, ANALYSIS_PLAN, context)
    result, observation = await use_tool(analyst_tools(repository)[0], plan)
    calculations = CalculationResult.model_validate(result)
    note = await backend.ask("analysis_note", SpecialistNote, ANALYSIS_NOTE,
                             context | {"calculations": result})
    allowed = {source.source_id for source in research.sources} | {"prices.json"}
    if not set(note.references) <= allowed or "prices.json" not in note.references:
        raise ToolQueryError("El analista debe citar el dataset y solamente fuentes de la investigación.")
    report = AnalysisReport(revision=revision, research_revision=research.revision,
                            note=note, calculations=calculations)
    return {"analysis": report, "analysis_runs": revision, "feedback": "",
            "contributions": [Contribution(agent="analyst", revision=revision, status="ok",
                 summary=note.summary, references=note.references, details={"tool_call": observation})]}
