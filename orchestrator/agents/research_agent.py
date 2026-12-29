from orchestrator.services.backend import Backend
from orchestrator.agents.common import use_tool
from orchestrator.core.errors import ToolQueryError
from orchestrator.agents.prompts import RESEARCH_NOTE, RESEARCH_PLAN
from orchestrator.core.schemas import Contribution, ResearchReport, SearchInput, Source, SpecialistNote
from orchestrator.core.state import State
from orchestrator.agents.tools import research_tools
from orchestrator.services.repository import KnowledgeStore

# Busca las referencias y prepara un resumen para el analista
async def run_research_agent(state: State, backend: Backend, store: KnowledgeStore) -> dict:
    revision = state["research_runs"] + 1
    context = {"request": state["request"], "instruction": state["instruction"], "feedback": state["feedback"]}
    # El modelo propone la búsqueda y la herramienta consulta la base
    plan = await backend.ask("research_plan", SearchInput, RESEARCH_PLAN, context)
    result, observation = await use_tool(research_tools(store)[0], plan)
    sources = [Source.model_validate(source) for source in result["sources"]]
    if not sources:
        raise ToolQueryError("No se encontraron referencias; el investigador debe reformular la búsqueda.")
    note = await backend.ask("research_note", SpecialistNote, RESEARCH_NOTE,
                             context | {"sources": [source.model_dump(mode="json") for source in sources]})
    ids = {source.source_id for source in sources}
    if not set(note.references) <= ids:
        raise ToolQueryError("El investigador citó una fuente que no fue recuperada.")
    report = ResearchReport(revision=revision, note=note, sources=sources)
    return {"research": report, "research_runs": revision, "feedback": "",
            "contributions": [Contribution(agent="researcher", revision=revision, status="ok",
                 summary=note.summary, references=note.references, details={"tool_call": observation})]}
