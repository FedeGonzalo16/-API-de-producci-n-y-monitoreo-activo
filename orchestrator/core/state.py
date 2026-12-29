from operator import add
from typing import Annotated, Literal
from langgraph.graph import MessagesState
from orchestrator.core.schemas import AnalysisReport, Contribution, FinalNarrative, ResearchReport, ValidationReport

class State(MessagesState):
    """Guarda los resultados de cada agente y sus revisiones"""

    request: str
    next_agent: Literal["supervisor", "researcher", "analyst", "validation", "synthesis", "stop"]
    instruction: str
    supervisor_steps: int
    research_runs: int
    analysis_runs: int
    research: ResearchReport | None
    analysis: AnalysisReport | None
    validation: ValidationReport | None
    final: FinalNarrative | None
    feedback: str
    task_completed: bool
    contributions: Annotated[list[Contribution], add]
