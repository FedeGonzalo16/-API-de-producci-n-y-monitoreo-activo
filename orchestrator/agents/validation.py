from orchestrator.services.backend import Backend
from orchestrator.agents.prompts import VALIDATION
from orchestrator.services.repository import MarketRepository
from orchestrator.core.schemas import Contribution, ReviewDecision, ValidationReport
from orchestrator.core.state import State

# Comprueba que la aprobación corresponda a las revisiones actuales
def approval_is_current(state: State) -> bool:
    research, analysis, validation = state["research"], state["analysis"], state["validation"]
    return bool(research and analysis and validation and validation.approved
                and analysis.research_revision == research.revision
                and validation.research_revision == research.revision
                and validation.analysis_revision == analysis.revision)

# Comprueba los datos y pide al modelo que revise la interpretación
async def run_validation(state: State, backend: Backend, repository: MarketRepository) -> dict:
    research, analysis = state["research"], state["analysis"]
    issues = []
    target = "analyst"
    if research is None or not {"rsi", "sma", "returns"} <= set(research.note.references):
        issues.append("Faltan referencias para RSI, SMA o variación porcentual.")
        target = "researcher"
    elif analysis is None:
        issues.append("Falta el resultado del analista.")
    elif analysis.research_revision != research.revision:
        issues.append("El análisis usa una revisión anterior de la investigación.")
    elif await repository.calculate(analysis.calculations.request) != analysis.calculations:
        issues.append("Los cálculos no coinciden con el dataset y los parámetros registrados.")

    # Si falló una comprobación de datos, rechazamos sin gastar otra llamada al modelo
    if issues:
        decision = ReviewDecision(approved=False, issues=issues, refine_agent=target)
    else:
        decision = await backend.ask("validation", ReviewDecision, VALIDATION, {
            "request": state["request"], "research": research.model_dump(mode="json"),
            "analysis": analysis.model_dump(mode="json"),
        })
    report = ValidationReport(**decision.model_dump(),
                              research_revision=research.revision if research else 0,
                              analysis_revision=analysis.revision if analysis else 0)
    return {"validation": report, "feedback": "; ".join(report.issues),
            "contributions": [Contribution(agent="validation", revision=state["supervisor_steps"],
                 status="ok" if report.approved else "rejected", summary="Aportes aprobados" if report.approved else "; ".join(report.issues),
                 details=report.model_dump(mode="json"))]}
