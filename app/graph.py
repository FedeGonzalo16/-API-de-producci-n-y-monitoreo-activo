import asyncio
from dataclasses import dataclass
from typing import Literal

from langgraph.checkpoint.base import BaseCheckpointSaver
from langgraph.graph import END, START, StateGraph
from langgraph.graph.state import CompiledStateGraph
from langgraph.types import Command

from app.hitl import approval_gate, write_report
from app.schemas import ApprovalRequest, JobError, JobRecord, JobStatus
from app.settings import Settings
from orchestrator.core.state import State
from orchestrator.graph import build_graph as build_team, initial_state
from orchestrator.runtime import trace_payload
from orchestrator.services.backend import Backend
from orchestrator.services.repository import KnowledgeStore, MarketRepository


class WorkflowState(State):
    job_id: str
    requires_approval: bool
    real_model: bool
    export_report: bool
    approval_granted: bool
    report_file: str | None
    rejected: bool


@dataclass
class Outcome:
    status: JobStatus
    result: dict | None = None
    error: JobError | None = None
    approval_request: ApprovalRequest | None = None


# Después de la pausa, el rechazo evita tanto el análisis como la exportación
def after_approval(state: WorkflowState) -> Literal["team", "reject"]:
    return "team" if state["approval_granted"] else "reject"


# Añade el control humano al equipo y deja que el subgrafo herede los checkpoints
def build_workflow(backend: Backend, store: KnowledgeStore, repository: MarketRepository,
                   settings: Settings, checkpointer: BaseCheckpointSaver) -> CompiledStateGraph:
    team = build_team(backend, store, repository, settings, checkpointer=True)

    # Solo se exportan resultados completos y autorizados
    async def publish(state: WorkflowState) -> dict:
        if not state["task_completed"] or not state["export_report"]:
            return {}
        if not state["approval_granted"]:
            raise ValueError("El informe no tiene autorización para exportarse.")
        payload = trace_payload(state, "real" if state["real_model"] else "mock", team.get_graph().draw_mermaid())
        name = await asyncio.to_thread(write_report, settings.reports_path, state["job_id"], payload)
        return {"report_file": name}

    # Registra el rechazo sin ejecutar el equipo
    async def reject(state: WorkflowState) -> dict:
        return {"rejected": True, "task_completed": False}

    builder = StateGraph(WorkflowState)
    builder.add_node("approval_gate", approval_gate)
    builder.add_node("team", team)
    builder.add_node("publish", publish)
    builder.add_node("reject", reject)
    builder.add_edge(START, "approval_gate")
    builder.add_conditional_edges("approval_gate", after_approval)
    builder.add_edge("team", "publish")
    builder.add_edge("publish", END)
    builder.add_edge("reject", END)
    return builder.compile(checkpointer=checkpointer)


class GraphRunner:
    # El mismo runner sirve para checkpoints Redis o para un saver de prueba
    def __init__(self, graph: CompiledStateGraph, settings: Settings):
        self.graph = graph
        self.settings = settings

    # Cada job conserva un thread estable incluso después de reiniciar el worker
    def config(self, job: JobRecord) -> dict:
        return {"configurable": {"thread_id": str(job.job_id)}, "recursion_limit": self.settings.recursion_limit,
                "metadata": {"job_id": str(job.job_id), "batch_id": job.request.batch_id or "",
                             "mode": "mock" if self.settings.mock_mode else "real"}}

    # Recupera una pausa o continúa desde el último nodo guardado
    async def execute(self, job: JobRecord) -> Outcome:
        if job.requires_approval != (not self.settings.mock_mode or job.request.export_report):
            raise ValueError("API y worker deben usar la misma política de ejecución.")
        config = self.config(job)
        snapshot = await self.graph.aget_state(config)
        if snapshot.values and snapshot.values.get("real_model") != (not self.settings.mock_mode):
            raise ValueError("No se puede cambiar el modo de un trabajo que ya tiene checkpoints.")
        pending = [item for task in snapshot.tasks for item in task.interrupts]
        if pending:
            current = pending[0]
            if job.approval is None:
                return Outcome(JobStatus.WAITING_APPROVAL, approval_request=ApprovalRequest(
                    interrupt_id=current.id, reason=current.value["reason"]))
            if len(pending) != 1 or current.id != job.approval.interrupt_id:
                raise ValueError("La decisión no corresponde al checkpoint de aprobación.")
            entry = Command(resume={current.id: job.approval.model_dump(include={"interrupt_id", "approved", "comment"})})
        elif snapshot.values:
            if not snapshot.next:
                return self.outcome(snapshot.values)
            entry = None
        else:
            if job.approval is not None:
                raise ValueError("No existe el checkpoint que se intentaba reanudar.")
            entry = initial_state(job.request.query) | {
                "job_id": str(job.job_id), "requires_approval": job.requires_approval,
                "real_model": not self.settings.mock_mode, "export_report": job.request.export_report,
                "approval_granted": False, "report_file": None, "rejected": False,
            }
        await self.graph.ainvoke(entry, config=config, durability="sync")
        snapshot = await self.graph.aget_state(config)
        pending = [item for task in snapshot.tasks for item in task.interrupts]
        if pending:
            return Outcome(JobStatus.WAITING_APPROVAL, approval_request=ApprovalRequest(
                interrupt_id=pending[0].id, reason=pending[0].value["reason"]))
        return self.outcome(snapshot.values)

    # Traduce el resultado del grafo al contrato de estados de la API
    def outcome(self, state: dict) -> Outcome:
        if state.get("rejected"):
            return Outcome(JobStatus.REJECTED)
        if not state.get("task_completed"):
            return Outcome(JobStatus.FAILED, error=JobError(
                code="incomplete_result", message="El orquestador no pudo completar la solicitud."))
        final = state["final"]
        analysis = state["analysis"]
        return Outcome(JobStatus.DONE, result={
            "answer": final.answer, "references": final.references, "limitations": final.limitations,
            "calculations": analysis.calculations.model_dump(mode="json"),
            "report_file": state.get("report_file"), "mode": "real" if state["real_model"] else "mock",
        })
