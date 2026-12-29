from datetime import datetime
from enum import StrEnum
from typing import Any, Literal, Self
from uuid import UUID
from pydantic import AwareDatetime, Field, StrictBool, model_validator
from orchestrator.core.schemas import Contract

class JobStatus(StrEnum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    WAITING_APPROVAL = "WAITING_APPROVAL"
    DONE = "DONE"
    FAILED = "FAILED"
    REJECTED = "REJECTED"

TERMINAL_STATUSES = {JobStatus.DONE, JobStatus.FAILED, JobStatus.REJECTED}

class TaskRequest(Contract):
    query: str = Field(min_length=1, max_length=4000)
    export_report: StrictBool = False
    batch_id: str | None = Field(default=None, min_length=1, max_length=80, pattern=r"^[A-Za-z0-9_-]+$")

class ApprovalRequest(Contract):
    interrupt_id: str = Field(min_length=1, max_length=128)
    reason: str = Field(min_length=1, max_length=500)

class ApprovalDecision(Contract):
    interrupt_id: str = Field(min_length=1, max_length=128)
    approved: StrictBool
    comment: str = Field(default="", max_length=500)

class ApprovalRecord(ApprovalDecision):
    decided_at: AwareDatetime
    actor: str

class JobError(Contract):
    code: str
    message: str

class JobRecord(Contract):
    job_id: UUID
    request: TaskRequest
    status: JobStatus = JobStatus.PENDING
    requires_approval: bool
    created_at: AwareDatetime
    updated_at: AwareDatetime
    attempts: int = Field(default=0, ge=0)
    generation: int = Field(default=0, ge=0)
    result: dict[str, Any] | None = None
    error: JobError | None = None
    approval_request: ApprovalRequest | None = None
    approval: ApprovalRecord | None = None
    idempotency_key: str | None = None
    trace_context: dict[str, str] | None = None

    # Evita guardar estados terminales que no expliquen qué pasó
    @model_validator(mode="after")
    def validate_status(self) -> Self:
        if self.status == JobStatus.DONE and (self.result is None or self.error is not None):
            raise ValueError("Un trabajo DONE necesita resultado y no debe tener error.")
        if self.status == JobStatus.FAILED and self.error is None:
            raise ValueError("Un trabajo FAILED necesita un error controlado.")
        if self.status == JobStatus.WAITING_APPROVAL and self.approval_request is None:
            raise ValueError("Falta identificar la aprobación pendiente.")
        return self

class TaskAccepted(Contract):
    job_id: UUID
    status: JobStatus
    status_url: str
    requires_approval: bool
    replayed: bool = False

class TaskView(Contract):
    job_id: UUID
    status: JobStatus
    requires_approval: bool
    created_at: AwareDatetime
    updated_at: AwareDatetime
    attempts: int
    result: dict[str, Any] | None
    error: JobError | None
    approval_request: ApprovalRequest | None
    approval: ApprovalRecord | None

class QueueMessage(Contract):
    message_id: str
    job_id: UUID
    operation: Literal["run", "resume"]
    generation: int = Field(default=0, ge=0)
