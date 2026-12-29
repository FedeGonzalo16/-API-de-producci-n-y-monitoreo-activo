import json
import os
from pathlib import Path
from tempfile import NamedTemporaryFile
from uuid import UUID

from langgraph.types import interrupt

from app.schemas import ApprovalDecision
from orchestrator.core.errors import ExecutionError


# La pausa ocurre antes de cualquier llamada al modelo o escritura del informe
def approval_gate(state: dict) -> dict:
    if not state["requires_approval"]:
        return {"approval_granted": True}
    actions = []
    if state["real_model"]:
        actions.append("consultar un modelo real con costo")
    if state["export_report"]:
        actions.append("guardar el informe en un archivo")
    response = interrupt({"reason": "Se necesita autorización para " + " y ".join(actions) + ".",
                          "job_id": state["job_id"]})
    decision = ApprovalDecision.model_validate(response)
    return {"approval_granted": decision.approved}


# Publica un archivo completo una sola vez; una recuperación devuelve el mismo resultado
def write_report(directory: Path, job_id: str, payload: dict) -> str:
    name = f"{UUID(job_id)}.json"
    directory.mkdir(parents=True, exist_ok=True)
    target = directory / name
    content = (json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n").encode("utf-8")
    temporary = None
    try:
        with NamedTemporaryFile(dir=directory, delete=False) as file:
            temporary = Path(file.name)
            file.write(content)
            file.flush()
            os.fsync(file.fileno())
        try:
            os.link(temporary, target)
        except FileExistsError:
            if target.read_bytes() != content:
                raise ExecutionError("Ya existe un informe con otro contenido para este trabajo.")
        return name
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)
