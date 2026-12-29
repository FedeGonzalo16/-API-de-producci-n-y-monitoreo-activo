import argparse
import asyncio
import json
import math
import time
from pathlib import Path
from uuid import uuid4
import httpx
from app.settings import load_settings
from orchestrator.runtime import DEMO_QUERY

TERMINAL = {"DONE", "FAILED", "REJECTED"}

# Usa rango más cercano; con cinco muestras, el p95 es la mayor observación
def nearest_rank_p95(values: list[float]) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    return ordered[math.ceil(0.95 * len(ordered)) - 1]

# Sigue únicamente el trabajo creado por esta petición y no cambia su estado ante un timeout del cliente
async def run_one(client: httpx.AsyncClient, index: int, batch_id: str, *, export_report: bool,
                  approve_critical: bool, timeout: float, poll_interval: float) -> dict:
    started = time.perf_counter()
    result = {"index": index, "job_id": None, "status": "NOT_ACCEPTED", "acceptance_ms": None,
              "end_to_end_ms": None, "mode": None, "error": None,
              "idempotency_key": f"{batch_id}-{index}"}
    decided = set()
    try:
        async with asyncio.timeout(timeout):
            response = await client.post("/tasks", json={"query": DEMO_QUERY, "export_report": export_report,
                "batch_id": batch_id}, headers={"Idempotency-Key": result["idempotency_key"]})
            response.raise_for_status()
            result["acceptance_ms"] = round((time.perf_counter() - started) * 1000, 3)
            accepted = response.json()
            result["job_id"] = accepted["job_id"]
            result["status"] = accepted["status"]
            while True:
                state_response = await client.get(f"/tasks/{result['job_id']}")
                state_response.raise_for_status()
                state = state_response.json()
                result["status"] = state["status"]
                if state["status"] in TERMINAL:
                    result["end_to_end_ms"] = round((time.perf_counter() - started) * 1000, 3)
                    result["mode"] = (state.get("result") or {}).get("mode")
                    result["attempts"] = state.get("attempts")
                    return result
                if state["status"] == "WAITING_APPROVAL":
                    if not approve_critical:
                        result["error"] = "approval_required"
                        return result
                    interrupt_id = state["approval_request"]["interrupt_id"]
                    if interrupt_id not in decided:
                        decision = await client.post(f"/tasks/{result['job_id']}/approve",
                            json={"interrupt_id": interrupt_id, "approved": True, "comment": "Aprobación explícita de la prueba de carga"})
                        if decision.status_code != 409:
                            decision.raise_for_status()
                        decided.add(interrupt_id)
                await asyncio.sleep(poll_interval)
    except TimeoutError:
        result["error"] = "polling_timeout"
    except (httpx.HTTPError, ValueError, KeyError):
        result["error"] = "request_failed"
    return result

# Envía exactamente cinco solicitudes concurrentes y genera un informe independiente de Phoenix
async def run_load(client: httpx.AsyncClient, *, export_report: bool = False, approve_critical: bool = False,
                   timeout: float = 240, poll_interval: float = 0.25, batch_id: str | None = None) -> dict:
    if timeout <= 0 or poll_interval <= 0:
        raise ValueError("El timeout y el intervalo de polling deben ser positivos.")
    batch_id = batch_id or f"load-{uuid4().hex}"
    results = await asyncio.gather(*(run_one(client, index, batch_id, export_report=export_report,
        approve_critical=approve_critical, timeout=timeout, poll_interval=poll_interval) for index in range(5)))
    completed = [item for item in results if item["status"] == "DONE" and item["error"] is None]
    modes = {item["mode"] for item in completed}
    all_done = len(completed) == 5
    return {"batch_id": batch_id, "request_count": 5, "completed_count": len(completed),
        "all_done": all_done, "mode": next(iter(modes)) if len(modes) == 1 else "unverified",
        "auto_approval_enabled": approve_critical, "results": results,
        "client_acceptance_p95_ms": nearest_rank_p95([item["acceptance_ms"] for item in results if item["acceptance_ms"] is not None]),
        "client_end_to_end_p95_ms": nearest_rank_p95([item["end_to_end_ms"] for item in completed]) if all_done else None,
        "percentile_method": "nearest_rank", "sample_size": 5,
        "dashboard_cost_per_execution": None, "dashboard_p95_ms": None,
        "notice": "Las latencias del cliente incluyen cola, polling y posibles aprobaciones. No reemplazan el p95 de Phoenix. Los costos deben verificarse en el dashboard; no se calculan ni inventan acá."}

# La clave se lee del entorno local y se envía en una cabecera, sin guardarla en el informe
async def execute(args) -> int:
    settings = load_settings()
    async with httpx.AsyncClient(base_url=args.url,
            headers={"X-API-Key": settings.api_access_key.get_secret_value()}, timeout=10) as client:
        report = await run_load(client, export_report=args.export_report, approve_critical=args.approve_critical,
                                timeout=args.timeout, poll_interval=args.poll_interval)
    payload = json.dumps(report, ensure_ascii=False, indent=2) + "\n"
    def write():
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(payload, encoding="utf-8")
    await asyncio.to_thread(write)
    print(f"Corrida: {report['batch_id']}")
    print(f"Terminadas: {report['completed_count']}/5; modo: {report['mode']}")
    print(f"Informe: {args.output}")
    print("El costo y el p95 de Phoenix se verifican por separado en el dashboard.")
    return 0 if report["all_done"] else 1

def run(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Prueba de cinco solicitudes concurrentes")
    parser.add_argument("--url", default="http://127.0.0.1:8000")
    parser.add_argument("--output", type=Path, default=Path("artifacts/load_report.json"))
    parser.add_argument("--timeout", type=float, default=240)
    parser.add_argument("--poll-interval", type=float, default=0.25)
    parser.add_argument("--export-report", action="store_true")
    parser.add_argument("--approve-critical", action="store_true", help="Autoriza las tareas críticas creadas por esta corrida, que pueden consumir saldo en modo real")
    args = parser.parse_args(argv)
    if args.timeout <= 0 or args.poll_interval <= 0:
        parser.error("Los tiempos deben ser positivos")
    try:
        return asyncio.run(execute(args))
    except KeyboardInterrupt:
        return 130
    except Exception as error:
        print(f"No se pudo completar la prueba ({type(error).__name__}).")
        return 1

if __name__ == "__main__":
    raise SystemExit(run())
