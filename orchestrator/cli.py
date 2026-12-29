import argparse
import asyncio
import json
import sqlite3
import sys
from pathlib import Path
from pydantic import ValidationError
from orchestrator.core.errors import DataError, ExecutionError
from orchestrator.core.settings import Settings, load_settings
from orchestrator.runtime import DEMO_QUERY, run_query, trace_payload
from orchestrator.services.backend import open_backend

AGENT_LABELS = {
    "supervisor": "Supervisor",
    "researcher": "Investigador",
    "analyst": "Analista",
    "validation": "Validación",
    "synthesis": "Síntesis",
    "stop": "Salida incompleta",
}

VALIDATION_LABELS = {"ok": "aprobada", "rejected": "requiere correcciones", "error": "falló"}

# Conecta las opciones de consola con la ejecución y muestra el resultado
async def execute(args: argparse.Namespace) -> int:
    settings = load_settings()
    if args.db is not None:
        settings = Settings.model_validate(settings.model_dump() | {"knowledge_db": args.db})
    async with open_backend(settings, mock=args.mock, refine=args.mock_refine) as backend:
        state, diagram = await run_query(args.query or DEMO_QUERY, settings, backend)
    print("Modo mock: decisiones simuladas." if args.mock else "Modo OpenAI.")
    for item in state["contributions"]:
        if item.agent == "supervisor":
            next_agent = item.details.get("next_agent", "supervisor")
            print(f"Supervisor → {AGENT_LABELS[next_agent]}: {item.summary}")
        elif item.agent == "validation":
            print(f"Validación: {VALIDATION_LABELS[item.status]} — {item.summary}")
    print("\n" + state["messages"][-1].content)
    if state["final"]:
        print("Fuentes: " + ", ".join(state["final"].references))
        print("Limitaciones: " + "; ".join(state["final"].limitations))
    if args.trace:
        payload = json.dumps(trace_payload(state, "mock" if args.mock else "real", diagram), ensure_ascii=False, indent=2) + "\n"
        # Guarda la traza en la ruta elegida y crea la carpeta si hace falta
        def write() -> None:
            args.trace.parent.mkdir(parents=True, exist_ok=True)
            args.trace.write_text(payload, encoding="utf-8")
        await asyncio.to_thread(write)
        print(f"Traza guardada: {args.trace}")
    return 0 if state["task_completed"] else 1

# Lee los argumentos y muestra los errores esperados en la consola
def run(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Orquestador de investigación y análisis técnico")
    parser.add_argument("--query", help="Solicitud; por defecto compara ALFA y BETA con RSI14 y SMA20")
    parser.add_argument("--mock", action="store_true", help="Ejecuta sin clave ni llamadas al modelo")
    parser.add_argument("--mock-refine", action="store_true", help="Con --mock, demuestra una revisión rechazada y su corrección")
    parser.add_argument("--db", type=Path, help="Archivo SQLite de referencias; no guarda conversaciones")
    parser.add_argument("--trace", type=Path, help="Guarda la traza observable en JSON")
    args = parser.parse_args(argv)
    if args.mock_refine and not args.mock:
        parser.error("--mock-refine requiere --mock")
    try:
        return asyncio.run(execute(args))
    except ValidationError:
        print("Error: hay una configuración o estructura de datos inválida.", file=sys.stderr)
    except (DataError, ExecutionError, ValueError) as error:
        print(f"Error: {error}", file=sys.stderr)
    except (OSError, sqlite3.Error):
        print("Error: no se pudo acceder a los archivos o a SQLite.", file=sys.stderr)
    except KeyboardInterrupt:
        print("Ejecución cancelada.", file=sys.stderr)
        return 130
    return 1
