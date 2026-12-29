import asyncio
from typing import TypeVar
from pydantic import BaseModel
from orchestrator.core.schemas import CalculationInput, FinalNarrative, ReviewDecision, RouteDecision, SearchInput, SpecialistNote

Result = TypeVar("Result", bound=BaseModel)

class MockBackend:
    """Reglas de demostración: reemplaza al modelo, pero usa herramientas y grafo reales"""

    # Prepara los contadores y el registro de llamadas de la demo
    def __init__(self, *, refine: bool = False):
        self.refine = refine
        self.review_count = 0
        self.analysis_count = 0
        self.calls: list[dict] = []

    # Devuelve respuestas preparadas para probar el flujo sin llamar a OpenAI
    async def ask(self, role: str, schema: type[Result], prompt: str, context: dict) -> Result:
        await asyncio.sleep(0)
        self.calls.append({"role": role, "context": context})
        if role == "supervisor":
            if not context["research"]:
                target = "researcher"
            elif not context["analysis"] or context["analysis_stale"]:
                target = "analyst"
            elif context["approval_current"]:
                target = "synthesis"
            elif context["validation"] and not context["validation"]["approved"]:
                target = context["validation"]["refine_agent"]
            else:
                target = "validation"
            # Una revisión nueva debe volver a validarse antes de sintetizar
            if context["validation"] and context["validation"]["analysis_revision"] < self.analysis_count:
                target = "validation"
            output = RouteDecision(next_agent=target, instruction={
                "researcher": "Investigá las fórmulas y límites de RSI, SMA y variación.",
                "analyst": "Calculá e interpretá los indicadores de ALFA y BETA con las fuentes vigentes.",
                "validation": "Comprobá consistencia, fuentes y limitaciones de los aportes.",
                "synthesis": "Integrá los resultados aprobados en una respuesta descriptiva.",
            }[target])
        elif role == "research_plan":
            output = SearchInput(query="RSI Wilder SMA media móvil variación porcentual", limit=3)
        elif role == "research_note":
            output = SpecialistNote(
                summary="El RSI de Wilder mide momento; la SMA20 promedia cierres. La variación compara el primer y último cierre. Los indicadores describen el pasado y requieren contexto.",
                references=[source["source_id"] for source in context["sources"]],
                limitations=["Los indicadores aislados no predicen precios futuros."],
            )
        elif role == "analysis_plan":
            output = CalculationInput(symbols=["ALFA", "BETA"])
        elif role == "analysis_note":
            self.analysis_count += 1
            output = SpecialistNote(
                summary=("Análisis preliminar de las dos series." if self.refine and self.analysis_count == 1 else
                         "ALFA termina por encima de su SMA20 y BETA por debajo. Sus RSI describen diferencias de momento; las variaciones son de precio y no rendimientos totales."),
                references=["prices.json", "rsi", "sma", "returns"],
                limitations=["Precios ficticios, sin dividendos ni costos.", "RSI y SMA no permiten prometer resultados futuros."],
            )
        elif role == "validation":
            self.review_count += 1
            reject = self.refine and self.review_count == 1
            output = ReviewDecision(approved=not reject,
                issues=["Ampliá la interpretación: relacioná el cierre con la SMA y explicá el alcance del RSI."] if reject else [],
                refine_agent="analyst" if reject else None)
        elif role == "synthesis":
            metrics = context["analysis"]["calculations"]["metrics"]
            parts = [f"{m['symbol']}: variación {m['price_change_pct']}%, SMA20 {m['sma']} y RSI14 {m['rsi']}." for m in metrics]
            output = FinalNarrative(
                answer="Comparación educativa de series ficticias. " + " ".join(parts) +
                       " ALFA cierra por encima de su media reciente y BETA por debajo. El RSI describe el momento, sin anticipar el siguiente precio.",
                references=["rsi", "sma", "returns", "prices.json"],
                limitations=["Datos ficticios por sesión diaria.", "Variación sin dividendos, comisiones ni ajustes; no predice precios."],
            )
        else:
            raise ValueError(f"Rol simulado desconocido: {role}")
        return schema.model_validate(output.model_dump())
