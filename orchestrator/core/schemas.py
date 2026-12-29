from datetime import date
from decimal import Decimal
from typing import Literal, Self
from pydantic import BaseModel, ConfigDict, Field, model_validator

AgentName = Literal["researcher", "analyst"]
Route = Literal["researcher", "analyst", "validation", "synthesis", "stop"]
Symbol = Literal["ALFA", "BETA"]

class Contract(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

class Source(Contract):
    source_id: str = Field(min_length=1, max_length=80)
    title: str = Field(min_length=1, max_length=200)
    content: str = Field(min_length=1, max_length=4000)

class Observation(Contract):
    date: date
    close: Decimal = Field(gt=0, max_digits=16, decimal_places=6)

class PriceSeries(Contract):
    symbol: Symbol
    observations: list[Observation] = Field(min_length=2, max_length=500)

    # Evita fechas repetidas o fuera de orden en una serie
    @model_validator(mode="after")
    def validate_dates(self) -> Self:
        dates = [item.date for item in self.observations]
        if dates != sorted(set(dates)):
            raise ValueError("Las fechas deben ser únicas y estar ordenadas.")
        return self

class MarketDataset(Contract):
    dataset_id: Literal["mercado_demo"]
    fictional: Literal[True]
    unit: str = Field(min_length=1)
    series: list[PriceSeries] = Field(min_length=1, max_length=2)

    # Evita cargar dos series con el mismo símbolo
    @model_validator(mode="after")
    def validate_symbols(self) -> Self:
        symbols = [item.symbol for item in self.series]
        if len(symbols) != len(set(symbols)):
            raise ValueError("Hay series con símbolos duplicados.")
        return self

class SearchInput(Contract):
    query: str = Field(min_length=1, max_length=300, description="Conceptos a investigar, por ejemplo RSI Wilder y SMA media móvil")
    limit: int = Field(default=3, strict=True, ge=1, le=3)

class CalculationInput(Contract):
    dataset_id: Literal["mercado_demo"] = "mercado_demo"
    symbols: list[Symbol] = Field(min_length=1, max_length=2)
    rsi_period: int = Field(default=14, strict=True, ge=2, le=20)
    sma_period: int = Field(default=20, strict=True, ge=2, le=20)

    # Evita pedir dos veces el cálculo del mismo símbolo
    @model_validator(mode="after")
    def validate_unique_symbols(self) -> Self:
        if len(self.symbols) != len(set(self.symbols)):
            raise ValueError("Los símbolos no deben repetirse.")
        return self

class Metric(Contract):
    symbol: Symbol
    start_date: date
    end_date: date
    observations: int = Field(ge=2)
    first_close: Decimal
    last_close: Decimal
    price_change_pct: Decimal
    sma: Decimal
    distance_to_sma_pct: Decimal
    rsi: Decimal = Field(ge=0, le=100)

class CalculationResult(Contract):
    request: CalculationInput
    dataset_fingerprint: str
    source_id: Literal["prices.json"] = "prices.json"
    fictional: Literal[True] = True
    unit: str
    metrics: list[Metric] = Field(min_length=1, max_length=2)

class SpecialistNote(Contract):
    summary: str = Field(min_length=10, max_length=3000)
    references: list[str] = Field(min_length=1, max_length=4)
    limitations: list[str] = Field(min_length=1, max_length=8)

class ResearchReport(Contract):
    revision: int = Field(ge=1)
    note: SpecialistNote
    sources: list[Source] = Field(min_length=1, max_length=3)

class AnalysisReport(Contract):
    revision: int = Field(ge=1)
    research_revision: int = Field(ge=1)
    note: SpecialistNote
    calculations: CalculationResult

class RouteDecision(Contract):
    next_agent: Route
    instruction: str = Field(min_length=1, max_length=1200)

class ReviewDecision(Contract):
    approved: bool
    issues: list[str] = Field(max_length=8)
    refine_agent: AgentName | None

    # Comprueba que la aprobación o el rechazo tengan datos coherentes
    @model_validator(mode="after")
    def validate_review(self) -> Self:
        if self.approved and (self.issues or self.refine_agent is not None):
            raise ValueError("Una revisión aprobada no puede pedir correcciones.")
        if not self.approved and (not self.issues or self.refine_agent is None):
            raise ValueError("Una revisión rechazada debe indicar qué corregir y quién.")
        return self

class ValidationReport(ReviewDecision):
    research_revision: int
    analysis_revision: int

class FinalNarrative(Contract):
    answer: str = Field(min_length=10, max_length=5000)
    references: list[str] = Field(min_length=1, max_length=4)
    limitations: list[str] = Field(min_length=1, max_length=8)

class Contribution(Contract):
    agent: Literal["supervisor", "researcher", "analyst", "validation", "synthesis"]
    revision: int = Field(ge=1)
    status: Literal["ok", "error", "rejected"]
    summary: str
    references: list[str] = Field(default_factory=list)
    details: dict = Field(default_factory=dict)
