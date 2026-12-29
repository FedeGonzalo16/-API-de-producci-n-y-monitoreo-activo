import json
from langchain_core.tools import BaseTool, ToolException, tool
from pydantic import ValidationError
from orchestrator.core.errors import ToolQueryError
from orchestrator.services.repository import KnowledgeStore, MarketRepository
from orchestrator.core.schemas import CalculationInput, SearchInput, Symbol

SEARCH_REFERENCES_DESCRIPTION = (
    'Busca referencias de RSI, SMA y variación porcentual en la base local.\n'
    '\n'
    'Usala para investigar las fórmulas, ventanas e interpretación antes de\n'
    'solicitar cálculos. Devuelve hasta tres apuntes con source_id, título y\n'
    'contenido. Son documentos de práctica: no son cotizaciones ni resultados\n'
    'web. Si no hay coincidencias, reformulá la consulta sin inventar fuentes.'
)

CALCULATE_INDICATORS_DESCRIPTION = (
    'Calcula RSI de Wilder, SMA y variación de las series ficticias ALFA y BETA.\n'
    '\n'
    'Elegí símbolos y ventanas a partir de la tarea y de la investigación.\n'
    'RSI necesita al menos n+1 cierres y SMA al menos n. El resultado contiene\n'
    'fechas, precios, períodos, huella del dataset y cálculos con Decimal.\n'
    'No consulta precios actuales ni ejecuta operaciones financieras.'
)

# Indica qué argumentos hay que corregir sin copiar sus valores al error
def _validation_error(error: ValidationError) -> str:
    fields = [".".join(map(str, item["loc"])) for item in error.errors(include_input=False)]
    return json.dumps({"status": "error", "message": "Revisá los argumentos de la herramienta.", "fields": fields})

# Crea la herramienta de búsqueda usando la base recibida
def research_tools(store: KnowledgeStore) -> list[BaseTool]:
    # Busca referencias de RSI, SMA y variación porcentual en la base local
    @tool(args_schema=SearchInput, description=SEARCH_REFERENCES_DESCRIPTION)
    async def search_references(query: str, limit: int = 3) -> dict:
        try:
            sources = await store.search(query, limit)
        except ToolQueryError as error:
            raise ToolException(str(error)) from error
        return {"sources": [source.model_dump(mode="json") for source in sources]}
    search_references.handle_tool_error = True
    search_references.handle_validation_error = _validation_error
    return [search_references]

# Crea la herramienta de cálculo usando el repositorio recibido
def analyst_tools(repository: MarketRepository) -> list[BaseTool]:
    # Calcula RSI de Wilder, SMA y variación de las series ficticias ALFA y BETA
    @tool(args_schema=CalculationInput, description=CALCULATE_INDICATORS_DESCRIPTION)
    async def calculate_indicators(
        symbols: list[Symbol], dataset_id: str = "mercado_demo", rsi_period: int = 14, sma_period: int = 20,
    ) -> dict:
        try:
            request = CalculationInput(dataset_id=dataset_id, symbols=symbols,
                                       rsi_period=rsi_period, sma_period=sma_period)
            result = await repository.calculate(request)
        except ToolQueryError as error:
            raise ToolException(str(error)) from error
        return result.model_dump(mode="json")
    calculate_indicators.handle_tool_error = True
    calculate_indicators.handle_validation_error = _validation_error
    return [calculate_indicators]
