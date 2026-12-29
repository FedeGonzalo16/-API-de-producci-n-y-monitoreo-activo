import asyncio
import hashlib
import json
import re
import sqlite3
from contextlib import closing
from decimal import Decimal
from pathlib import Path
from pydantic import ValidationError
from orchestrator.core.settings import BASE_DIR
from orchestrator.core.errors import DataError, ToolQueryError
from orchestrator.core.schemas import CalculationInput, CalculationResult, MarketDataset, Metric, SearchInput, Source

class MarketRepository:
    """Carga los precios de práctica y calcula sus indicadores"""

    # Conserva una copia de los precios y la huella del archivo cargado
    def __init__(self, dataset: MarketDataset, fingerprint: str):
        self.dataset = dataset.model_copy(deep=True)
        self.fingerprint = fingerprint

    # Lee y valida el dataset sin bloquear el event loop
    @classmethod
    async def load(cls, path: Path = BASE_DIR / "data/prices.json") -> "MarketRepository":
        # Hace la lectura síncrona que load envía a un thread
        def read() -> "MarketRepository":
            try:
                raw = path.read_bytes()
                dataset = MarketDataset.model_validate_json(raw)
            except (OSError, ValidationError) as error:
                raise DataError("No se pudieron cargar precios válidos.") from error
            return cls(dataset, hashlib.sha256(raw).hexdigest())
        return await asyncio.to_thread(read)

    # Calcula los indicadores para los símbolos y períodos solicitados
    async def calculate(self, request: CalculationInput) -> CalculationResult:
        result = []
        for symbol in request.symbols:
            series = next((item for item in self.dataset.series if item.symbol == symbol), None)
            if series is None:
                raise ToolQueryError(f"No hay precios para {symbol}.")
            prices = [item.close for item in series.observations]
            if len(prices) < max(request.rsi_period + 1, request.sma_period):
                raise ToolQueryError("Faltan cierres para calcular las ventanas solicitadas.")
            sma = sum(prices[-request.sma_period:]) / request.sma_period
            changes = [current - previous for previous, current in zip(prices, prices[1:])]
            gains = [max(change, Decimal(0)) for change in changes]
            losses = [max(-change, Decimal(0)) for change in changes]
            period = request.rsi_period
            gain = sum(gains[:period]) / period
            loss = sum(losses[:period]) / period
            # Wilder suaviza las ganancias y pérdidas a partir del promedio inicial
            for next_gain, next_loss in zip(gains[period:], losses[period:]):
                gain = (gain * (period - 1) + next_gain) / period
                loss = (loss * (period - 1) + next_loss) / period
            if gain == 0 and loss == 0:
                rsi = Decimal(50)
            elif loss == 0:
                rsi = Decimal(100)
            else:
                relative_strength = gain / loss
                rsi = Decimal(100) - Decimal(100) / (1 + relative_strength)
            # Redondea el resultado final a dos decimales
            def rounded(value: Decimal) -> Decimal:
                return value.quantize(Decimal("0.01"))
            result.append(Metric(
                symbol=symbol, start_date=series.observations[0].date,
                end_date=series.observations[-1].date, observations=len(prices),
                first_close=prices[0], last_close=prices[-1],
                price_change_pct=rounded((prices[-1] / prices[0] - 1) * 100),
                sma=rounded(sma), distance_to_sma_pct=rounded((prices[-1] / sma - 1) * 100),
                rsi=rounded(rsi),
            ))
        return CalculationResult(request=request, dataset_fingerprint=self.fingerprint,
                                 unit=self.dataset.unit, metrics=result)

class KnowledgeStore:
    """Busca en los apuntes guardados en SQLite"""

    # Guarda la ubicación de la base de referencias
    def __init__(self, path: Path):
        self.path = path

    # Envía la preparación de SQLite a un thread
    async def setup(self, source_dir: Path = BASE_DIR / "data/references") -> None:
        await asyncio.to_thread(self._setup_sync, source_dir)

    # Indexa los apuntes y los actualiza si cambió su contenido
    def _setup_sync(self, source_dir: Path) -> None:
        try:
            sources = [Source.model_validate_json(path.read_bytes()) for path in sorted(source_dir.glob("*.json"))]
            if not sources or len({source.source_id for source in sources}) != len(sources):
                raise DataError("Faltan referencias o hay identificadores duplicados.")
        except (OSError, ValidationError) as error:
            raise DataError("No se pudieron cargar referencias válidas.") from error
        fingerprint = hashlib.sha256(json.dumps([source.model_dump() for source in sources], sort_keys=True).encode()).hexdigest()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(self.path, timeout=5)) as connection, connection:
            connection.execute("CREATE TABLE IF NOT EXISTS metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
            connection.execute("CREATE VIRTUAL TABLE IF NOT EXISTS documents USING fts5(source_id UNINDEXED, title, content)")
            previous = connection.execute("SELECT value FROM metadata WHERE key='fingerprint'").fetchone()
            if previous and previous[0] == fingerprint:
                return
            connection.execute("DELETE FROM documents")
            connection.executemany("INSERT INTO documents (source_id,title,content) VALUES (?,?,?)",
                                   [(s.source_id, s.title, s.content) for s in sources])
            connection.execute("INSERT OR REPLACE INTO metadata VALUES ('fingerprint',?)", (fingerprint,))

    # Busca coincidencias y limita la cantidad de documentos devueltos
    async def search(self, query: str, limit: int = 3) -> list[Source]:
        args = SearchInput(query=query, limit=limit)
        terms = re.findall(r"\w+", args.query, flags=re.UNICODE)[:32]
        if not terms:
            raise ToolQueryError("La búsqueda necesita palabras o nombres de indicadores.")
        expression = " OR ".join('"' + word + '"' for word in terms)
        # Consulta SQLite y convierte las filas en referencias validadas
        def read() -> list[Source]:
            with closing(sqlite3.connect(self.path, timeout=5)) as connection:
                rows = connection.execute(
                    "SELECT source_id,title,content FROM documents WHERE documents MATCH ? ORDER BY bm25(documents),source_id LIMIT ?",
                    (expression, args.limit),
                ).fetchall()
                return [Source(source_id=row[0], title=row[1], content=row[2]) for row in rows]
        return await asyncio.to_thread(read)
