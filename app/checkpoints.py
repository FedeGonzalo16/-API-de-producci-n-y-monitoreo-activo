from decimal import Decimal
from langgraph.checkpoint.redis.jsonplus_redis import JsonPlusRedisSerializer
from orchestrator.core import schemas as team_schemas
from app import schemas as api_schemas
from orchestrator.core.schemas import Contract

class CheckpointSerializer(JsonPlusRedisSerializer):
    # Permite reconstruir solo los contratos propios y los decimales usados por el grafo
    def __init__(self):
        allowed = [("decimal", "Decimal")]
        for module in (team_schemas, api_schemas):
            for value in vars(module).values():
                if isinstance(value, type) and issubclass(value, Contract) and value.__module__ == module.__name__:
                    allowed.append((*module.__name__.split("."), value.__name__))
        super().__init__(allowed_json_modules=allowed, pickle_fallback=False)

    # La versión instalada del serializador necesita los argumentos de Decimal para recuperarlo sin perder el valor
    def _default_handler(self, obj):
        if isinstance(obj, Decimal):
            return self._encode_constructor_envelope(Decimal, args=[str(obj)])
        return super()._default_handler(obj)
