from pathlib import Path
import os
from dotenv import dotenv_values
from pydantic import Field, SecretStr
from orchestrator.core.schemas import Contract

BASE_DIR = Path(__file__).resolve().parents[2]

class Settings(Contract):
    openai_api_key: SecretStr = Field(default_factory=lambda: SecretStr(""))
    openai_model: str = Field(default="gpt-4o-mini", min_length=1)
    model_timeout: float = Field(default=30, gt=0, le=120)
    model_max_retries: int = Field(default=2, ge=0, le=5)
    max_supervisor_steps: int = Field(default=10, ge=2, le=20)
    max_agent_runs: int = Field(default=3, ge=1, le=5)
    recursion_limit: int = Field(default=32, ge=4, le=100)
    run_timeout: float = Field(default=180, gt=0, le=600)
    knowledge_db: Path = Path("artifacts/knowledge.sqlite")

    # Resuelve la ruta de la base y verifica su extensión
    @property
    def knowledge_path(self) -> Path:
        path = (BASE_DIR / self.knowledge_db).resolve()
        if path.suffix not in {".sqlite", ".db"}:
            raise ValueError("KNOWLEDGE_DB debe ser un archivo .sqlite o .db.")
        return path

    # Exige la clave solo cuando se usa OpenAI
    def require_api_key(self) -> str:
        key = self.openai_api_key.get_secret_value().strip()
        if not key:
            raise ValueError("Falta configurar OPENAI_API_KEY.")
        return key


# Lee la configuración local y da prioridad a las variables del entorno
def load_settings() -> Settings:
    values = {**dotenv_values(BASE_DIR / "config/.env"), **os.environ}
    return Settings.model_validate({name: values[name.upper()] for name in Settings.model_fields
                                    if name.upper() in values})
