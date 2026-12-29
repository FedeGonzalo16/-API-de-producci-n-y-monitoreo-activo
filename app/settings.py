import os
from pathlib import Path
from typing import Self
from dotenv import dotenv_values
from pydantic import Field, SecretStr, ValidationError, model_validator
from orchestrator.core.settings import BASE_DIR, Settings as OrchestratorSettings

class Settings(OrchestratorSettings):
    redis_url: SecretStr = SecretStr("redis://localhost:6379/0")
    api_access_key: SecretStr
    mock_mode: bool = True
    redis_namespace: str = Field(default="preentrega7", pattern=r"^[A-Za-z0-9_-]{1,40}$")
    worker_concurrency: int = Field(default=3, ge=1, le=10)
    max_active_jobs: int = Field(default=100, ge=1, le=10000)
    max_job_attempts: int = Field(default=3, ge=1, le=10)
    job_retention_seconds: int = Field(default=604800, ge=60)
    lease_seconds: int = Field(default=60, ge=10, le=600)
    phoenix_collector_endpoint: str = "http://localhost:6006/v1/traces"
    phoenix_project_name: str = "preentrega-7"
    observability_enabled: bool = True
    reports_dir: Path = Path("artifacts/reports")

    # La ruta del informe pertenece al servidor, no a la solicitud del cliente
    @property
    def reports_path(self) -> Path:
        return (BASE_DIR / self.reports_dir).resolve()

    # Valida secretos y conexión sin incluir sus valores en mensajes de error
    @model_validator(mode="after")
    def validate_access(self) -> Self:
        if len(self.api_access_key.get_secret_value().strip()) < 16:
            raise ValueError("API_ACCESS_KEY debe tener al menos 16 caracteres.")
        if not self.redis_url.get_secret_value().startswith(("redis://", "rediss://")):
            raise ValueError("REDIS_URL debe usar redis:// o rediss://.")
        return self

# El archivo local conserva la misma ubicación que en la entrega anterior
def load_settings() -> Settings:
    values = {**dotenv_values(BASE_DIR / "config/.env"), **os.environ}
    try:
        return Settings.model_validate({name: values[name.upper()] for name in Settings.model_fields
                                        if name.upper() in values})
    except ValidationError:
        raise ValueError("Configuración inválida: revisá config/.env y las variables del entorno.") from None
