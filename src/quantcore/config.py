"""Typed settings for the application entry point."""

from pathlib import Path
from typing import Annotated, Literal

from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    PositiveInt,
    SecretStr,
    StringConstraints,
    field_validator,
)
from pydantic_settings import SettingsConfigDict

from quantcore.observability.models import OperationalSettings
from quantcore.quality.models import QualitySettings
from quantcore.settings_sources import LayeredSettings

DEFAULT_COLLECTOR_HISTORY_SIZE = 100
DEFAULT_RETENTION_BATCH_SIZE = 1000
DEFAULT_RAW_MAX_UNCOMPRESSED_BYTES = 64 * 1024 * 1024

Locale = Annotated[str, StringConstraints(pattern=r"^[A-Za-z]{2,8}(?:[-_][A-Za-z0-9]{2,8})*$")]
LogLevel = Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]


def _nonblank_secret(value: SecretStr) -> SecretStr:
    if not value.get_secret_value().strip():
        raise ValueError("POSTGRES_DSN_REQUIRED")
    return value


class PersonalPostgresSettings(BaseModel):
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True, frozen=True)

    dsn: Annotated[SecretStr, AfterValidator(_nonblank_secret)] = Field(repr=False, exclude=True)
    max_connections: PositiveInt = 4
    connection_timeout: Annotated[float, Field(gt=0, allow_inf_nan=False)] = 10


class Settings(LayeredSettings):
    """Read settings from process environment and an optional local dotenv file."""

    model_config = SettingsConfigDict(env_prefix="QUANTCORE_")

    environment: Literal["development", "test", "synthetic", "production"] = "development"
    log_level: LogLevel = "INFO"
    log_format: Literal["text", "json"] = "text"
    log_path: Path | None = None
    log_max_bytes: PositiveInt = 10 * 1024 * 1024
    log_backups: Annotated[int, Field(ge=1, le=100)] = 3
    log_retention_days: Annotated[int, Field(ge=1, le=36500)] = 7
    locale: Locale = "en"
    fallback_locale: Locale = "en"
    locale_dir: Path | None = None
    observation: OperationalSettings = OperationalSettings()
    storage_path: Path | None = None
    state_path: Path | None = None
    data_dir: Path = Path("data")
    config_dir: Path = Path("configs")
    timezone: Literal["UTC"] = "UTC"
    quality: QualitySettings = QualitySettings()
    backfill_batch_size: PositiveInt = 200
    backfill_request_budget: PositiveInt = 16
    collector_history_size: PositiveInt = DEFAULT_COLLECTOR_HISTORY_SIZE
    retention_batch_size: PositiveInt = DEFAULT_RETENTION_BATCH_SIZE
    retention_raw_dir: Path | None = None
    raw_max_uncompressed_bytes: PositiveInt = DEFAULT_RAW_MAX_UNCOMPRESSED_BYTES
    retention_exports_dir: Path | None = None

    personal_postgres: PersonalPostgresSettings | None = None

    def network_enabled(self, explicit: bool) -> bool:
        return explicit and self.environment not in ("test", "synthetic")

    @field_validator(
        "data_dir",
        "config_dir",
        "storage_path",
        "state_path",
        "log_path",
        "locale_dir",
        "retention_raw_dir",
        "retention_exports_dir",
        mode="before",
    )
    @classmethod
    def validate_directory(cls, value: object) -> object:
        if isinstance(value, str) and (not value.strip() or "\x00" in value or "://" in value):
            raise ValueError("путь к каталогу не может быть пустым")
        return value
