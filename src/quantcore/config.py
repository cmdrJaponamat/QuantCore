"""Typed settings for the application entry point."""

from pathlib import Path
from typing import Annotated, Literal

from pydantic import Field, PositiveInt, StringConstraints, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from quantcore.observability.models import OperationalSettings
from quantcore.quality.models import QualitySettings

DEFAULT_RAW_MAX_UNCOMPRESSED_BYTES = 64 * 1024 * 1024

Locale = Annotated[str, StringConstraints(pattern=r"^[A-Za-z]{2,8}(?:[-_][A-Za-z0-9]{2,8})*$")]
LogLevel = Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]


class Settings(BaseSettings):
    """Read settings from process environment and an optional local dotenv file."""

    model_config = SettingsConfigDict(
        env_prefix="QUANTCORE_",
        env_nested_delimiter="__",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        hide_input_in_errors=True,
    )

    environment: Literal["development", "test", "production"] = "development"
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
    retention_batch_size: PositiveInt = 1000
    retention_raw_dir: Path | None = None
    raw_max_uncompressed_bytes: PositiveInt = DEFAULT_RAW_MAX_UNCOMPRESSED_BYTES
    retention_exports_dir: Path | None = None

    @field_validator("data_dir", "config_dir", mode="before")
    @classmethod
    def validate_directory(cls, value: object) -> object:
        if isinstance(value, str) and not value.strip():
            raise ValueError("путь к каталогу не может быть пустым")
        return value


def configured[S: BaseSettings](
    model: type[S],
    values: dict | None = None,
    overrides: dict | None = None,
) -> S:
    """Apply file values, dotenv/environment values and explicit overrides."""
    from pydantic_settings import DotEnvSettingsSource, EnvSettingsSource

    def merge(base: dict, patch: dict) -> dict:
        result = base.copy()
        for key, value in patch.items():
            previous = result.get(key)
            result[key] = (
                merge(previous, value)
                if isinstance(previous, dict) and isinstance(value, dict)
                else value
            )
        return result

    data = values or {}
    for patch in (DotEnvSettingsSource(model)(), EnvSettingsSource(model)(), overrides or {}):
        data = merge(data, patch)
    return model(**data)
