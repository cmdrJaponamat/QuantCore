"""Typed settings for the application entry point."""

from pathlib import Path
from typing import Literal

from pydantic import PositiveInt, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from quantcore.quality.models import QualitySettings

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
    data_dir: Path = Path("data")
    config_dir: Path = Path("configs")
    timezone: Literal["UTC"] = "UTC"
    quality: QualitySettings = QualitySettings()
    backfill_batch_size: PositiveInt = 200
    backfill_request_budget: PositiveInt = 16
    retention_batch_size: PositiveInt = 1000
    retention_raw_dir: Path | None = None
    retention_exports_dir: Path | None = None

    @field_validator("data_dir", "config_dir", mode="before")
    @classmethod
    def validate_directory(cls, value: object) -> object:
        if isinstance(value, str) and not value.strip():
            raise ValueError("путь к каталогу не может быть пустым")
        return value
