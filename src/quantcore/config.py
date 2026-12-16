"""Typed settings for the application entry point."""

from pathlib import Path
from typing import Literal

from pydantic import field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

LogLevel = Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]


class Settings(BaseSettings):
    """Read settings from process environment and an optional local dotenv file."""

    model_config = SettingsConfigDict(
        env_prefix="QUANTCORE_",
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

    @field_validator("data_dir", "config_dir", mode="before")
    @classmethod
    def validate_directory(cls, value: object) -> object:
        if isinstance(value, str) and not value.strip():
            raise ValueError("путь к каталогу не может быть пустым")
        return value
