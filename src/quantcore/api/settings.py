"""Deployment limits for the Central API."""

from pathlib import Path
from typing import Annotated, Literal

from pydantic import Field, PositiveInt, field_validator
from pydantic_settings import SettingsConfigDict

from quantcore.config import Locale
from quantcore.settings_sources import LayeredSettings


class APISettings(LayeredSettings):
    model_config = SettingsConfigDict(env_prefix="QUANTCORE_API_")

    port: Annotated[int, Field(ge=1, le=65535)] = 8000
    body_limit: Annotated[int, Field(ge=256, le=1048576)] = 65536
    upload_timeout_seconds: Annotated[float, Field(gt=0, le=60)] = 5
    database_timeout_ms: Annotated[int, Field(ge=1, le=60000)] = 5000
    keep_alive_seconds: PositiveInt = 5
    shutdown_timeout_seconds: PositiveInt = 10
    max_concurrency: Annotated[int, Field(ge=1, le=128)] = 16
    requests_per_minute: Annotated[int, Field(ge=1, le=100000)] = 600
    cors_origins: tuple[str, ...] = ()
    projection_path: Path | None = None
    projection_limit: Annotated[int, Field(ge=1024, le=16777216)] = 1048576
    sync_cursor_seconds: Annotated[int, Field(ge=1, le=86400)] = 3600
    locale: Locale | None = None
    log_format: Literal["text", "json"] = "json"

    @field_validator("cors_origins")
    @classmethod
    def validate_origins(cls, origins: tuple[str, ...]) -> tuple[str, ...]:
        from urllib.parse import urlsplit

        for origin in origins:
            url = urlsplit(origin)
            if (
                url.scheme != "https"
                or not url.hostname
                or url.username is not None
                or url.password is not None
                or origin != f"https://{url.netloc}"
                or "*" in origin
            ):
                raise ValueError("INVALID_CORS_ORIGIN")
        return origins
