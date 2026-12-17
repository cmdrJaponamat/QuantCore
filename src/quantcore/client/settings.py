"""Typed client settings with explicit local HTTP opt-in."""

from pathlib import Path
from typing import Annotated, Self

from pydantic import Field, HttpUrl, model_validator
from pydantic_settings import SettingsConfigDict

from quantcore.config import Locale
from quantcore.settings_sources import LayeredSettings

Seconds = Annotated[float, Field(gt=0, le=300)]


class ClientSettings(LayeredSettings):
    model_config = SettingsConfigDict(env_prefix="QUANTCORE_CLIENT_", frozen=True)

    origin: HttpUrl = HttpUrl("https://127.0.0.1:8000")
    allow_test_http: bool = False
    database: Path = Path("data/client.sqlite3")
    connect_timeout_seconds: Seconds = 3
    io_timeout_seconds: Seconds = 5
    retry_attempts: Annotated[int, Field(ge=1, le=6)] = 3
    retry_initial_seconds: Seconds = 0.25
    retry_max_seconds: Seconds = 2
    retry_budget_seconds: Seconds = 5
    response_limit_bytes: Annotated[int, Field(ge=1024, le=8388608)] = 2097152
    personal_cache_seconds: Annotated[int, Field(ge=1, le=86400)] = 600
    max_outbox: Annotated[int, Field(ge=1, le=10000)] = 1000
    flush_limit: Annotated[int, Field(ge=1, le=200)] = 50
    sqlite_busy_timeout_seconds: Seconds = 2
    locale: Locale = "en"
    fallback_locale: Locale = "en"
    locale_dir: Path | None = None

    @model_validator(mode="after")
    def check_origin_and_retry(self) -> Self:
        url = self.origin
        if (
            url.path not in ("", "/")
            or any(
                value is not None for value in (url.username, url.password, url.query, url.fragment)
            )
            or url.scheme == "http"
            and (not self.allow_test_http or url.host not in ("127.0.0.1", "[::1]"))
            or self.retry_initial_seconds > self.retry_max_seconds
        ):
            raise ValueError("INVALID_CLIENT_CONFIGURATION")
        return self
