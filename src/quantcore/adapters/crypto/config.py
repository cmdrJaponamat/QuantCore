"""Configuration for the audited public spot adapters."""

from typing import Self

from pydantic import PositiveInt, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from quantcore.core.enums import Resolution
from quantcore.core.models import Id


class CCXTSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="QUANTCORE_CCXT_", env_file=".env", extra="ignore", hide_input_in_errors=True
    )

    exchange_id: Id = "kraken"
    symbols: tuple[Id, ...] = ("BTC/USD", "ETH/USD")
    quote_currency: Id = "USD"
    timeframes: tuple[Resolution, ...] = (Resolution.HOURLY,)
    timeout_ms: PositiveInt = 10000
    limit: PositiveInt = 5
    max_candles: PositiveInt = 720
    max_series_per_run: PositiveInt = 4

    @model_validator(mode="after")
    def check_scope(self) -> Self:
        if (
            not self.symbols
            or not self.timeframes
            or len(set(self.symbols)) != len(self.symbols)
            or len(set(self.timeframes)) != len(self.timeframes)
            or len(self.symbols) * len(self.timeframes) > self.max_series_per_run
            or self.limit > self.max_candles
        ):
            raise ValueError("проверьте список инструментов, таймфреймы и лимиты запросов")
        return self
