"""Configuration for the audited public spot adapters."""

from typing import Annotated, Literal, Self

from pydantic import Field, PositiveInt, model_validator
from pydantic_settings import SettingsConfigDict

from quantcore.adapters.crypto.constants import KRAKEN_HISTORY_LIMIT
from quantcore.core.enums import Resolution
from quantcore.core.models import Id
from quantcore.settings_sources import LayeredSettings


class CCXTSettings(LayeredSettings):
    model_config = SettingsConfigDict(env_prefix="QUANTCORE_CCXT_")

    exchange_id: Literal["kraken"] = "kraken"
    symbols: tuple[Id, ...] = ("BTC/USD", "ETH/USD")
    quote_currency: Id = "USD"
    timeframes: tuple[Resolution, ...] = (Resolution.HOURLY,)
    timeout_ms: PositiveInt = 10000
    limit: PositiveInt = 5
    max_candles: Annotated[int, Field(gt=0, le=KRAKEN_HISTORY_LIMIT)] = KRAKEN_HISTORY_LIMIT
    max_series_per_run: PositiveInt = 4

    @model_validator(mode="after")
    def check_scope(self) -> Self:
        if (
            not self.symbols
            or not self.timeframes
            or any(
                timeframe not in (Resolution.HOURLY, Resolution.DAILY)
                for timeframe in self.timeframes
            )
            or len(set(self.symbols)) != len(self.symbols)
            or len(set(self.timeframes)) != len(self.timeframes)
            or len(self.symbols) * len(self.timeframes) > self.max_series_per_run
            or self.limit > self.max_candles
        ):
            raise ValueError("проверьте список инструментов, таймфреймы и лимиты запросов")
        return self
