"""Financial OHLCV observations with exact amounts and explicit availability."""

from datetime import UTC, datetime, timedelta
from typing import Self

from pydantic import StrictBool, model_validator

from quantcore.core.enums import Resolution
from quantcore.core.models import Amount, DataProvenance, DomainModel, Id, Instant, Revision

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
BAR_PERIODS = {Resolution.HOURLY: timedelta(hours=1), Resolution.DAILY: timedelta(days=1)}


def aligned(time: datetime, timeframe: Resolution) -> bool:
    return (time - _EPOCH) % BAR_PERIODS[timeframe] == timedelta(0)


class MarketBar(DomainModel):
    source_id: Id
    market_segment_id: Id
    instrument_id: Id
    timeframe: Resolution
    open_time: Instant
    close_time: Instant
    open: Amount
    high: Amount
    low: Amount
    close: Amount
    volume: Amount
    quote_currency: Id
    volume_unit: Id
    is_closed: StrictBool
    received_at: Instant
    available_at: Instant
    revision: Revision | None = None
    provenance: DataProvenance

    @model_validator(mode="after")
    def check_bar(self) -> Self:
        if (
            not aligned(self.open_time, self.timeframe)
            or self.close_time - self.open_time != BAR_PERIODS[self.timeframe]
        ):
            raise ValueError("свеча должна соответствовать границам таймфрейма UTC")
        if not (
            0 < self.low <= min(self.open, self.close) <= max(self.open, self.close) <= self.high
        ):
            raise ValueError("недопустимый диапазон OHLC")
        if (
            self.received_at < self.open_time
            or self.available_at < self.received_at
            or (self.is_closed and self.received_at < self.close_time)
            or self.source_id != self.provenance.source_id
            or self.received_at != self.provenance.received_at
        ):
            raise ValueError("несогласованное время или происхождение свечи")
        return self
