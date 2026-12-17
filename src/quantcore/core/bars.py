"""Versioned market price observations with explicit price and volume semantics."""

from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Self

from pydantic import Field, StrictBool, model_validator

from quantcore.core.enums import Completeness, PriceDomain, Resolution
from quantcore.core.models import (
    Amount,
    Count,
    DataProvenance,
    DataUsagePolicy,
    DomainModel,
    Id,
    Instant,
    Revision,
    SignedAmount,
)

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
BAR_PERIODS = {
    Resolution.MINUTE: timedelta(minutes=1),
    Resolution.HOURLY: timedelta(hours=1),
    Resolution.DAILY: timedelta(days=1),
}


class PriceSemantics(StrEnum):
    TRADE_BASED = "TRADE_BASED"
    OFFER_BASED = "OFFER_BASED"


class StandardPriceMetric(StrEnum):
    EXECUTED_TRADE = "executed_trade_price"
    MINIMUM_OFFER = "minimum_offer_price"
    MEDIAN_OFFER = "median_offer_price"
    CALCULATED_MARKET = "calculated_market_price"


def aligned(time: datetime, timeframe: Resolution) -> bool:
    return timeframe in BAR_PERIODS and (time - _EPOCH) % BAR_PERIODS[timeframe] == timedelta(0)


class BarInputKind(StrEnum):
    MARKET_BAR = "MARKET_BAR"
    OFFER = "OFFER"
    OFFER_HISTORY = "OFFER_HISTORY"
    EXTERNAL = "EXTERNAL"


class BarOrigin(StrEnum):
    EXTERNAL = "EXTERNAL"
    QUANTCORE = "QUANTCORE"


class BarInput(DomainModel):
    """Stable reference, availability and applicable policy for a contributing observation."""

    observation_id: Id
    kind: BarInputKind = Field(
        default=BarInputKind.MARKET_BAR, exclude_if=lambda value: value == BarInputKind.MARKET_BAR
    )
    revision: Revision | None = None
    provenance: DataProvenance
    available_at: Instant
    usage_policy: DataUsagePolicy
    expires_at: Instant | None = Field(default=None, exclude_if=lambda value: value is None)

    @model_validator(mode="after")
    def check_origin(self) -> Self:
        if (
            self.available_at < self.provenance.received_at
            or self.usage_policy.source_id != self.provenance.source_id
            or self.usage_policy.usage_policy_id != self.provenance.usage_policy_id
        ):
            raise ValueError("несогласованное происхождение исходного наблюдения")
        return self


class MarketBar(DomainModel):
    source_id: Id
    market_segment_id: Id
    instrument_id: Id
    timeframe: Resolution
    open_time: Instant
    close_time: Instant
    open: SignedAmount
    high: SignedAmount
    low: SignedAmount
    close: SignedAmount
    volume: Amount | None = None
    price_domain: PriceDomain = Field(
        default=PriceDomain.POSITIVE, exclude_if=lambda value: value == PriceDomain.POSITIVE
    )
    quote_currency: Id
    volume_unit: Id | None = None
    is_closed: StrictBool
    received_at: Instant
    available_at: Instant
    revision: Revision | None = None
    provenance: DataProvenance
    instrument_variant_id: Id | None = None
    price_semantics: PriceSemantics | None = None
    price_metric: Id | None = None
    aggregation_method: Id | None = None
    aggregation_version: Id | None = None
    observation_count: Count | None = Field(default=None, ge=1)
    coverage: Amount | None = Field(default=None, le=1)
    completeness: Completeness = Completeness.UNKNOWN
    inputs: tuple[BarInput, ...] = ()
    origin: BarOrigin | None = Field(default=None, exclude=True)
    observation_id: Id | None = Field(default=None, exclude=True)
    expires_at: Instant | None = Field(default=None, exclude_if=lambda value: value is None)

    @property
    def calculation_origin(self) -> BarOrigin:
        return BarOrigin.QUANTCORE if self.inputs else BarOrigin.EXTERNAL

    @property
    def requires_derived_permission(self) -> bool:
        return bool(self.inputs or self.aggregation_method is not None)

    @property
    def series_dimensions(self) -> tuple:
        return (
            self.instrument_variant_id,
            self.quote_currency,
            self.price_semantics,
            self.price_metric,
            self.aggregation_method,
            self.price_domain,
        )

    @model_validator(mode="after")
    def check_bar(self) -> Self:
        if (
            not aligned(self.open_time, self.timeframe)
            or self.close_time - self.open_time != BAR_PERIODS[self.timeframe]
        ):
            raise ValueError("свеча должна соответствовать границам таймфрейма UTC")
        if (
            not self.low <= min(self.open, self.close) <= max(self.open, self.close) <= self.high
            or (self.observation_count == 1 and self.low != self.high)
            or (self.price_domain == PriceDomain.POSITIVE and self.low <= 0)
            or (self.price_domain == PriceDomain.NON_NEGATIVE and self.low < 0)
        ):
            raise ValueError("недопустимый диапазон OHLC")
        if (
            self.received_at < self.open_time
            or self.available_at < self.received_at
            or (self.is_closed and self.received_at < self.close_time)
            or self.source_id != self.provenance.source_id
            or self.received_at != self.provenance.received_at
            or any(item.available_at > self.available_at for item in self.inputs)
        ):
            raise ValueError("несогласованное время или происхождение свечи")
        if (
            (self.price_semantics is None) != (self.price_metric is None)
            or (
                self.price_metric == StandardPriceMetric.EXECUTED_TRADE
                and self.price_semantics != PriceSemantics.TRADE_BASED
            )
            or (
                self.price_metric
                in (StandardPriceMetric.MINIMUM_OFFER, StandardPriceMetric.MEDIAN_OFFER)
                and self.price_semantics != PriceSemantics.OFFER_BASED
            )
        ):
            raise ValueError("ценовой показатель не соответствует семантике цены")
        if self.volume is not None and self.volume_unit is None:
            raise ValueError("подтверждённому торговому объёму нужна единица измерения")
        if (
            (self.origin is not None and self.origin != self.calculation_origin)
            or (self.aggregation_version is not None and self.aggregation_method is None)
            or (self.inputs and not (self.aggregation_method and self.aggregation_version))
            or len(
                {
                    (
                        i.kind,
                        i.provenance.source_id,
                        i.provenance.response_id,
                        i.observation_id,
                        i.revision,
                    )
                    for i in self.inputs
                }
            )
            != len(self.inputs)
        ):
            raise ValueError("несогласованные метаданные агрегации")
        return self
