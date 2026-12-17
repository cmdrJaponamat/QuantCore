"""Research series, evaluation settings and typed statistical reports."""

from datetime import timedelta
from enum import StrEnum
from typing import Self
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from pydantic import Field, FiniteFloat, model_validator

from quantcore.core.bars import MarketBar
from quantcore.core.enums import Completeness, DataQualityStatus, PriceDomain
from quantcore.core.models import (
    Amount,
    Count,
    DomainModel,
    Id,
    Instant,
    Revision,
    SignedAmount,
)


class ReturnKind(StrEnum):
    ABSOLUTE = "ABSOLUTE"
    RELATIVE = "RELATIVE"
    LOG = "LOG"


class Seasonality(StrEnum):
    WEEKDAY = "WEEKDAY"
    HOUR = "HOUR"


class SeriesSpec(DomainModel):
    series_id: Id
    market_class: Id
    market_id: Id
    market_segment_id: Id
    instrument_id: Id
    variant_id: Id | None = None
    source_id: Id
    price_semantics: Id
    price_metric: Id
    price_domain: PriceDomain = PriceDomain.POSITIVE
    price_unit: Id
    quote_currency: Id
    timeframe: Id
    aggregation_method: Id | None = None
    aggregation_version: Id | None = None
    calendar_id: Id
    session_timezone: Id = "UTC"
    max_age: timedelta = Field(gt=timedelta(0))
    liquidity_metric: Id | None = None
    liquidity_unit: Id | None = None
    minimum_liquidity: Amount | None = None

    @model_validator(mode="after")
    def check_conventions(self) -> Self:
        try:
            ZoneInfo(self.session_timezone)
        except (ValueError, ZoneInfoNotFoundError) as error:
            raise ValueError("invalid_session_timezone") from error
        if (self.liquidity_metric is None) != (self.liquidity_unit is None) or (
            self.minimum_liquidity is not None and self.liquidity_metric is None
        ):
            raise ValueError("liquidity_requires_units")
        return self

    @property
    def absolute_unit(self) -> tuple[str, str, str, str]:
        return self.price_semantics, self.price_metric, self.price_unit, self.quote_currency


class PriceObservation(DomainModel):
    observed_at: Instant
    available_at: Instant
    price: SignedAmount | None
    provenance_id: Id
    usage_policy_id: Id
    revision: Revision | None = None
    quality: DataQualityStatus = DataQualityStatus.UNKNOWN
    liquidity: Amount | None = None
    expires_at: Instant | None = None

    @model_validator(mode="after")
    def check_availability(self) -> Self:
        if self.available_at < self.observed_at:
            raise ValueError("availability_precedes_observation")
        return self


class PriceSeries(DomainModel):
    spec: SeriesSpec
    observations: tuple[PriceObservation, ...]

    @model_validator(mode="after")
    def check_observations(self) -> Self:
        for point in self.observations:
            if point.liquidity is not None and self.spec.liquidity_unit is None:
                raise ValueError("liquidity_requires_units")
            if point.price is not None and (
                (self.spec.price_domain == PriceDomain.POSITIVE and point.price <= 0)
                or (self.spec.price_domain == PriceDomain.NON_NEGATIVE and point.price < 0)
            ):
                raise ValueError("price_outside_series_domain")
        return self

    @classmethod
    def from_bars(cls, spec: SeriesSpec, bars: tuple[MarketBar, ...]) -> Self:
        """Project one homogeneous bar series without manufacturing availability or volume."""
        observations = []
        for bar in bars:
            if (
                bar.source_id != spec.source_id
                or bar.market_segment_id != spec.market_segment_id
                or bar.instrument_id != spec.instrument_id
                or bar.instrument_variant_id != spec.variant_id
                or bar.price_semantics != spec.price_semantics
                or bar.price_metric != spec.price_metric
                or bar.price_domain != spec.price_domain
                or bar.quote_currency != spec.quote_currency
                or bar.timeframe != spec.timeframe
                or bar.aggregation_method != spec.aggregation_method
                or bar.aggregation_version != spec.aggregation_version
            ):
                raise ValueError("incompatible_bar_series")
            if not bar.is_closed:
                continue
            if spec.liquidity_metric is not None and (
                spec.liquidity_metric != "traded_volume"
                or (bar.volume is not None and bar.volume_unit != spec.liquidity_unit)
            ):
                raise ValueError("incompatible_bar_liquidity")
            observations.append(
                PriceObservation(
                    observed_at=bar.close_time,
                    available_at=bar.available_at,
                    price=bar.close,
                    provenance_id=bar.provenance.provenance_id,
                    usage_policy_id=bar.provenance.usage_policy_id,
                    revision=bar.revision,
                    quality=(
                        DataQualityStatus.INCOMPLETE
                        if bar.completeness == Completeness.PARTIAL
                        else DataQualityStatus.UNKNOWN
                    ),
                    liquidity=bar.volume if spec.liquidity_metric else None,
                    expires_at=bar.expires_at,
                )
            )
        return cls(spec=spec, observations=tuple(observations))


class ResearchPlan(DomainModel):
    # A caller supplies the decision calendar, including expected slots without observations.
    cutoffs: tuple[Instant, ...]
    holdout_start: Instant
    as_of: Instant
    return_kind: ReturnKind = ReturnKind.LOG
    seasonality: Seasonality = Seasonality.WEEKDAY
    lags: tuple[int, ...] = (1, 2, 5)
    volatility_window: int = Field(default=10, ge=2)
    shock_window: int = Field(default=20, ge=2)
    shock_z: FiniteFloat = Field(default=3.0, gt=0)
    recovery_steps: int = Field(default=20, ge=1)
    alpha: FiniteFloat = Field(default=0.05, gt=0, lt=1)
    block_size: int = Field(default=5, ge=2)
    bootstrap_draws: int = Field(default=499, ge=99, le=9_999)
    seed: int = 0

    @model_validator(mode="after")
    def check_design(self) -> Self:
        if not self.cutoffs or any(a >= b for a, b in zip(self.cutoffs, self.cutoffs[1:])):
            raise ValueError("cutoffs_must_be_strictly_increasing")
        if not self.lags or tuple(sorted(set(self.lags))) != self.lags or self.lags[0] < 1:
            raise ValueError("lags_must_be_positive_and_increasing")
        return self


class SampleStatus(StrEnum):
    OBSERVED = "OBSERVED"
    UNAVAILABLE = "UNAVAILABLE"
    STALE = "STALE"
    REPEATED = "REPEATED"
    EXPIRED = "EXPIRED"
    MISSING_PRICE = "MISSING_PRICE"
    QUALITY_REJECTED = "QUALITY_REJECTED"
    LIQUIDITY_REJECTED = "LIQUIDITY_REJECTED"


class Sample(DomainModel):
    cutoff: Instant
    status: SampleStatus
    observation: PriceObservation | None = None


class Distribution(DomainModel):
    count: Count
    mean: FiniteFloat | None = None
    std_dev: FiniteFloat | None = None
    median: FiniteFloat | None = None
    p05: FiniteFloat | None = None
    p95: FiniteFloat | None = None


class LagEstimate(DomainModel):
    lag: Count
    pairs: Count
    correlation: FiniteFloat | None


class SeasonalBucket(DomainModel):
    bucket: Count
    returns: Distribution


class ShockStatus(StrEnum):
    RECOVERED = "RECOVERED"
    NOT_RECOVERED = "NOT_RECOVERED"
    CENSORED = "CENSORED"


class Shock(DomainModel):
    detected_at: Instant
    z_score: FiniteFloat
    reference_price: SignedAmount
    status: ShockStatus
    evaluated_through: Instant
    recovered_at: Instant | None = None


class InstrumentReport(DomainModel):
    spec: SeriesSpec
    samples: tuple[Sample, ...]
    returns: tuple[FiniteFloat | None, ...]
    undefined_returns: Count
    distribution: Distribution
    rolling_volatility: tuple[FiniteFloat | None, ...]
    autocorrelation: tuple[LagEstimate, ...]
    volatility_clustering: tuple[LagEstimate, ...]
    level_slope_per_slot: FiniteFloat | None
    level_vs_next_change: LagEstimate
    seasonality: tuple[SeasonalBucket, ...]
    shocks: tuple[Shock, ...]


class ComparisonScope(StrEnum):
    SAME_MARKET = "SAME_MARKET"
    SAME_CLASS = "SAME_CLASS"
    CROSS_CLASS = "CROSS_CLASS"


class InferenceStatus(StrEnum):
    ESTIMATED = "ESTIMATED"
    UNDEFINED = "UNDEFINED"
    GAPPED = "GAPPED"
    TOO_FEW_BLOCKS = "TOO_FEW_BLOCKS"
    DEGENERATE_BOOTSTRAP = "DEGENERATE_BOOTSTRAP"
    INCOMPATIBLE_UNIT = "INCOMPATIBLE_UNIT"


class CorrelationEstimate(DomainModel):
    pairs: Count
    coefficient: FiniteFloat | None = None
    inference: InferenceStatus
    confidence_interval: tuple[FiniteFloat, FiniteFloat] | None = None
    p_value: FiniteFloat | None = None
    adjusted_p_value: FiniteFloat | None = None
    significant: bool | None = None


class PairReport(DomainModel):
    left_id: Id
    right_id: Id
    scope: ComparisonScope
    correlation: CorrelationEstimate
    partial_correlation: CorrelationEstimate | None = None


class ClassSummary(DomainModel):
    market_class: Id
    instruments: Count
    instruments_with_returns: Count
    return_count: Count
    instrument_weighted_mean: FiniteFloat | None = None
    instrument_weighted_volatility: FiniteFloat | None = None


class ResearchReport(DomainModel):
    method_version: Id = "1"
    plan: ResearchPlan
    factor: InstrumentReport | None
    hypothesis_count: Count
    instruments: tuple[InstrumentReport, ...]
    pairs: tuple[PairReport, ...]
    classes: tuple[ClassSummary, ...]
