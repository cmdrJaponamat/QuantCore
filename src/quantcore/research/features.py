"""Versioned causal features over the TASK-028 price series contract."""

from datetime import UTC, datetime
from decimal import Decimal
from hashlib import sha256
from math import cos, pi, sin
from statistics import mean, median, stdev
from zoneinfo import ZoneInfo

from pydantic import Field, FiniteFloat

from quantcore.core.models import DomainModel, Id, Instant
from quantcore.research.analysis import _sample_status
from quantcore.research.models import (
    PriceObservation,
    PriceSeries,
    ReturnKind,
    SampleStatus,
    SeriesSpec,
)
from quantcore.research.statistics import finite, price_change


class FeatureConfig(DomainModel):
    definition_version: Id = "market-features-v1"
    window: int = Field(default=5, ge=2, le=500)
    rsi_window: int = Field(default=14, ge=2, le=500)
    regime_window: int = Field(default=10, ge=2, le=500)
    shock_threshold: float = Field(default=3.0, gt=0)

    @property
    def definition_id(self) -> str:
        return sha256(self.model_dump_json().encode()).hexdigest()


class FeatureRow(DomainModel):
    series_id: Id
    definition_id: Id
    cutoff: Instant
    status: SampleStatus
    observed_at: Instant | None = None
    available_at: Instant | None = None
    provenance_id: Id | None = None
    usage_policy_id: Id | None = None
    values: dict[str, FiniteFloat | None]


def _window[T](values: list[T | None], size: int) -> list[T] | None:
    if len(values) < size or any(value is None for value in values[-size:]):
        return None
    return [value for value in values[-size:] if value is not None]


def _stdev(values: list[float] | None) -> float | None:
    return finite(stdev(values)) if values and len(values) >= 2 else None


class FeatureEngine:
    """Advance one homogeneous series through strictly increasing decision cutoffs."""

    def __init__(
        self, series: PriceSeries, config: FeatureConfig, *, as_of: datetime | None = None
    ) -> None:
        self.spec: SeriesSpec = series.spec
        self.config = config
        self.as_of = as_of or datetime.now(UTC)
        if self.as_of.utcoffset() is None:
            raise ValueError("as_of_requires_timezone")
        self._pending = iter(
            sorted(
                series.observations, key=lambda p: (p.available_at, p.observed_at, p.revision or 0)
            )
        )
        self._next = next(self._pending, None)
        self._versions: dict[tuple[datetime, int], PriceObservation] = {}
        self._latest: PriceObservation | None = None
        self._previous_observed_at: datetime | None = None
        self._last_cutoff: datetime | None = None
        self._prices: list[Decimal | None] = []
        self._returns: list[float | None] = []
        self._liquidity: list[float | None] = []

    def advance(self, cutoff: datetime) -> FeatureRow:
        if (
            cutoff.utcoffset() is None
            or cutoff > self.as_of
            or (self._last_cutoff is not None and cutoff <= self._last_cutoff)
        ):
            raise ValueError("cutoffs_must_be_aware_and_increasing")
        self._last_cutoff = cutoff
        while self._next is not None and self._next.available_at <= cutoff:
            point = self._next
            key = point.observed_at, point.revision or 0
            prior = self._versions.get(key)
            if prior is not None and prior != point:
                raise ValueError("conflicting_observation_revision")
            self._versions[key] = point
            if self._latest is None or key > (
                self._latest.observed_at,
                self._latest.revision or 0,
            ):
                self._latest = point
            self._next = next(self._pending, None)
        point = self._latest
        if point is None:
            status = SampleStatus.UNAVAILABLE
        else:
            status = _sample_status(
                point, self.spec, cutoff, self.as_of, self._previous_observed_at
            )
            self._previous_observed_at = point.observed_at
        price = point.price if point and status == SampleStatus.OBSERVED else None
        previous = self._prices[-1] if self._prices else None
        relative = (
            price_change(previous, price, ReturnKind.RELATIVE)
            if price is not None and previous is not None
            else None
        )
        log_return = (
            price_change(previous, price, ReturnKind.LOG)
            if price is not None and previous is not None
            else None
        )
        self._prices.append(price)
        self._returns.append(log_return)
        self._liquidity.append(
            float(point.liquidity)
            if point and status == SampleStatus.OBSERVED and point.liquidity is not None
            else None
        )
        values = self._values(point, status, cutoff, relative, log_return)
        return FeatureRow(
            series_id=self.spec.series_id,
            definition_id=self.config.definition_id,
            cutoff=cutoff,
            status=status,
            observed_at=point.observed_at if point else None,
            available_at=point.available_at if point else None,
            provenance_id=point.provenance_id if point else None,
            usage_policy_id=point.usage_policy_id if point else None,
            values=values,
        )

    def _values(
        self,
        point: PriceObservation | None,
        status: SampleStatus,
        cutoff: datetime,
        relative: float | None,
        log_return: float | None,
    ) -> dict[str, float | None]:
        window = self.config.window
        price_window = _window(self._prices, window)
        prices = [float(value) for value in price_window] if price_window else None
        returns = _window(self._returns, window)
        exact_price = self._prices[-1]
        price = float(exact_price) if exact_price is not None else None
        average = mean(prices) if prices else None
        deviation = _stdev(prices)
        momentum = (
            float(exact_price / self._prices[-window - 1] - 1)
            if exact_price is not None
            and len(self._prices) > window
            and self._prices[-window - 1] not in (None, 0)
            and _window(self._prices, window + 1)
            else None
        )
        recent = _window(self._returns, self.config.rsi_window)
        rsi = None
        if recent:
            gains = sum(max(value, 0) for value in recent)
            losses = sum(max(-value, 0) for value in recent)
            if not losses and gains:
                rsi = 100.0
            elif not gains and losses:
                rsi = 0.0
            else:
                rsi = 100 * gains / (gains + losses) if gains + losses else 50.0
        regime = None
        size = self.config.regime_window
        if len(self._returns) >= 2 * size:
            first = _window(self._returns[:-size], size)
            second = _window(self._returns, size)
            base, current = _stdev(first), _stdev(second)
            if base and current is not None:
                regime = current / base
        shock = None
        if log_return is not None:
            history = _window(self._returns[:-1], size)
            sigma = _stdev(history)
            if sigma:
                shock = (log_return - mean(history)) / sigma
        observed_local = (
            point.observed_at.astimezone(ZoneInfo(self.spec.session_timezone)) if point else None
        )
        weekday = observed_local.weekday() if observed_local else None
        hour = observed_local.hour if observed_local else None
        liquidity = _window(self._liquidity, window)
        coverage = sum(value is not None for value in self._prices[-window:]) / min(
            len(self._prices), window
        )
        result = {
            "return_relative_1": relative,
            "return_log_1": log_return,
            "sma_ratio": price / average - 1 if price is not None and average else None,
            "price_zscore": (price - average) / deviation
            if price is not None and average is not None and deviation
            else None,
            "momentum": momentum,
            "rsi": rsi,
            "return_mean": mean(returns) if returns else None,
            "return_std": _stdev(returns),
            "return_median": median(returns) if returns else None,
            "return_min": min(returns) if returns else None,
            "return_max": max(returns) if returns else None,
            "volatility": _stdev(returns),
            "regime_vol_ratio": regime,
            "shock_zscore": shock,
            "shock_candidate": float(abs(shock) >= self.config.shock_threshold)
            if shock is not None
            else None,
            "weekday_sin": sin(2 * pi * weekday / 7)
            if weekday is not None and status == SampleStatus.OBSERVED
            else None,
            "weekday_cos": cos(2 * pi * weekday / 7)
            if weekday is not None and status == SampleStatus.OBSERVED
            else None,
            "hour_sin": sin(2 * pi * hour / 24)
            if hour is not None and status == SampleStatus.OBSERVED
            else None,
            "hour_cos": cos(2 * pi * hour / 24)
            if hour is not None and status == SampleStatus.OBSERVED
            else None,
            "coverage": coverage,
            "missing_count": float(sum(value is None for value in self._prices[-window:])),
            "age_seconds": (cutoff - point.observed_at).total_seconds() if point else None,
            "quality_known": float(point.quality.value != "UNKNOWN") if point else None,
            "liquidity_ratio": self._liquidity[-1] / mean(liquidity)
            if liquidity and mean(liquidity)
            else None,
        }
        return {key: finite(value) if value is not None else None for key, value in result.items()}


def compute_features(
    series: PriceSeries,
    cutoffs: tuple[datetime, ...],
    config: FeatureConfig | None = None,
    *,
    as_of: datetime | None = None,
) -> tuple[FeatureRow, ...]:
    engine = FeatureEngine(series, config or FeatureConfig(), as_of=as_of)
    return tuple(engine.advance(cutoff) for cutoff in cutoffs)
