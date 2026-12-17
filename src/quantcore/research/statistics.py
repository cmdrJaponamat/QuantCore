"""Descriptive statistics over a chronological, already sampled research series."""

from collections import defaultdict, deque
from collections.abc import Iterable, Sequence
from decimal import Decimal
from math import isfinite, log1p
from statistics import StatisticsError, correlation, linear_regression, mean, stdev
from zoneinfo import ZoneInfo

from quantcore.research.models import (
    Distribution,
    InstrumentReport,
    LagEstimate,
    ResearchPlan,
    ReturnKind,
    Sample,
    SeasonalBucket,
    Seasonality,
    SeriesSpec,
    Shock,
    ShockStatus,
)


def finite(value: float) -> float | None:
    return value if isfinite(value) else None


def price_change(old: Decimal, new: Decimal, kind: ReturnKind) -> float | None:
    delta = new - old
    if kind == ReturnKind.ABSOLUTE:
        return finite(float(delta))
    if old <= 0 or new <= 0:
        return None
    relative = float(delta / old)
    if kind == ReturnKind.RELATIVE:
        return finite(relative)
    # Near zero use log1p. Very large moves use Decimal logs before narrowing.
    if relative <= -1 or not isfinite(relative):
        return finite(float(new.ln() - old.ln()))
    return log1p(relative)


def percentile(ordered: Sequence[float], fraction: float) -> float:
    index = (len(ordered) - 1) * fraction
    lower = int(index)
    remainder = index - lower
    return ordered[lower] * (1 - remainder) + ordered[min(lower + 1, len(ordered) - 1)] * remainder


def describe(values: Iterable[float]) -> Distribution:
    ordered = sorted(values)
    if not ordered:
        return Distribution(count=0)
    return Distribution(
        count=len(ordered),
        mean=finite(mean(ordered)),
        std_dev=finite(stdev(ordered)) if len(ordered) >= 2 else None,
        median=percentile(ordered, 0.5),
        p05=percentile(ordered, 0.05),
        p95=percentile(ordered, 0.95),
    )


def pearson(left: Sequence[float], right: Sequence[float]) -> float | None:
    scale_left = max(map(abs, left))
    scale_right = max(map(abs, right))
    if not scale_left or not scale_right:
        return None
    try:
        coefficient = correlation(
            [value / scale_left for value in left], [value / scale_right for value in right]
        )
    except StatisticsError:
        return None
    return max(-1.0, min(1.0, coefficient)) if isfinite(coefficient) else None


def lag_estimate(
    left: Sequence[float | None], right: Sequence[float | None], lag: int
) -> LagEstimate:
    # Track consecutive valid slots rather than forming lags over a compressed series.
    pairs = []
    consecutive = 0
    for index, (x, y) in enumerate(zip(left, right, strict=True)):
        if y is None:
            consecutive = 0
            continue
        consecutive += 1
        if index >= lag and consecutive >= lag and left[index - lag] is not None:
            pairs.append((left[index - lag], y))
    coefficient = pearson(*zip(*pairs, strict=True)) if len(pairs) > 1 else None
    return LagEstimate(lag=lag, pairs=len(pairs), correlation=coefficient)


def _rolling_volatility(returns: Sequence[float | None], window: int) -> tuple[float | None, ...]:
    values: deque[float] = deque(maxlen=window)
    result = []
    for value in returns:
        if value is None:
            values.clear()
        else:
            values.append(value)
        result.append(finite(stdev(values)) if len(values) == window else None)
    return tuple(result)


def _recovery(
    prices: Sequence[Decimal | None],
    start: int,
    horizon: int,
    reference: Decimal,
    upward: bool,
) -> tuple[ShockStatus, int]:
    for step in range(1, horizon + 1):
        index = start + step
        if index >= len(prices) or (price := prices[index]) is None:
            return ShockStatus.CENSORED, index - 1
        if (upward and price <= reference) or (not upward and price >= reference):
            return ShockStatus.RECOVERED, index
    return ShockStatus.NOT_RECOVERED, start + horizon


def _shocks(
    samples: tuple[Sample, ...],
    prices: Sequence[Decimal | None],
    returns: tuple[float | None, ...],
    plan: ResearchPlan,
) -> tuple[Shock, ...]:
    history: deque[float] = deque(maxlen=plan.shock_window)
    result = []
    for index, value in enumerate(returns):
        if value is None:
            history.clear()
            continue
        if len(history) == plan.shock_window:
            sigma = stdev(history)
            reference = prices[index - 1]
            current = prices[index]
            score = finite((value - mean(history)) / sigma) if sigma else None
            if (
                score is not None
                and abs(score) >= plan.shock_z
                and reference is not None
                and current is not None
                and current != reference
            ):
                status, through = _recovery(
                    prices, index, plan.recovery_steps, reference, current > reference
                )
                evaluated_at = samples[through].cutoff
                result.append(
                    Shock(
                        detected_at=samples[index].cutoff,
                        z_score=score,
                        reference_price=reference,
                        status=status,
                        evaluated_through=evaluated_at,
                        recovered_at=evaluated_at if status == ShockStatus.RECOVERED else None,
                    )
                )
        history.append(value)
    return tuple(result)


def _trend(prices: Sequence[Decimal | None]) -> tuple[float | None, LagEstimate]:
    first = next((price for price in prices if price is not None), None)
    relative_levels = [
        finite(float(price - first)) if first is not None and price is not None else None
        for price in prices
    ]
    levels = [(i, price) for i, price in enumerate(relative_levels) if price is not None]
    slope = finite(linear_regression(*zip(*levels, strict=True)).slope) if len(levels) > 1 else None
    changes = [None]
    for old, new in zip(prices, prices[1:]):
        changes.append(finite(float(new - old)) if new is not None and old is not None else None)
    return slope, lag_estimate(relative_levels, changes, 1)


def instrument_report(
    spec: SeriesSpec, samples: tuple[Sample, ...], plan: ResearchPlan
) -> InstrumentReport:
    prices = [sample.observation.price if sample.observation else None for sample in samples]
    changes: list[float | None] = [None] if samples else []
    undefined_returns = 0
    for old, new in zip(prices, prices[1:]):
        if old is None or new is None:
            changes.append(None)
            continue
        change = price_change(old, new, plan.return_kind)
        undefined_returns += change is None
        changes.append(change)
    returns = tuple(changes)
    zone = ZoneInfo(spec.session_timezone)
    buckets: dict[int, list[float]] = defaultdict(list)
    for sample, value in zip(samples, returns, strict=True):
        if value is not None and sample.observation is not None:
            local = sample.observation.observed_at.astimezone(zone)
            key = local.weekday() if plan.seasonality == Seasonality.WEEKDAY else local.hour
            buckets[key].append(value)
    magnitudes = tuple(abs(value) if value is not None else None for value in returns)
    slope, reversion = _trend(prices)
    return InstrumentReport(
        spec=spec,
        samples=samples,
        returns=returns,
        undefined_returns=undefined_returns,
        distribution=describe(value for value in returns if value is not None),
        rolling_volatility=_rolling_volatility(returns, plan.volatility_window),
        autocorrelation=tuple(lag_estimate(returns, returns, lag) for lag in plan.lags),
        volatility_clustering=tuple(lag_estimate(magnitudes, magnitudes, lag) for lag in plan.lags),
        level_slope_per_slot=slope,
        level_vs_next_change=reversion,
        seasonality=tuple(
            SeasonalBucket(bucket=key, returns=describe(values))
            for key, values in sorted(buckets.items())
        ),
        shocks=_shocks(samples, prices, returns, plan),
    )
