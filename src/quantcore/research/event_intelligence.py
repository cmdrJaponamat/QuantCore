"""Time-safe primitives for descriptive event research."""

from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from math import sqrt


@dataclass(frozen=True)
class ReleaseValue:
    series: str
    period: str
    units: str
    value: Decimal
    available_at: datetime


def release_surprise(
    actual: ReleaseValue, expectations: tuple[ReleaseValue, ...]
) -> Decimal | None:
    """Compare with the last eligible expectation in the same units and target period."""
    if actual.available_at.utcoffset() is None or any(
        item.available_at.utcoffset() is None for item in expectations
    ):
        raise ValueError("RELEASE_REQUIRES_AWARE_TIMESTAMPS")
    candidates = [
        item
        for item in expectations
        if (item.series, item.period, item.units) == (actual.series, actual.period, actual.units)
        and item.available_at < actual.available_at
    ]
    if not candidates:
        return None
    latest = max(item.available_at for item in candidates)
    values = {item.value for item in candidates if item.available_at == latest}
    return actual.value - values.pop() if len(values) == 1 else None


def path_outcomes(returns: tuple[float, ...], large_cutoff: float) -> tuple[float, ...]:
    """Recovery fraction censored at the horizon, measured from the first movement."""
    total = sum(returns)
    recovery = None
    cumulative = returns[0]
    for index, r in enumerate(returns[1:], 1):
        cumulative += r
        if returns[0] and cumulative * returns[0] <= 0:
            recovery = index
            break
    return (
        float(total > 0),
        abs(total),
        float(abs(total) > large_cutoff),
        sqrt(sum(r * r for r in returns)),
        float(recovery is not None),
        float(recovery if recovery is not None else len(returns) - 1),
    )


def earlier_move(
    prior: dict[date, tuple[date, dict[str, float]]], day: date, currency: str
) -> float | None:
    """Use only the one-publication return completed by this origin."""
    if day not in prior:
        return None
    completed_at, changes = prior[day]
    return abs(changes[currency]) if completed_at <= day and currency in changes else None
