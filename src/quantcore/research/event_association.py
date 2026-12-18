"""Exploratory event annotations on publication-date panels, outside the PIT pipeline."""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date
from math import sqrt
from statistics import median


def quantile(values: list[float], share: float) -> float:
    ordered = sorted(values)
    index = share * (len(ordered) - 1)
    left = int(index)
    return ordered[left] + (ordered[min(left + 1, len(ordered) - 1)] - ordered[left]) * (
        index - left
    )


@dataclass(frozen=True)
class Response:
    direction: bool
    magnitude: float
    large: bool
    realized_5: float
    recovery: int | None


def residuals(panel: Mapping[str, float]) -> dict[str, float]:
    """Remove a leave-one-series-out EUR panel proxy observed at the same close."""
    if len(panel) < 3:
        raise ValueError("EVENT_PANEL_TOO_SMALL")
    return {
        key: value - median(other for k, other in panel.items() if k != key)
        for key, value in panel.items()
    }


def response(returns: tuple[float, ...], threshold: float) -> Response:
    if len(returns) != 5:
        raise ValueError("EVENT_REQUIRES_FIVE_CONTIGUOUS_PUBLICATIONS")
    initial = returns[0]
    cumulative = initial
    recovery = None
    for slots, value in enumerate(returns[1:], 1):
        cumulative += value
        if initial and cumulative * initial <= 0:
            recovery = slots
            break
    return Response(
        direction=initial > 0,
        magnitude=abs(initial),
        large=abs(initial) > threshold,
        realized_5=sqrt(sum(v * v for v in returns)),
        recovery=recovery,
    )


def future_event_occurrences(
    calendar: tuple[date, ...],
    counts: Mapping[date, int],
    threshold: float,
    horizons: tuple[int, ...],
) -> dict[int, tuple[int, int]]:
    """Retrospective occurrence labels, not probabilities from a predictive model."""
    result = {}
    for h in horizons:
        windows = (calendar[i + 1 : i + h + 1] for i in range(len(calendar) - h))
        labels = [
            any(counts[d] > threshold for d in dates)
            for dates in windows
            if all(d in counts for d in dates)
        ]
        result[h] = sum(labels), len(labels)
    return result
