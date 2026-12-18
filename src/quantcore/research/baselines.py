"""Fixed statistical baselines and chronological evaluation of reference-rate changes."""

from collections import defaultdict, deque
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from enum import StrEnum
from math import isfinite, sqrt
from random import Random
from statistics import mean

from quantcore.research.statistics import percentile


class Method(StrEnum):
    ZERO = "zero"
    HISTORICAL = "historical_mean"
    MOVING_AVERAGE = "moving_average"
    MOMENTUM = "momentum"
    MEAN_REVERSION = "mean_reversion"


HORIZONS = (1, 5, 20)
TRAIN_START = date(2010, 1, 1)
VALIDATION_START = date(2020, 1, 1)
HOLDOUT_START = date(2023, 1, 1)
FIRST_FOLD = 2015
WINDOW = 20
DRAWS = 3999


@dataclass(frozen=True)
class Forecast:
    origin: date
    target: date
    actual: float
    predictions: dict[Method, float]


@dataclass(frozen=True)
class Metrics:
    count: int
    mae: float
    rmse: float
    directional_accuracy: float
    balanced_accuracy: float | None


def _direction(value: float) -> int:
    return (value > 0) - (value < 0)


def score(rows: list[Forecast], method: Method) -> Metrics:
    if not rows:
        raise ValueError("empty_evaluation")
    errors = [abs(row.predictions[method] - row.actual) for row in rows]
    totals: dict[int, int] = defaultdict(int)
    hits: dict[int, int] = defaultdict(int)
    for row in rows:
        sign = _direction(row.actual)
        totals[sign] += 1
        hits[sign] += sign == _direction(row.predictions[method])
    return Metrics(
        count=len(rows),
        mae=mean(errors),
        rmse=sqrt(mean(value * value for value in errors)),
        directional_accuracy=sum(hits.values()) / len(rows),
        balanced_accuracy=mean(hits[k] / totals[k] for k in totals) if len(totals) > 1 else None,
    )


def forecasts(
    days: tuple[date, ...], quotes: tuple[Decimal | None, ...], horizon: int
) -> list[Forecast]:
    """Score common origins with complete windows; reset observation windows at gaps."""
    if (
        horizon not in HORIZONS
        or len(quotes) != len(days)
        or any(a >= b for a, b in zip(days, days[1:]))
        or any(day < TRAIN_START or day >= HOLDOUT_START for day in days)
        or any(value is not None and (not value.is_finite() or value <= 0) for value in quotes)
    ):
        raise ValueError("invalid_preholdout_series")
    levels = [None if price is None else float(price.ln()) for price in quotes]
    if any(value is not None and not isfinite(value) for value in levels):
        raise ValueError("invalid_log_price")
    streak = 0
    total = 0.0
    count = 0
    recent: deque[float] = deque(maxlen=WINDOW)
    predictions: dict[int, dict[Method, float]] = {}
    result = []
    for i, current in enumerate(levels):
        if current is None:
            streak = 0
            recent.clear()
            predictions.clear()
            continue
        streak += 1
        # A target is first used for scoring/updating when its final slot arrives.
        if streak > horizon and days[i - horizon].year == days[i].year:
            lagged = levels[i - horizon]
            assert lagged is not None
            actual = current - lagged
            total += actual
            count += 1
            recent.append(actual)
            if (prior := predictions.pop(i - horizon, None)) is not None:
                result.append(Forecast(days[i - horizon], days[i], actual, prior))
        predictions.pop(i - horizon, None)
        if (
            days[i].year < FIRST_FOLD
            or streak < WINDOW + horizon
            or count == 0
            or len(recent) < WINDOW
        ):
            continue
        trailing = levels[i - WINDOW + 1 : i + 1]
        previous = levels[i - horizon]
        assert previous is not None and all(value is not None for value in trailing)
        center = mean(value for value in trailing if value is not None)
        predictions[i] = {
            Method.ZERO: 0.0,
            Method.HISTORICAL: total / count,
            Method.MOVING_AVERAGE: mean(recent),
            Method.MOMENTUM: current - previous,
            Method.MEAN_REVERSION: (center - current) / 2,
        }
    return result


def synchronized_errors(
    instruments: dict[str, list[Forecast]], contender: Method
) -> dict[date, float]:
    """Equal weight per instrument on common dates, with the date as the sampling unit."""
    by_day: dict[date, list[float]] = defaultdict(list)
    for rows in instruments.values():
        for row in rows:
            by_day[row.origin].append(
                abs(row.actual - row.predictions[contender]) - abs(row.actual)
            )
    return {
        day: mean(values)
        for day, values in sorted(by_day.items())
        if len(values) == len(instruments)
    }


def block_interval(
    errors: dict[date, float], calendar: tuple[date, ...], *, block: int, family: int = 12
) -> tuple[float, float] | None:
    """Paired, calendar-aligned moving-block bootstrap stratified by fold."""
    if block < 2 or family < 1:
        raise ValueError("invalid_bootstrap_design")
    folds: dict[int, list[list[float]]] = defaultdict(list)
    previous = None
    for day in calendar:
        if day not in errors:
            previous = None
            continue
        runs = folds[day.year]
        if previous != day.year:
            runs.append([])
        runs[-1].append(errors[day])
        previous = day.year
    draws = []
    for runs in folds.values():
        if any(len(run) < block for run in runs):
            return None
        size = sum(map(len, runs))
        if size < 5 * block:
            return None
        full, remainder = divmod(size, block)
        windows = [sum(run[i : i + block]) for run in runs for i in range(len(run) - block + 1)]
        tails = [sum(run[i : i + remainder]) for run in runs for i in range(len(run) - block + 1)]
        draws.append((full, windows, tails, size))
    if not draws:
        return None
    random = Random(35)
    total_size = sum(size for _, _, _, size in draws)
    sampled = sorted(
        sum(
            sum(random.choices(windows, k=full)) + random.choice(tails)
            for full, windows, tails, _ in draws
        )
        / total_size
        for _ in range(DRAWS)
    )
    tail = 0.05 / (2 * family)
    return percentile(sampled, tail), percentile(sampled, 1 - tail)
