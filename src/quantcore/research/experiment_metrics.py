"""Metrics for fixed-horizon research and dependent publication-date panels."""

from collections.abc import Mapping
from datetime import date

import numpy as np


def calibration(actual: np.ndarray, probability: np.ndarray, bins: int) -> list[dict]:
    indices = np.minimum((probability * bins).astype(int), bins - 1)
    result = []
    for index in range(bins):
        mask = indices == index
        result.append(
            {
                "lo": index / bins,
                "hi": (index + 1) / bins,
                "count": int(mask.sum()),
                "predicted": float(probability[mask].mean()) if mask.any() else None,
                "observed": float(actual[mask].mean()) if mask.any() else None,
            }
        )
    return result


def expected_calibration_error(reliability: list[dict], count: int) -> float:
    return (
        sum(r["count"] * abs(r["predicted"] - r["observed"]) for r in reliability if r["count"])
        / count
    )


def probability_metrics(actual: np.ndarray, predicted: np.ndarray, bins: int) -> dict:
    """Rank metrics group tied scores before accumulating the curve."""
    order = np.argsort(-predicted, kind="stable")
    values, labels = predicted[order], actual[order]
    ends = np.r_[np.flatnonzero(np.diff(values)), len(values) - 1]
    true_positive = np.cumsum(labels)[ends]
    total = ends + 1
    positive, negative = int(labels.sum()), int(len(labels) - labels.sum())
    roc_auc = average_precision = None
    if positive and negative:
        recall = np.r_[0, true_positive / positive]
        false_positive = np.r_[0, (total - true_positive) / negative]
        roc_auc = float(np.trapezoid(recall, false_positive))
        average_precision = float(np.dot(np.diff(recall), true_positive / total))
    p = np.clip(predicted, 1e-12, 1 - 1e-12)
    reliability = calibration(actual, predicted, bins)
    return {
        "brier": float(np.mean((predicted - actual) ** 2)),
        "roc_auc": roc_auc,
        "pr_auc": average_precision,
        "log_loss": float(-np.mean(actual * np.log(p) + (1 - actual) * np.log1p(-p))),
        "ece": expected_calibration_error(reliability, len(actual)),
        "reliability": reliability,
    }


def confidence_thresholds(
    probabilities: np.ndarray, coverage: tuple[float, ...]
) -> tuple[float, ...]:
    confidence = abs(probabilities - 0.5)
    return tuple(
        float(np.quantile(confidence, 1 - fraction)) if fraction < 1 else -1.0
        for fraction in coverage
    )


def ratio_intervals(
    daily: Mapping[date, np.ndarray],
    calendar: tuple[date, ...],
    *,
    block: int,
    draws: int,
    family: int,
    seed: int,
) -> list[tuple[float, float] | None]:
    """Resample additive numerators and weights together, including zero-weight dates."""
    runs: dict[int, list[list[np.ndarray]]] = {}
    previous = None
    for day in calendar:
        if day not in daily:
            previous = None
            continue
        year = runs.setdefault(day.year, [])
        if day.year != previous:
            year.append([])
        year[-1].append(daily[day])
        previous = day.year

    width = next(iter(daily.values())).size
    rng = np.random.default_rng(seed)
    sums = np.zeros((draws, width))
    for segments in runs.values():
        size = sum(map(len, segments))
        if size < 5 * block or min(map(len, segments)) < block:
            return [None] * (width - 1)
        full, tail = divmod(size, block)
        arrays = [np.asarray(segment) for segment in segments]

        def windows(length: int) -> np.ndarray:
            result = []
            for part in arrays:
                prefix = np.vstack((np.zeros(width), np.cumsum(part, axis=0)))
                end = np.arange(length, length + len(part) - block + 1)
                result.append(prefix[end] - prefix[end - length])
            return np.concatenate(result)

        samples = windows(block)
        for _ in range(full):
            sums += samples[rng.integers(len(samples), size=draws)]
        if tail:
            samples = windows(tail)
            sums += samples[rng.integers(len(samples), size=draws)]

    weight = sums[:, -1]
    if np.any(weight == 0):
        return [None] * (width - 1)
    tail = 0.05 / (2 * family)
    bounds = np.quantile(sums[:, :-1] / weight[:, None], (tail, 1 - tail), axis=0)
    return [(float(lo), float(hi)) for lo, hi in bounds.T]
