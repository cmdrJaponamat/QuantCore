"""Aligned correlations, common-factor adjustment and dependence-aware uncertainty."""

from collections.abc import Sequence
from math import ceil
from random import Random

from quantcore.research.models import (
    ComparisonScope,
    CorrelationEstimate,
    InferenceStatus,
    InstrumentReport,
    PairReport,
    ResearchPlan,
    ReturnKind,
)
from quantcore.research.statistics import pearson, percentile

type AlignedRow = tuple[float, ...]


def _bounded(value: float) -> float:
    return max(-1.0, min(1.0, value))


def _coefficient(rows: Sequence[AlignedRow]) -> float | None:
    if len(rows) < 2:
        return None
    columns = tuple(zip(*rows, strict=True))
    left, right = columns[:2]
    raw = pearson(left, right)
    if raw is None or len(columns) == 2:
        return raw
    factor = columns[2]
    left_factor = pearson(left, factor)
    right_factor = pearson(right, factor)
    if left_factor is None or right_factor is None:
        return None
    variance = (1 - left_factor**2) * (1 - right_factor**2)
    if variance <= 1e-14:
        return None
    estimate = (raw - left_factor * right_factor) / variance**0.5
    return _bounded(estimate)


def _estimate(
    columns: tuple[Sequence[float | None], ...], plan: ResearchPlan, family_size: int
) -> CorrelationEstimate:
    observed = [
        (index, tuple(value for value in row if value is not None))
        for index, row in enumerate(zip(*columns, strict=True))
        if all(value is not None for value in row)
    ]
    rows = [row for _, row in observed]
    estimate = _coefficient(rows)
    if estimate is None:
        return CorrelationEstimate(pairs=len(rows), inference=InferenceStatus.UNDEFINED)
    details = {"pairs": len(rows), "coefficient": estimate}
    if observed[-1][0] - observed[0][0] + 1 != len(rows):
        return CorrelationEstimate(**details, inference=InferenceStatus.GAPPED)
    if len(rows) < 5 * plan.block_size:
        return CorrelationEstimate(**details, inference=InferenceStatus.TOO_FEW_BLOCKS)

    random = Random(plan.seed)
    block_count = ceil(len(rows) / plan.block_size)
    distribution = []
    for _ in range(plan.bootstrap_draws):
        sample = []
        for _ in range(block_count):
            start = random.randrange(len(rows) - plan.block_size + 1)
            sample.extend(rows[start : start + plan.block_size])
        coefficient = _coefficient(sample[: len(rows)])
        if coefficient is not None:
            distribution.append(coefficient - estimate)
    if len(distribution) < 0.9 * plan.bootstrap_draws or min(distribution) == max(distribution):
        return CorrelationEstimate(**details, inference=InferenceStatus.DEGENERATE_BOOTSTRAP)

    distribution.sort()
    tail = plan.alpha / 2
    interval = (
        _bounded(estimate - percentile(distribution, 1 - tail)),
        _bounded(estimate - percentile(distribution, tail)),
    )
    p_value = (1 + sum(abs(error) >= abs(estimate) for error in distribution)) / (
        len(distribution) + 1
    )
    adjusted = min(1.0, p_value * family_size)
    return CorrelationEstimate(
        **details,
        inference=InferenceStatus.ESTIMATED,
        confidence_interval=interval,
        p_value=p_value,
        adjusted_p_value=adjusted,
        significant=adjusted < plan.alpha,
    )


def compare_pair(
    left: InstrumentReport,
    right: InstrumentReport,
    factor: InstrumentReport | None,
    plan: ResearchPlan,
    family_size: int,
) -> PairReport:
    scope = ComparisonScope.CROSS_CLASS
    if left.spec.market_class == right.spec.market_class:
        scope = (
            ComparisonScope.SAME_MARKET
            if left.spec.market_id == right.spec.market_id
            else ComparisonScope.SAME_CLASS
        )
    incompatible = CorrelationEstimate(pairs=0, inference=InferenceStatus.INCOMPATIBLE_UNIT)
    columns = left.returns, right.returns
    if (
        plan.return_kind == ReturnKind.ABSOLUTE
        and left.spec.absolute_unit != right.spec.absolute_unit
    ):
        raw = incompatible
        adjusted = incompatible if factor is not None else None
    else:
        raw = _estimate(columns, plan, family_size)
        adjusted = None
        if factor is not None:
            adjusted = (
                incompatible
                if plan.return_kind == ReturnKind.ABSOLUTE
                and left.spec.absolute_unit != factor.spec.absolute_unit
                else _estimate((*columns, factor.returns), plan, family_size)
            )
    return PairReport(
        left_id=left.spec.series_id,
        right_id=right.spec.series_id,
        scope=scope,
        correlation=raw,
        partial_correlation=adjusted,
    )
