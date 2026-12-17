"""Research entry point. The caller supplies authorized datasets and decision calendars."""

from collections import defaultdict
from datetime import datetime
from itertools import combinations
from statistics import mean

from quantcore.core.enums import DataQualityStatus
from quantcore.research.comparison import compare_pair
from quantcore.research.models import (
    ClassSummary,
    InstrumentReport,
    PriceObservation,
    PriceSeries,
    ResearchPlan,
    ResearchReport,
    ReturnKind,
    Sample,
    SampleStatus,
    SeriesSpec,
)
from quantcore.research.statistics import instrument_report

_ACCEPTED_QUALITY = frozenset({DataQualityStatus.VALID, DataQualityStatus.UNKNOWN})


def _eligible_observations(series: PriceSeries, last_cutoff: datetime) -> list[PriceObservation]:
    observations = sorted(
        (point for point in series.observations if point.available_at <= last_cutoff),
        key=lambda point: (point.available_at, point.observed_at, point.revision or 0),
    )
    versions: dict[tuple[datetime, int], PriceObservation] = {}
    for point in observations:
        key = point.observed_at, point.revision or 0
        if key in versions:
            previous = versions[key]
            if (
                previous.price,
                previous.quality,
                previous.liquidity,
                previous.usage_policy_id,
                previous.expires_at,
            ) != (
                point.price,
                point.quality,
                point.liquidity,
                point.usage_policy_id,
                point.expires_at,
            ):
                raise ValueError("conflicting_observation_revision")
        else:
            versions[key] = point
    return list(versions.values())


def _sample_status(
    point: PriceObservation,
    spec: SeriesSpec,
    cutoff: datetime,
    as_of: datetime,
    previous_observed_at: datetime | None,
) -> SampleStatus:
    if point.expires_at is not None and point.expires_at <= as_of:
        return SampleStatus.EXPIRED
    if cutoff - point.observed_at > spec.max_age:
        return SampleStatus.STALE
    if point.quality not in _ACCEPTED_QUALITY:
        return SampleStatus.QUALITY_REJECTED
    if point.price is None:
        return SampleStatus.MISSING_PRICE
    if spec.minimum_liquidity is not None and (
        point.liquidity is None or point.liquidity < spec.minimum_liquidity
    ):
        return SampleStatus.LIQUIDITY_REJECTED
    if previous_observed_at == point.observed_at:
        return SampleStatus.REPEATED
    return SampleStatus.OBSERVED


def _sample(
    series: PriceSeries, cutoffs: tuple[datetime, ...], as_of: datetime
) -> tuple[Sample, ...]:
    if not cutoffs:
        return ()
    pending = iter(_eligible_observations(series, cutoffs[-1]))
    candidate = next(pending, None)
    latest: PriceObservation | None = None
    previous_observed_at = None
    result = []
    for cutoff in cutoffs:
        while candidate is not None and candidate.available_at <= cutoff:
            if latest is None or (candidate.observed_at, candidate.revision or 0) > (
                latest.observed_at,
                latest.revision or 0,
            ):
                latest = candidate
            candidate = next(pending, None)
        if latest is None:
            result.append(Sample(cutoff=cutoff, status=SampleStatus.UNAVAILABLE))
            continue
        status = _sample_status(latest, series.spec, cutoff, as_of, previous_observed_at)
        # A later revision at the same market instant never counts as a fresh market update.
        previous_observed_at = latest.observed_at
        result.append(
            Sample(
                cutoff=cutoff,
                status=status,
                observation=latest if status == SampleStatus.OBSERVED else None,
            )
        )
    return tuple(result)


def _class_summaries(
    instruments: tuple[InstrumentReport, ...], kind: ReturnKind
) -> tuple[ClassSummary, ...]:
    by_class: dict[str, dict[str, list[InstrumentReport]]] = defaultdict(lambda: defaultdict(list))
    for report in instruments:
        by_class[report.spec.market_class][report.spec.instrument_id].append(report)

    result = []
    for market_class, members in sorted(by_class.items()):
        reports = [report for group in members.values() for report in group]
        compatible = (
            kind != ReturnKind.ABSOLUTE
            or len({report.spec.absolute_unit for report in reports}) == 1
        )
        means = []
        volatilities = []
        if compatible:
            for group in members.values():
                levels = [r.distribution.mean for r in group if r.distribution.mean is not None]
                dispersions = [
                    r.distribution.std_dev for r in group if r.distribution.std_dev is not None
                ]
                if levels:
                    means.append(mean(levels))
                if dispersions:
                    volatilities.append(mean(dispersions))
        result.append(
            ClassSummary(
                market_class=market_class,
                instruments=len(members),
                instruments_with_returns=sum(
                    any(r.distribution.count for r in group) for group in members.values()
                ),
                return_count=sum(r.distribution.count for r in reports),
                instrument_weighted_mean=mean(means) if means else None,
                instrument_weighted_volatility=mean(volatilities) if volatilities else None,
            )
        )
    return tuple(result)


def analyze(
    series: tuple[PriceSeries, ...], plan: ResearchPlan, *, factor: PriceSeries | None = None
) -> ResearchReport:
    """Analyze the pre-holdout slots. Factor values use the same point-in-time rules."""
    keys = [item.spec.series_id for item in series]
    if factor is not None:
        keys.append(factor.spec.series_id)
    if not series or len(keys) != len(set(keys)):
        raise ValueError("research_requires_distinct_series")
    cutoffs = tuple(
        time for time in plan.cutoffs if time < plan.holdout_start and time <= plan.as_of
    )
    if not cutoffs:
        raise ValueError("no_pre_holdout_cutoffs")

    def study(item: PriceSeries) -> InstrumentReport:
        return instrument_report(item.spec, _sample(item, cutoffs, plan.as_of), plan)

    instruments = tuple(study(item) for item in sorted(series, key=lambda x: x.spec.series_id))
    baseline = study(factor) if factor is not None else None
    pairs = tuple(combinations(instruments, 2))
    family_size = len(pairs) * (2 if baseline is not None else 1)
    return ResearchReport(
        plan=plan,
        factor=baseline,
        hypothesis_count=family_size,
        instruments=instruments,
        pairs=tuple(
            compare_pair(left, right, baseline, plan, family_size) for left, right in pairs
        ),
        classes=_class_summaries(instruments, plan.return_kind),
    )
