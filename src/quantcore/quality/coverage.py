"""Completeness, expected intervals and freshness checks."""

from datetime import datetime

from quantcore.adapters.base import (
    HistoricalPriceObservation,
    HistoryLimits,
    HistoryRequest,
    HistoryResult,
    MarketBarRequest,
    SnapshotResult,
)
from quantcore.core.bars import BAR_PERIODS
from quantcore.core.enums import (
    Completeness,
    ObservationState,
    QualitySeverity,
)
from quantcore.core.models import DataSource, MarketOfferSnapshot
from quantcore.quality.assessment import (
    Assessment,
    MarketRequest,
    MarketResult,
    Observation,
    observation_time,
)
from quantcore.quality.freshness import classify_freshness
from quantcore.quality.models import (
    Freshness,
    QualityCode,
    QualityDimension,
    QualityRule,
    QualitySettings,
)

_WARNING = QualitySeverity.WARNING
_INFO = QualitySeverity.INFO
_UTC_GRID = datetime.fromisoformat("1970-01-01T00:00:00+00:00")


def _closed(settings: QualitySettings, at: datetime) -> bool:
    return any(window.start <= at < window.end for window in settings.closed_sessions)


def assess_coverage(
    settings: QualitySettings,
    assessment: Assessment,
    result: MarketResult,
    request: MarketRequest,
    rows: list[tuple[str, Observation]],
    now: datetime,
    limits: HistoryLimits | None,
) -> None:
    if isinstance(result, HistoryResult):
        completeness = result.completeness
    elif isinstance(result, SnapshotResult):
        completeness = result.snapshot.completeness if result.snapshot else Completeness.UNKNOWN
    else:
        states = {row.completeness for _, row in rows}
        completeness = (
            Completeness.PARTIAL
            if Completeness.PARTIAL in states
            else Completeness.COMPLETE
            if states == {Completeness.COMPLETE}
            else Completeness.UNKNOWN
        )
    if completeness == Completeness.PARTIAL:
        assessment.finding(
            QualityRule.COVERAGE,
            QualityDimension.COVERAGE,
            QualityCode.PARTIAL_COVERAGE,
            _WARNING,
        )
    elif completeness == Completeness.UNKNOWN:
        assessment.finding(
            QualityRule.COVERAGE, QualityDimension.COVERAGE, QualityCode.UNKNOWN_COVERAGE, _INFO
        )
    missing_rows = sum(
        isinstance(row, (MarketOfferSnapshot, HistoricalPriceObservation))
        and row.observation_state == ObservationState.MISSING
        for _, row in rows
    )
    if missing_rows:
        assessment.finding(
            QualityRule.COVERAGE,
            QualityDimension.COVERAGE,
            QualityCode.MISSING_OBSERVATION,
            _INFO,
            count=missing_rows,
        )
    if isinstance(result, SnapshotResult) and result.snapshot and settings.required_instruments:
        present = {row.instrument_id for _, row in rows if isinstance(row, MarketOfferSnapshot)}
        absent = len(settings.required_instruments - present)
        if absent:
            assessment.finding(
                QualityRule.COVERAGE,
                QualityDimension.COVERAGE,
                QualityCode.MISSING_REQUIRED_INSTRUMENT,
                _WARNING,
                count=absent,
            )
    missing = expected = outside = None
    if isinstance(request, HistoryRequest):
        bounds = (request.period_start, request.period_end, BAR_PERIODS[request.resolution])
    elif isinstance(request, MarketBarRequest) and request.start and request.end:
        bounds = (request.start, request.end, BAR_PERIODS[request.timeframe])
    else:
        bounds = None
    if bounds and request.cursor is None and not result.next_cursor:
        start, end, step = bounds
        count = (end - start) // step
        if count <= settings.max_expected_slots:
            present = {
                observation_time(row)
                for _, row in rows
                if not isinstance(row, HistoricalPriceObservation)
                or row.observation_state != ObservationState.MISSING
            }
            empty = [start + step * i for i in range(count) if start + step * i not in present]
            current_slot = now - (now - _UTC_GRID) % step
            first_slot = (
                current_slot - (limits.recent_intervals - 1) * step
                if limits and limits.recent_intervals is not None
                else start
            )
            outside = sum(at < first_slot or at > current_slot for at in empty)
            in_window = [at for at in empty if first_slot <= at <= current_slot]
            expected = sum(
                _closed(settings, at)
                or (limits is not None and at.weekday() in limits.closed_weekdays)
                for at in in_window
            )
            missing = len(in_window) - expected
            if outside:
                assessment.finding(
                    QualityRule.COVERAGE,
                    QualityDimension.COVERAGE,
                    QualityCode.OUTSIDE_SOURCE_WINDOW,
                    _INFO,
                    count=outside,
                )
            if missing:
                assessment.finding(
                    QualityRule.COVERAGE,
                    QualityDimension.COVERAGE,
                    QualityCode.MISSING_INTERVAL,
                    _WARNING,
                    count=missing,
                )
            if expected:
                assessment.finding(
                    QualityRule.COVERAGE,
                    QualityDimension.COVERAGE,
                    QualityCode.EXPECTED_GAP,
                    _INFO,
                    count=expected,
                )
        else:
            assessment.finding(
                QualityRule.COVERAGE, QualityDimension.COVERAGE, QualityCode.DETAIL_LIMIT, _INFO
            )
    assessment.report = assessment.report.model_copy(
        update={
            "completeness": completeness,
            "missing_intervals": missing,
            "expected_gaps": expected,
            "outside_source_intervals": outside,
        }
    )


def assess_freshness(
    settings: QualitySettings,
    assessment: Assessment,
    result: MarketResult,
    request: MarketRequest,
    source: DataSource,
    now: datetime,
) -> None:
    if isinstance(result, SnapshotResult):
        snapshot = result.snapshot
        observed = snapshot.observed_at if snapshot else None
        published = snapshot.published_at if snapshot else None
    elif isinstance(request, MarketBarRequest) and request.start is None:
        bars = result.observations
        observed = max((min(row.close_time, row.received_at) for row in bars), default=None)
        published = None
    else:
        observed = published = None
    state = classify_freshness(
        settings, now=now, observed=observed, cadence=source.update_frequency
    )
    stale = None
    if state != Freshness.UNKNOWN:
        stale = (
            (len(result.observations) if isinstance(result, SnapshotResult) else 1)
            if state == Freshness.STALE
            else 0
        )
        if state == Freshness.STALE:
            assessment.finding(
                QualityRule.FRESHNESS, QualityDimension.FRESHNESS, QualityCode.STALE, _WARNING
            )
    if published is not None and observed is not None:
        for delta, threshold, code in (
            (
                published - observed,
                settings.max_publication_delay,
                QualityCode.PUBLICATION_DELAY,
            ),
            (
                result.response.received_at - published,
                settings.max_delivery_delay,
                QualityCode.DELIVERY_DELAY,
            ),
        ):
            if threshold is not None and delta > threshold:
                assessment.finding(
                    QualityRule.FRESHNESS, QualityDimension.FRESHNESS, code, _WARNING
                )
    assessment.report = assessment.report.model_copy(
        update={
            "freshness": state,
            "stale_observations": stale,
        }
    )
