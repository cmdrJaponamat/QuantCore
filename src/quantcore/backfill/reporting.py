"""Historical coverage, gap classification and reports from confirmed pages."""

from collections.abc import Iterable
from datetime import datetime

from quantcore.backfill.models import (
    BackfillCheckpoint,
    BackfillCode,
    BackfillGap,
    BackfillReport,
    BackfillRequest,
    BackfillStatus,
    GapReason,
    TimeRange,
    nonempty_range,
)
from quantcore.collector.errors import ErrorCategory
from quantcore.collector.models import CollectionMode
from quantcore.core.bars import BAR_PERIODS


def build_report(
    request: BackfillRequest,
    current: BackfillCheckpoint,
    started: datetime,
    attempted: int,
    status: BackfillStatus,
    reason: tuple[BackfillCode | ErrorCategory, ...],
    *,
    finished_at: datetime,
    checkpoints_enabled: bool,
) -> BackfillReport:
    pages = current.pages
    step = BAR_PERIODS[request.resolution]
    observed = [start for page in pages for start in page.starts]
    finish = max(finished_at, started)
    resume = current.next_start is not None and checkpoints_enabled
    additional = (
        ()
        if status == BackfillStatus.FAILED and not pages
        else ((BackfillCode.SOURCE_WINDOW,) if current.source_window != request.interval else ())
    )
    if any(page.partial for page in pages):
        additional += (BackfillCode.PARTIAL_RESPONSE,)
    actual = nonempty_range(min(observed), max(observed) + step) if observed else None
    return BackfillReport(
        job_id=current.job_id,
        source_id=request.market.source_id,
        market_segment_id=current.market_segment_id,
        mode=request.mode,
        requested_range=request.interval,
        source_window=current.source_window,
        available_range=actual,
        processed_range=(
            nonempty_range(
                min(page.interval.start for page in pages),
                max(page.interval.end for page in pages),
            )
            if pages
            else None
        ),
        stored_range=actual if request.mode == CollectionMode.PERSIST else None,
        requests_performed=current.requests,
        requests_this_run=attempted,
        pages_received=current.pages_received,
        pages_confirmed=len(pages),
        observations_received=_optional_sum(page.received for page in pages),
        observations_accepted=sum(page.accepted for page in pages),
        observations_rejected=_optional_sum(page.rejected for page in pages),
        observations_with_warnings=_optional_sum(page.observations_with_warnings for page in pages),
        quality_rejected_on_failed_pages=current.failed_quality_rejections,
        unknown_coverage_pages=_optional_sum(
            None if page.unknown_coverage is None else int(page.unknown_coverage) for page in pages
        ),
        duplicate_deliveries=_optional_sum(page.duplicate_deliveries for page in pages),
        observations_stored=_optional_sum(page.stored for page in pages),
        duplicate_count=_optional_sum(page.duplicates for page in pages),
        revision_count=_optional_sum(page.revisions for page in pages),
        provisional_intervals=len(provisional_slots(current)),
        gaps=coverage_gaps(request, current),
        started_at=started,
        finished_at=finish,
        duration=finish - started,
        resume_id=current.job_id if resume else None,
        next_instrument=request.series[current.instrument_index] if current.next_start else None,
        next_start=current.next_start,
        retry_at=current.next_not_before if current.next_start else None,
        status=status,
        error_codes=tuple(dict.fromkeys((*reason, *additional))),
    )


def _optional_sum(values: Iterable[int | None]) -> int | None:
    counts = tuple(values)
    return (
        None
        if not counts or None in counts
        else sum(value for value in counts if value is not None)
    )


def provisional_slots(current: BackfillCheckpoint) -> set[tuple[int, datetime]]:
    seen = {}
    for page in current.pages:
        for start in page.starts:
            seen[(page.instrument_index, start)] = start in page.provisional
    return {key for key, provisional in seen.items() if provisional}


def coverage_gaps(request: BackfillRequest, current: BackfillCheckpoint) -> tuple[BackfillGap, ...]:
    step = BAR_PERIODS[request.resolution]
    gaps = []
    for index, instrument in enumerate(request.series):
        present = sorted(
            {
                start
                for page in current.pages
                if page.instrument_index == index
                for start in page.starts
            }
        )
        bounds = current.source_window
        if bounds is None:
            gaps.append(
                BackfillGap(
                    instrument=instrument,
                    interval=request.interval,
                    reason=GapReason.OUTSIDE_SOURCE_WINDOW,
                )
            )
            continue
        completed = bounds.start
        if index < current.instrument_index:
            completed = bounds.end
        elif index == current.instrument_index and current.next_start is not None:
            completed = current.next_start
        parts = (
            (request.interval.start, bounds.start, GapReason.OUTSIDE_SOURCE_WINDOW),
            (bounds.start, completed, GapReason.NO_OBSERVATION),
            (completed, bounds.end, GapReason.UNPROCESSED),
            (bounds.end, request.interval.end, GapReason.OUTSIDE_SOURCE_WINDOW),
        )
        for start, end, reason in parts:
            boundary = start
            for instant in present:
                if start <= instant < end:
                    if boundary < instant:
                        gaps.append(
                            BackfillGap(
                                instrument=instrument,
                                interval=TimeRange(start=boundary, end=instant),
                                reason=reason,
                            )
                        )
                    boundary = instant + step
            if boundary < end:
                gaps.append(
                    BackfillGap(
                        instrument=instrument,
                        interval=TimeRange(start=boundary, end=end),
                        reason=reason,
                    )
                )
    if not current.closed_weekdays:
        return tuple(gaps)
    scheduled = []
    for gap in gaps:
        if gap.reason != GapReason.NO_OBSERVATION:
            scheduled.append(gap)
            continue
        start = gap.interval.start
        while start < gap.interval.end:
            closed = start.weekday() in current.closed_weekdays
            end = min(start + step, gap.interval.end)
            while end < gap.interval.end and (end.weekday() in current.closed_weekdays) == closed:
                end = min(end + step, gap.interval.end)
            scheduled.append(
                BackfillGap(
                    instrument=gap.instrument,
                    interval=TimeRange(start=start, end=end),
                    reason=GapReason.EXPECTED_CLOSURE if closed else gap.reason,
                )
            )
            start = end
    return tuple(scheduled)
