"""Plan bounded historical pages and confirm progress after collection."""

from collections.abc import Callable
from contextlib import nullcontext
from datetime import UTC, datetime
from hashlib import sha256
from json import dumps
from uuid import uuid4

from pydantic import TypeAdapter

from quantcore.adapters.base import (
    HistoryLimits,
    HistoryRequest,
    MarketBarRequest,
    MarketDataAdapter,
)
from quantcore.backfill.checkpoints import CheckpointStore
from quantcore.backfill.models import (
    BackfillCheckpoint,
    BackfillCode,
    BackfillReport,
    BackfillRequest,
    BackfillStatus,
    GapReason,
    PageProgress,
    TimeRange,
    nonempty_range,
)
from quantcore.backfill.reporting import build_report, coverage_gaps, provisional_slots
from quantcore.collector.collector import Collector
from quantcore.collector.errors import ErrorCategory
from quantcore.collector.models import CollectionMode, CollectionRequest, CollectionStatus
from quantcore.core.bars import BAR_PERIODS
from quantcore.core.enums import Completeness, MarketDataType
from quantcore.core.execution import bounded_deadline
from quantcore.core.execution import checkpoint as execution_checkpoint
from quantcore.core.models import Instant
from quantcore.quality.engine import QualityEngine
from quantcore.quality.models import QualityDecision
from quantcore.storage.base import BarStorage, HistoryStorage, StorageError
from quantcore.storage.policy import ConditionEvidence

_CLOCK = TypeAdapter(Instant)
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def _identity(request: BackfillRequest, dataset: str | None = None) -> str:
    fields = request.model_dump(mode="json", exclude={"resume_id", "request_budget"})
    # A refreshed verification timestamp is not a change of market or instrument.
    fields["market"].pop("verified_at", None)
    for instrument in fields["instruments"]:
        if isinstance(instrument, dict):
            instrument.pop("verified_at", None)
    if dataset is not None:
        fields["dataset"] = dataset
    return sha256(dumps(fields, sort_keys=True, ensure_ascii=False).encode()).hexdigest()[:32]


def _source_window(
    request: BackfillRequest, limits: HistoryLimits, now: datetime
) -> TimeRange | None:
    step = BAR_PERIODS[request.resolution]
    current = now - (now - _EPOCH) % step
    start = request.interval.start
    if limits.recent_intervals is not None:
        start = max(start, current - step * (limits.recent_intervals - 1))
    return nonempty_range(start, min(request.interval.end, current + step))


def _page_request(
    request: BackfillRequest, current: BackfillCheckpoint, interval: TimeRange, batch_size: int
) -> CollectionRequest:
    item = request.instruments[current.instrument_index]
    if isinstance(item, str):
        return CollectionRequest(
            mode=request.mode,
            bar_request=MarketBarRequest(
                market=request.market,
                symbol=item,
                timeframe=request.resolution,
                start=interval.start,
                end=interval.end,
                limit=batch_size,
                include_open=True,
                cursor=current.cursor,
            ),
        )
    return CollectionRequest(
        mode=request.mode,
        history_request=HistoryRequest(
            data_type=request.data_type,
            market=request.market,
            instrument=item,
            resolution=request.resolution,
            period_start=interval.start,
            period_end=interval.end,
            limit=batch_size,
            cursor=current.cursor,
        ),
    )


class BackfillEngine:
    def __init__(
        self,
        adapter: MarketDataAdapter,
        *,
        storage: BarStorage | HistoryStorage | None = None,
        checkpoints: CheckpointStore | None = None,
        quality: QualityEngine | None = None,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self.adapter = adapter
        self.checkpoints = checkpoints
        self.quality = quality
        self.storage = storage
        self.clock = clock

    def _now(self) -> datetime:
        return _CLOCK.validate_python(self.clock())

    def run(
        self,
        request: BackfillRequest,
        *,
        evidence: tuple[ConditionEvidence, ...] = (),
        checkpoint_id: str | None = None,
    ) -> BackfillReport:
        started = self._now()
        if checkpoint_id is not None and (request.resume_id is not None or not self.checkpoints):
            raise StorageError("REQUIRES_SCHEDULER_CHECKPOINT")
        job_id = request.resume_id or checkpoint_id or uuid4().hex
        identity = _identity(request, self.adapter.history_identity)
        if request.resume_id is not None and self.checkpoints is None:
            raise StorageError("Возобновление требует каталога контрольных точек.")
        if request.mode == CollectionMode.PERSIST and (
            self.storage is None or self.checkpoints is None
        ):
            raise StorageError("Для PERSIST нужны хранилище и каталог контрольных точек.")
        target = None
        generation = None
        if request.mode == CollectionMode.PERSIST:
            identify = getattr(self.storage, "backfill_target", None)
            if not callable(identify):
                raise StorageError("Хранилище не подтверждает идентичность для возобновления.")
            target, generation = identify()
        limits = self.adapter.history_limits(request.data_type, request.resolution)
        caps = self.adapter.get_capabilities()
        resolutions = (
            caps.bar_resolutions
            if request.data_type == MarketDataType.MARKET_BAR
            else caps.history_resolutions
        )
        supported = (
            limits is not None
            and request.data_type in caps.data_types
            and request.resolution in resolutions
            and request.market.source_id == self.adapter.source.source_id
        )
        checkpoint = BackfillCheckpoint(
            job_id=job_id,
            request_identity=identity,
            source_id=request.market.source_id,
            market_segment_id=request.market.market_segment_id,
            data_type=request.data_type,
            requested_range=request.interval,
            source_window=(
                _source_window(request, limits, started) if supported and limits else None
            ),
            next_start=None,
            storage_target=target,
            storage_generation=generation,
            closed_weekdays=limits.closed_weekdays if limits else frozenset(),
        )
        if not supported or limits is None:
            return build_report(
                request,
                checkpoint,
                started,
                0,
                BackfillStatus.FAILED,
                (BackfillCode.UNSUPPORTED,),
                finished_at=self._now(),
                checkpoints_enabled=self.checkpoints is not None,
            )
        if checkpoint.source_window is not None:
            checkpoint = checkpoint.model_copy(
                update={"next_start": checkpoint.source_window.start}
            )
        with (
            self.checkpoints.locked(job_id) if self.checkpoints else nullcontext(None) as directory
        ):
            if (
                self.checkpoints
                and directory is not None
                and (
                    request.resume_id is not None
                    or checkpoint_id is not None
                    and self.checkpoints.exists(directory, job_id)
                )
            ):
                checkpoint = self.checkpoints.load(directory, job_id)
                if checkpoint.request_identity != identity:
                    raise StorageError("Контрольная точка не соответствует запросу импорта.")
                if (
                    checkpoint.storage_target != target
                    or checkpoint.storage_generation is not None
                    and checkpoint.storage_generation != generation
                ):
                    raise StorageError("Контрольная точка привязана к другой базе импорта.")
                window = checkpoint.source_window
                if (
                    checkpoint.instrument_index > len(request.instruments)
                    or checkpoint.next_start is not None
                    and (
                        window is None
                        or not window.start <= checkpoint.next_start < window.end
                        or checkpoint.instrument_index >= len(request.instruments)
                    )
                ):
                    raise StorageError("Недопустимый прогресс контрольной точки.")
            return self._execute(request, checkpoint, started, limits, directory, evidence)

    def _execute(
        self,
        request: BackfillRequest,
        current: BackfillCheckpoint,
        started: datetime,
        limits: HistoryLimits,
        directory: int | None,
        evidence: tuple[ConditionEvidence, ...],
    ) -> BackfillReport:
        runner = Collector(
            self.adapter, storage=self.storage, clock=self.clock, quality=self.quality
        )
        initial = current.requests
        step = BAR_PERIODS[request.resolution]
        batch_size = min(request.batch_size, limits.max_records)
        reason: tuple[BackfillCode | ErrorCategory, ...] = ()
        status = BackfillStatus.INTERRUPTED
        while current.next_start is not None:
            execution_checkpoint()
            now = self._now()
            if current.next_not_before is not None and now < current.next_not_before:
                reason = (BackfillCode.RATE_WAIT,)
                break
            if current.requests - initial >= request.request_budget:
                reason = (BackfillCode.REQUEST_BUDGET,)
                status = BackfillStatus.PARTIAL
                break
            assert current.source_window is not None
            interval = TimeRange(
                start=current.next_start,
                end=min(current.source_window.end, current.next_start + step * batch_size),
            )
            spec = _page_request(request, current, interval, batch_size)
            current = current.model_copy(
                update={
                    "requests": current.requests + 1,
                    "status": BackfillStatus.INTERRUPTED,
                    "next_not_before": now + limits.min_request_interval
                    if limits.min_request_interval
                    else None,
                }
            )
            self._save(directory, current)
            try:
                run = runner.collect(spec, evidence=evidence)
            except KeyboardInterrupt:
                reason = (BackfillCode.CANCELLED,)
                break
            if run.source_response_id is not None:
                current = current.model_copy(update={"pages_received": current.pages_received + 1})
            if run.retry_after is not None:
                current = current.model_copy(
                    update={
                        "next_not_before": max(
                            current.next_not_before or run.finished_at,
                            bounded_deadline(run.finished_at, run.retry_after),
                        )
                    }
                )
            if run.status in (CollectionStatus.FAILED, CollectionStatus.POLICY_BLOCKED):
                status = (
                    BackfillStatus.POLICY_BLOCKED
                    if run.status == CollectionStatus.POLICY_BLOCKED
                    else BackfillStatus.INTERRUPTED
                    if run.retryable or run.error_category == ErrorCategory.STORAGE
                    else BackfillStatus.FAILED
                )
                if run.quality and run.quality.decision == QualityDecision.REJECTED:
                    current = current.model_copy(
                        update={
                            "failed_quality_rejections": current.failed_quality_rejections
                            + (run.quality.rejected or 0)
                        }
                    )
                reason = (
                    (ErrorCategory.SOURCE_TIMEOUT,)
                    if run.timed_out
                    else (run.error_category,)
                    if run.error_category
                    else ()
                )
                break
            if request.mode == CollectionMode.PERSIST and run.save_status is None:
                status = BackfillStatus.FAILED
                reason = (ErrorCategory.STORAGE,)
                break
            if request.mode == CollectionMode.PERSIST:
                _, generation = self.storage.backfill_target()
                if generation is None or (
                    current.storage_generation is not None
                    and current.storage_generation != generation
                ):
                    raise StorageError("Хранилище изменилось до подтверждения контрольной точки.")
                current = current.model_copy(update={"storage_generation": generation})
            page = PageProgress(
                instrument_index=current.instrument_index,
                interval=interval,
                starts=run.covered_starts,
                provisional=run.provisional_starts,
                received=run.records_received,
                accepted=run.records_validated or 0,
                rejected=run.records_rejected,
                stored=run.records_saved,
                duplicates=run.duplicate_count,
                revisions=run.revision_count,
                observations_with_warnings=run.quality.accepted_with_warnings
                if run.quality
                else None,
                unknown_coverage=run.quality.completeness == Completeness.UNKNOWN
                if run.quality
                else None,
                duplicate_deliveries=run.quality.duplicate_deliveries if run.quality else None,
                partial=run.status == CollectionStatus.PARTIAL
                and (
                    (current.cursor is None and run.next_cursor is None)
                    or bool(run.records_rejected)
                    or run.http_status == 206
                ),
            )
            if run.next_cursor is not None:
                if not limits.cursor_pagination:
                    reason = (BackfillCode.UNEXPECTED_CURSOR,)
                    status = BackfillStatus.FAILED
                    current = current.model_copy(update={"pages": (*current.pages, page)})
                    break
                seen = {
                    start
                    for prior in current.pages
                    if prior.instrument_index == current.instrument_index
                    and prior.interval == interval
                    for start in prior.starts
                }
                if run.next_cursor in current.visited_cursors or (
                    not limits.revisits_intervals and seen and set(page.starts) <= seen
                ):
                    reason = (BackfillCode.NO_PROGRESS,)
                    status = BackfillStatus.PARTIAL
                    current = current.model_copy(update={"pages": (*current.pages, page)})
                    break
                current = current.model_copy(
                    update={
                        "cursor": run.next_cursor,
                        "visited_cursors": (*current.visited_cursors, run.next_cursor),
                        "pages": (*current.pages, page),
                    }
                )
            else:
                next_index = current.instrument_index
                next_start = interval.end
                if next_start == current.source_window.end:
                    next_index += 1
                    next_start = current.source_window.start
                current = current.model_copy(
                    update={
                        "instrument_index": next_index,
                        "next_start": next_start if next_index < len(request.instruments) else None,
                        "cursor": None,
                        "visited_cursors": (),
                        "pages": (*current.pages, page),
                    }
                )
            self._save(directory, current)
        if current.next_start is None:
            coverage = coverage_gaps(request, current)
            if not any(page.starts for page in current.pages):
                status = BackfillStatus.NO_DATA
            elif (
                any(gap.reason != GapReason.EXPECTED_CLOSURE for gap in coverage)
                or provisional_slots(current)
                or any(page.partial for page in current.pages)
            ):
                status = BackfillStatus.PARTIAL
            else:
                status = BackfillStatus.COMPLETED
        current = current.model_copy(update={"status": status})
        self._save(directory, current)
        return build_report(
            request,
            current,
            started,
            current.requests - initial,
            status,
            reason,
            finished_at=self._now(),
            checkpoints_enabled=self.checkpoints is not None,
        )

    def _save(self, directory: int | None, state: BackfillCheckpoint) -> None:
        if self.checkpoints is not None and directory is not None:
            self.checkpoints.save(directory, state)
