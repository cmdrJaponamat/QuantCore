"""Bind scheduler callbacks to existing ingestion and retention operations."""

from collections.abc import Callable
from datetime import datetime, timedelta

from quantcore.adapters.base import MarketDataAdapter, SnapshotRequest
from quantcore.backfill.engine import BackfillEngine
from quantcore.backfill.models import BackfillCode, BackfillStatus
from quantcore.collector.collector import Collector
from quantcore.collector.errors import ErrorCategory
from quantcore.collector.models import CollectionRequest, CollectionStatus
from quantcore.config import DEFAULT_COLLECTOR_HISTORY_SIZE
from quantcore.core.bars import BAR_PERIODS
from quantcore.core.execution import checkpoint
from quantcore.core.models import SnapshotIdentity, SourceMarketMapping
from quantcore.observability.models import CleanupSummary, ImportSummary, QualitySummary
from quantcore.quality.engine import QualityEngine
from quantcore.scheduler.engine import JobExecutor, JobInvocation
from quantcore.scheduler.models import (
    BackfillJob,
    CollectionJob,
    JobCode,
    JobOutcome,
    JobStatus,
    RetentionJob,
)
from quantcore.storage.duckdb import DuckDBStorage
from quantcore.storage.policy import ConditionEvidence
from quantcore.storage.raw import RawArchive
from quantcore.storage.retention import RetentionMode, RetentionStatus


def collection_executor(
    task: CollectionJob,
    adapter: MarketDataAdapter,
    market: SourceMarketMapping,
    *,
    clock: Callable[[], datetime],
    storage: DuckDBStorage | None = None,
    raw: RawArchive | None = None,
    evidence: tuple[ConditionEvidence, ...] = (),
    quality: QualityEngine | None = None,
    collector_history_size: int = DEFAULT_COLLECTOR_HISTORY_SIZE,
) -> JobExecutor:
    if (
        task.source_id != adapter.source.source_id
        or market.source_id != task.source_id
        or (
            task.market_segment_id is not None
            and task.market_segment_id != market.market_segment_id
        )
    ):
        raise ValueError("COLLECTION_MARKET_MISMATCH")
    caps = adapter.get_capabilities()
    bars = task.bars(market)
    if (
        bars is None
        and not caps.supports_snapshot
        or (bars is not None and bars.timeframe not in caps.bar_resolutions)
    ):
        raise ValueError("UNSUPPORTED_COLLECTION_JOB")
    collector = Collector(
        adapter,
        storage=storage,
        raw_archive=raw,
        clock=clock,
        quality=quality,
        history_size=collector_history_size,
    )
    known: SnapshotIdentity | None = None

    def execute(invocation: JobInvocation) -> JobOutcome:
        nonlocal known
        run_id = f"{invocation.run_id}:{invocation.attempt}"
        request = CollectionRequest(
            mode=task.mode,
            archive_raw=task.archive_raw,
            snapshot_request=SnapshotRequest(market=market, known_snapshot=known, run_id=run_id)
            if bars is None
            else None,
            bar_request=bars.model_copy(update={"run_id": run_id}) if bars else None,
        )
        run = collector.collect(request, evidence=evidence)
        if run.status in (CollectionStatus.SUCCESS, CollectionStatus.EMPTY):
            known = run.snapshot_identity
        return JobOutcome(
            status=JobStatus.TIMED_OUT if run.timed_out else JobStatus(run.status.value),
            code=ErrorCategory.SOURCE_TIMEOUT if run.timed_out else run.error_category,
            retryable=run.retryable is True,
            retry_after=run.retry_after,
            collection_run_id=run.run_id,
            source_request_ok=True if run.source_response_id is not None else None,
            expected_update_seconds=frequency.total_seconds() if frequency else None,
            records_saved=run.records_saved,
            duplicates=run.duplicate_count,
            quality=QualitySummary(
                observed_at=run.observation_at if run.records_saved else None,
                freshness=run.quality.freshness,
                coverage=run.quality.completeness,
                missing_intervals=run.quality.missing_intervals,
                accepted=run.quality.accepted,
                rejected=run.quality.rejected,
                warnings=run.quality.accepted_with_warnings,
                duplicate_deliveries=run.quality.duplicate_deliveries,
                revisions=run.revision_count,
            )
            if run.quality
            else None,
        )

    frequency = adapter.source.update_frequency
    if bars is not None and frequency is None:
        # Poll interval bars at their publication cadence unless a source declares its own.
        frequency = BAR_PERIODS[bars.timeframe]
    return JobExecutor(execute, frequency)


def retention_executor(
    task: RetentionJob,
    storage: DuckDBStorage,
    raw: RawArchive | None = None,
) -> JobExecutor:
    def execute(_: JobInvocation) -> JobOutcome:
        # The same writer scope serializes retention with the Bronze/Silver handoff.
        with storage.write_scope():
            checkpoint()
            storage.initialize()
            report = storage.retain(RetentionMode.EXECUTE, options=task.options, raw=raw)
        complete = report.status == RetentionStatus.COMPLETE
        return JobOutcome(
            status=JobStatus.SUCCESS
            if complete
            else (
                JobStatus.FAILED if report.status == RetentionStatus.FAILED else JobStatus.PARTIAL
            ),
            code=report.error_codes[0]
            if report.error_codes
            else (None if complete else JobCode.RETENTION_INCOMPLETE),
            retryable=not complete,
            retention_run_id=report.run_id,
            records_deleted=report.deleted_records,
            files_deleted=report.deleted_files,
            cleanup=CleanupSummary(
                pending=report.pending_operations,
                failed=report.failed_operations,
                expired=report.expired_records,
                planned_files=report.planned_files,
                reclaimed_bytes=report.measured_reclaimed_bytes,
            ),
        )

    return JobExecutor(execute)


def backfill_executor(
    task: BackfillJob,
    engine: BackfillEngine,
    *,
    clock: Callable[[], datetime],
    evidence: tuple[ConditionEvidence, ...] = (),
) -> JobExecutor:
    if (
        engine.checkpoints is None
        or engine.adapter.source.source_id != task.request.market.source_id
    ):
        raise ValueError("BACKFILL_BINDING")

    def execute(invocation: JobInvocation) -> JobOutcome:
        checkpoint_id = None if task.request.resume_id else invocation.run_id
        report = engine.run(task.request, checkpoint_id=checkpoint_id, evidence=evidence)
        status = {
            BackfillStatus.COMPLETED: JobStatus.SUCCESS,
            BackfillStatus.NO_DATA: JobStatus.EMPTY,
            BackfillStatus.POLICY_BLOCKED: JobStatus.POLICY_BLOCKED,
            BackfillStatus.INTERRUPTED: JobStatus.PARTIAL,
            BackfillStatus.FAILED: JobStatus.FAILED,
            BackfillStatus.PARTIAL: JobStatus.PARTIAL,
        }[report.status]
        error = next((code for code in report.error_codes if isinstance(code, ErrorCategory)), None)
        rate_wait = BackfillCode.RATE_WAIT in report.error_codes
        retry = rate_wait or error in {
            ErrorCategory.RATE_LIMIT,
            ErrorCategory.SOURCE_TIMEOUT,
            ErrorCategory.SOURCE_UNAVAILABLE,
        }
        expiry = max(timedelta(0), report.retry_at - clock()) if report.retry_at else None
        return JobOutcome(
            status=status,
            code=error
            or (
                JobCode.RATE_WAIT
                if rate_wait
                else (JobCode.BACKFILL_INCOMPLETE if status == JobStatus.PARTIAL else None)
            ),
            retryable=retry,
            retry_after=expiry,
            backfill_id=report.resume_id or checkpoint_id,
            records_saved=report.observations_stored,
            duplicates=report.duplicate_count,
            import_progress=ImportSummary(
                pages=report.pages_confirmed,
                gaps=len(report.gaps),
                resumed=invocation.attempt > 1 or task.request.resume_id is not None,
                interrupted=report.status == BackfillStatus.INTERRUPTED,
            ),
        )

    return JobExecutor(execute)
