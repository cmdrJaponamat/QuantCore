"""Construct and run the local scheduler from typed application configuration."""

from collections.abc import Callable
from contextlib import ExitStack
from datetime import UTC, datetime, timedelta
from signal import SIGINT, SIGTERM, signal
from sqlite3 import Error as SQLiteError
from time import monotonic
from typing import Literal

from pydantic import Field, PositiveInt, ValidationError

from quantcore.adapters.crypto.adapter import CCXTMarketAdapter
from quantcore.adapters.synthetic import SyntheticHistoryAdapter
from quantcore.adapters.umbral import UmbralMarketAdapter
from quantcore.backfill.checkpoints import CheckpointStore
from quantcore.backfill.engine import BackfillEngine
from quantcore.collector.models import CollectionMode
from quantcore.config import Settings
from quantcore.core.models import DomainModel
from quantcore.quality.engine import QualityEngine
from quantcore.scheduler.engine import JobExecutor, Scheduler, validate_executors
from quantcore.scheduler.launch import LaunchConfig
from quantcore.scheduler.models import BackfillJob, CollectionJob, JobReport, RetentionJob
from quantcore.scheduler.operations import (
    backfill_executor,
    collection_executor,
    retention_executor,
)
from quantcore.scheduler.state import StateStore
from quantcore.storage.base import StorageError
from quantcore.storage.duckdb import DuckDBStorage
from quantcore.storage.ownership import writer_lease
from quantcore.storage.raw import RawArchive
from quantcore.storage.retention import RetentionOptions


def _clock() -> datetime:
    return datetime.now(UTC)


def bind_jobs(
    config: LaunchConfig,
    resources: ExitStack,
    allow_network: bool,
    settings: Settings,
    *,
    validate_only: bool = False,
) -> dict[str, JobExecutor]:
    storage = DuckDBStorage(config.storage_path, managed_exports_root=config.exports_root)
    resources.callback(storage.close)
    raw = (
        RawArchive(config.raw_root, max_uncompressed_bytes=settings.raw_max_uncompressed_bytes)
        if config.raw_root is not None
        else None
    )
    result = {}
    collection_scopes = set()
    for job in config.scheduler.jobs:
        if not job.enabled:
            continue
        execution = job.execution
        if isinstance(execution, RetentionJob):
            if "batch_size" not in execution.options.model_fields_set:
                execution = execution.model_copy(
                    update={"options": RetentionOptions(batch_size=settings.retention_batch_size)}
                )
            result[job.job_id] = retention_executor(execution, storage, raw)
            continue
        binding = config.bindings[job.job_id]
        if (
            not validate_only
            and binding.adapter != "synthetic"
            and not settings.network_enabled(allow_network)
        ):
            raise ValueError("NETWORK_DISABLED")
        if binding.adapter == "umbral":
            adapter = resources.enter_context(UmbralMarketAdapter(binding.umbral))
        elif binding.adapter == "ccxt":
            adapter = resources.enter_context(CCXTMarketAdapter(binding.ccxt))
        else:
            adapter = SyntheticHistoryAdapter(observed_at=_clock() - timedelta(seconds=1))
        if isinstance(execution, CollectionJob):
            scope = (
                execution.source_id,
                adapter.market_mapping.source_market_mapping_id,
                execution.symbol,
                execution.timeframe,
            )
            if scope in collection_scopes:
                raise ValueError("DUPLICATE_COLLECTION_SCOPE")
            collection_scopes.add(scope)
            if isinstance(adapter, CCXTMarketAdapter) and execution.symbol is not None:
                assert execution.limit is not None
                if (
                    execution.symbol not in adapter.config.symbols
                    or execution.limit > adapter.config.max_candles
                ):
                    raise ValueError("INVALID_COLLECTION_SERIES")
            if execution.archive_raw and raw is None:
                raise ValueError("RAW_ARCHIVE_DIRECTORY_REQUIRED")
            result[job.job_id] = collection_executor(
                execution,
                adapter,
                adapter.market_mapping,
                clock=_clock,
                storage=storage,
                raw=raw,
                quality=QualityEngine(settings.quality),
                collector_history_size=settings.collector_history_size,
            )
        elif isinstance(execution, BackfillJob):
            if config.checkpoints_root is None:
                raise ValueError("BACKFILL_CHECKPOINT_DIRECTORY_REQUIRED")
            engine = BackfillEngine(
                adapter,
                storage=storage,
                checkpoints=CheckpointStore(config.checkpoints_root),
                quality=QualityEngine(settings.quality),
            )
            result[job.job_id] = backfill_executor(execution, engine, clock=_clock)
    validate_executors(config.scheduler, result)
    return result


class RunOptions(DomainModel):
    max_iterations: PositiveInt | None = None
    duration: float | None = Field(default=None, gt=0, le=31_536_000)
    trigger: tuple[str, ...] = ()
    resume: tuple[str, ...] = ()
    allow_network: bool = False


class SchedulerResult(DomainModel):
    status: Literal["SUCCESS", "FAILED", "INTERRUPTED"]
    code: str | None = None
    reports_emitted: int = 0


def run_scheduler(
    config: LaunchConfig,
    settings: Settings,
    options: RunOptions,
    emit: Callable[[JobReport], None],
) -> SchedulerResult:
    if not settings.network_enabled(options.allow_network) and any(
        job.enabled
        and job.job_id in config.bindings
        and not isinstance(job.execution, RetentionJob)
        and config.bindings[job.job_id].adapter != "synthetic"
        for job in config.scheduler.jobs
    ):
        raise ValueError("NETWORK_DISABLED")
    resources = ExitStack()
    try:
        executors = bind_jobs(config, resources, options.allow_network, settings)
        if any(
            job.enabled
            and (
                isinstance(job.execution, RetentionJob)
                or (
                    job.execution.request
                    if isinstance(job.execution, BackfillJob)
                    else job.execution
                ).mode
                == CollectionMode.PERSIST
            )
            for job in config.scheduler.jobs
        ):
            resources.enter_context(writer_lease(config.storage_path))
        state = resources.enter_context(StateStore(config.state_path))
        scheduler = Scheduler(config.scheduler, state, executors, observation=settings.observation)
        return _drive(scheduler, options, emit, resources)
    finally:
        resources.close()


def _drive(
    scheduler: Scheduler,
    options: RunOptions,
    emit: Callable[[JobReport], None],
    resources: ExitStack,
) -> SchedulerResult:
    def stop(*_: object) -> None:
        scheduler.stop()

    handlers = {signum: signal(signum, stop) for signum in (SIGINT, SIGTERM)}
    end = monotonic() + options.duration if options.duration is not None else None
    emitted = 0
    code = None
    done = True
    try:
        for key in options.resume:
            if key not in scheduler.states() or not scheduler.resume(key):
                raise ValueError("SUSPENDED_JOB_NOT_AVAILABLE")
        for key in options.trigger:
            if key not in scheduler.states() or not scheduler.trigger(key):
                raise ValueError("MANUAL_JOB_NOT_AVAILABLE")
        iteration = 0
        while not scheduler.stopped and (end is None or monotonic() < end):
            for report in scheduler.tick():
                emit(report)
                emitted += 1
            iteration += 1
            if options.max_iterations is not None and iteration >= options.max_iterations:
                break
            wait = scheduler.settings.tick_seconds
            if end is not None:
                wait = min(wait, end - monotonic())
            scheduler.idle_wait(max(0.0, wait))
    except (OSError, SQLiteError, StorageError, ValueError):
        code = "SCHEDULER_OPERATION"
    finally:
        try:
            reports, done = scheduler.shutdown()
            for report in reports:
                emit(report)
                emitted += 1
        except (OSError, SQLiteError, ValidationError):
            scheduler.close_when_idle(resources.pop_all().close)
            return SchedulerResult(status="FAILED", code="SCHEDULER_STATE", reports_emitted=emitted)
        finally:
            for signum, handler in handlers.items():
                signal(signum, handler)
    if not done:
        scheduler.close_when_idle(resources.pop_all().close)
        return SchedulerResult(
            status="INTERRUPTED",
            code="SHUTDOWN_DEADLINE",
            reports_emitted=emitted,
        )
    return SchedulerResult(
        status="FAILED" if code else "SUCCESS",
        code=code,
        reports_emitted=emitted,
    )
