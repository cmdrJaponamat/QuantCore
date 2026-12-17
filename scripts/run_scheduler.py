"""Run a configured local scheduler and emit metadata-only JSON reports."""

from argparse import ArgumentParser
from contextlib import ExitStack
from datetime import UTC, datetime, timedelta
from pathlib import Path
from signal import SIGINT, SIGTERM, signal
from sqlite3 import Error as SQLiteError
from time import monotonic
from typing import Literal

from pydantic import Field, ValidationError

from quantcore.adapters.crypto.adapter import CCXTMarketAdapter
from quantcore.adapters.crypto.config import CCXTSettings
from quantcore.adapters.synthetic import SyntheticHistoryAdapter
from quantcore.adapters.umbral import UmbralMarketAdapter
from quantcore.adapters.umbral.config import UmbralSettings
from quantcore.backfill.checkpoints import CheckpointStore
from quantcore.backfill.engine import BackfillEngine
from quantcore.config import Settings
from quantcore.core.errors import AdapterError
from quantcore.core.models import DomainModel
from quantcore.logging_config import configure_logging
from quantcore.scheduler.engine import JobExecutor, Scheduler
from quantcore.scheduler.models import BackfillJob, CollectionJob, RetentionJob, SchedulerSettings
from quantcore.scheduler.operations import (
    backfill_executor,
    collection_executor,
    retention_executor,
)
from quantcore.scheduler.state import StateStore
from quantcore.storage.base import StorageError
from quantcore.storage.duckdb import DuckDBStorage
from quantcore.storage.raw import RawArchive


class SourceBinding(DomainModel):
    adapter: Literal["synthetic", "umbral", "ccxt"]
    umbral: UmbralSettings | None = None
    ccxt: CCXTSettings | None = None


class LaunchConfig(DomainModel):
    scheduler: SchedulerSettings
    state_path: Path
    storage_path: Path
    raw_root: Path | None = None
    exports_root: Path | None = None
    checkpoints_root: Path | None = None
    bindings: dict[str, SourceBinding] = Field(default_factory=dict)


def _clock() -> datetime:
    return datetime.now(UTC)


def _bindings(
    config: LaunchConfig,
    resources: ExitStack,
    allow_network: bool,
) -> dict[str, JobExecutor]:
    storage = DuckDBStorage(config.storage_path, managed_exports_root=config.exports_root)
    resources.callback(storage.close)
    raw = RawArchive(config.raw_root) if config.raw_root is not None else None
    result = {}
    collection_scopes = set()
    for job in config.scheduler.jobs:
        if not job.enabled:
            continue
        execution = job.execution
        if isinstance(execution, RetentionJob):
            result[job.job_id] = retention_executor(execution, storage, raw)
            continue
        binding = config.bindings[job.job_id]
        if binding.adapter != "synthetic" and not allow_network:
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
            result[job.job_id] = collection_executor(
                execution,
                adapter,
                adapter.market_mapping,
                clock=_clock,
                storage=storage,
                raw=raw,
            )
        elif isinstance(execution, BackfillJob):
            if config.checkpoints_root is None:
                raise ValueError("BACKFILL_CHECKPOINT_DIRECTORY_REQUIRED")
            engine = BackfillEngine(
                adapter,
                storage=storage,
                checkpoints=CheckpointStore(config.checkpoints_root),
            )
            result[job.job_id] = backfill_executor(execution, engine, clock=_clock)
    return result


def main(argv: list[str] | None = None) -> int:
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--max-iterations", type=int)
    parser.add_argument("--duration", type=float)
    parser.add_argument("--trigger", action="append", default=[])
    parser.add_argument("--resume", action="append", default=[])
    parser.add_argument("--allow-network", action="store_true")
    args = parser.parse_args(argv)
    if args.max_iterations is not None and args.max_iterations < 1:
        parser.error("INVALID_ITERATIONS")
    if args.duration is not None and not 0 < args.duration <= 31_536_000:
        parser.error("INVALID_DURATION")
    resources = ExitStack()
    try:
        try:
            config = LaunchConfig.model_validate_json(args.config.read_bytes())
            configure_logging(Settings().log_level)
            executors = _bindings(config, resources, args.allow_network)
            state = resources.enter_context(StateStore(config.state_path))
            scheduler = Scheduler(config.scheduler, state, executors)
        except (OSError, SQLiteError, ValidationError, AdapterError, KeyError, ValueError):
            print('{"status":"FAILED","code":"SCHEDULER_STARTUP"}')
            return 2

        def stop(*_: object) -> None:
            scheduler.stop()

        previous_handlers = {signum: signal(signum, stop) for signum in (SIGINT, SIGTERM)}

        limit = monotonic() + args.duration if args.duration is not None else None
        iteration = 0
        exit_code = 0
        try:
            for job_id in args.resume:
                if job_id not in scheduler.states() or not scheduler.resume(job_id):
                    raise ValueError("SUSPENDED_JOB_NOT_AVAILABLE")
            for job_id in args.trigger:
                if job_id not in scheduler.states() or not scheduler.trigger(job_id):
                    raise ValueError("MANUAL_JOB_NOT_AVAILABLE")
            while not scheduler.stopped:
                if limit is not None and monotonic() >= limit:
                    break
                for report in scheduler.tick():
                    print(report.model_dump_json(), flush=True)
                iteration += 1
                if args.max_iterations is not None and iteration >= args.max_iterations:
                    break
                remaining = (
                    limit - monotonic() if limit is not None else config.scheduler.tick_seconds
                )
                scheduler.idle_wait(max(0.0, min(config.scheduler.tick_seconds, remaining)))
        except (OSError, SQLiteError, StorageError, ValueError):
            print('{"status":"FAILED","code":"SCHEDULER_OPERATION"}', flush=True)
            exit_code = 1
        finally:
            try:
                reports, complete = scheduler.shutdown()
            except (OSError, SQLiteError, ValidationError):
                print('{"status":"FAILED","code":"SCHEDULER_STATE"}', flush=True)
                scheduler.close_when_idle(resources.pop_all().close)
                return 1
            finally:
                for signum, handler in previous_handlers.items():
                    signal(signum, handler)
            for report in reports:
                print(report.model_dump_json(), flush=True)
            if not complete:
                print('{"status":"INTERRUPTED","code":"SHUTDOWN_DEADLINE"}', flush=True)
                # Release I/O when workers return.
                scheduler.close_when_idle(resources.pop_all().close)
                exit_code = 3
        return exit_code
    finally:
        resources.close()


if __name__ == "__main__":
    raise SystemExit(main())
