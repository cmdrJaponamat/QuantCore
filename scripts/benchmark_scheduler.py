"""Measure bounded scheduling, simulated I/O, DuckDB writes and restart locally."""

from argparse import ArgumentParser
from collections import Counter
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from json import dumps
from pathlib import Path
from resource import RUSAGE_SELF, getrusage
from statistics import mean
from tempfile import TemporaryDirectory
from threading import Lock
from time import perf_counter, sleep

from quantcore.adapters.base import SnapshotRequest
from quantcore.adapters.synthetic import SyntheticAdapter, SyntheticScenario
from quantcore.collector.collector import Collector
from quantcore.collector.models import CollectionMode, CollectionRequest
from quantcore.scheduler.engine import JobExecutor, Scheduler
from quantcore.scheduler.models import (
    CollectionJob,
    JobDefinition,
    JobOutcome,
    JobSchedule,
    JobStatus,
    Overlap,
    ProviderBudget,
    RateLimit,
    RetentionJob,
    RetryPolicy,
    SchedulerSettings,
)
from quantcore.scheduler.operations import retention_executor
from quantcore.scheduler.state import StateStore
from quantcore.storage.duckdb import DuckDBStorage


def run(seconds: float) -> dict:
    def now():
        return datetime.now(UTC)

    lock = Lock()
    waiting = []
    tick_times = []
    network_active = 0
    peak_network = 0
    maximum_pending = 0
    reports = []

    class MeasuredStorage(DuckDBStorage):
        @contextmanager
        def write_scope(self):
            start = perf_counter()
            with super().write_scope():
                waiting.append(perf_counter() - start)
                yield

    class SimulatedAdapter(SyntheticAdapter):
        def fetch_snapshot(self, request):
            nonlocal network_active, peak_network
            with lock:
                network_active += 1
                peak_network = max(peak_network, network_active)
            try:
                sleep(0.008)
                return super().fetch_snapshot(request)
            finally:
                with lock:
                    network_active -= 1

    with TemporaryDirectory(prefix="quantcore-scheduler-") as directory:
        root = Path(directory)
        with MeasuredStorage(root / "market.duckdb") as storage:
            initial = now()
            seed = SyntheticAdapter(
                observed_at=initial - timedelta(seconds=2),
                requested_at=initial,
                received_at=initial,
            )
            expiring = seed.fetch_snapshot(SnapshotRequest(market=seed.market_mapping))
            policy = expiring.usage_policy.model_copy(
                update={
                    "usage_policy_id": "benchmark-expiring",
                    "allowed_retention_period": timedelta(seconds=1),
                }
            )
            expiring = expiring.model_copy(
                update={
                    "usage_policy": policy,
                    "provenance": expiring.provenance.model_copy(
                        update={"usage_policy_id": policy.usage_policy_id}
                    ),
                }
            )
            storage.save_snapshot(expiring)
            jobs = []
            executors = {}
            budgets = {}

            def bind(index):
                def execute(invocation):
                    current = now()
                    adapter = SimulatedAdapter(
                        observed_at=invocation.scheduled_at - timedelta(microseconds=index),
                        requested_at=current,
                        received_at=current,
                        scenario=(
                            SyntheticScenario.PERMANENT_ERROR
                            if index == 5
                            else SyntheticScenario.TEMPORARY_ERROR
                            if index in (0, 3) and invocation.attempt == 1
                            else SyntheticScenario.FULL
                        ),
                    )
                    run = Collector(adapter, storage=storage).collect(
                        CollectionRequest(
                            mode=CollectionMode.PERSIST,
                            snapshot_request=SnapshotRequest(
                                market=adapter.market_mapping,
                                run_id=f"{invocation.run_id}:{invocation.attempt}",
                            ),
                        )
                    )
                    return JobOutcome(
                        status=JobStatus(run.status.value),
                        code=run.error_category,
                        retryable=run.retryable is True,
                        collection_run_id=run.run_id,
                        records_saved=run.records_saved,
                        duplicates=run.duplicate_count,
                    )

                return JobExecutor(execute)

            for index in range(6):
                provider = f"simulation-{index}"
                budgets[provider] = ProviderBudget(rate=RateLimit(requests=1, window_seconds=0.02))
                jobs.append(
                    JobDefinition(
                        job_id=provider,
                        provider=provider,
                        request_limit=1,
                        execution=CollectionJob(source_id=provider, mode=CollectionMode.PERSIST),
                        schedule=JobSchedule(interval_seconds=0.28 + index * 0.04),
                        timeout_seconds=2,
                        overlap=Overlap.QUEUE,
                        queue_limit=2,
                        retry=RetryPolicy(max_attempts=2, initial_delay_seconds=0.12),
                    )
                )
                executors[provider] = bind(index)
            cleanup = RetentionJob()
            jobs.append(
                JobDefinition(
                    job_id="retention",
                    execution=cleanup,
                    priority=10,
                    schedule=JobSchedule(interval_seconds=0.24),
                    timeout_seconds=2,
                )
            )
            executors["retention"] = retention_executor(cleanup, storage)
            config = SchedulerSettings(jobs=tuple(jobs), providers=budgets, network_workers=3)

            def tick(scheduler):
                nonlocal maximum_pending
                started = perf_counter()
                reports.extend(scheduler.tick())
                tick_times.append(perf_counter() - started)
                maximum_pending = max(
                    maximum_pending,
                    sum(len(state.pending) for state in scheduler.states().values()),
                )

            started = perf_counter()
            ends = started + seconds
            path = root / "ops.sqlite"
            restart_at = None
            with StateStore(path) as ops:
                scheduler = Scheduler(config, ops, executors, jitter=lambda: 0.5)
                try:
                    while perf_counter() < ends:
                        tick(scheduler)
                        if any(report.status == JobStatus.RETRY_WAIT for report in reports):
                            break
                        sleep(0.004)
                finally:
                    tail, drained = scheduler.shutdown()
                    assert drained
                    reports.extend(tail)
                    restart_at = perf_counter()
            with StateStore(path) as ops:
                scheduler = Scheduler(config, ops, executors, jitter=lambda: 0.5)
                try:
                    restart_duration = perf_counter() - restart_at
                    while perf_counter() < ends:
                        tick(scheduler)
                        sleep(0.004)
                finally:
                    tail, drained = scheduler.shutdown()
                    assert drained
                    reports.extend(tail)
            elapsed = perf_counter() - started
            retries = {
                report.run_id: report for report in reports if report.status == JobStatus.RETRY_WAIT
            }
            replays = [
                (report.started_at - retries[report.run_id].finished_at).total_seconds()
                for report in reports
                if report.attempt > 1 and report.run_id in retries
            ]
            cleanup_delays = [r.delay_seconds for r in reports if r.job_type == "RETENTION"]
            return {
                "seconds": elapsed,
                "attempts": len(reports),
                "attempts_per_second": len(reports) / elapsed,
                "statuses": dict(Counter(r.status for r in reports)),
                "tick_mean_ms": mean(tick_times) * 1000,
                "tick_max_ms": max(tick_times) * 1000,
                "schedule_delay_mean_ms": mean(r.delay_seconds for r in reports) * 1000,
                "schedule_delay_max_ms": max(r.delay_seconds for r in reports) * 1000,
                "retry_delay_mean_ms": mean(replays) * 1000 if replays else None,
                "retry_attempts": len(replays),
                "max_concurrent_network": peak_network,
                "max_pending": maximum_pending,
                "storage_lock_wait_max_ms": max(waiting, default=0) * 1000,
                "storage_lock_wait_mean_ms": mean(waiting) * 1000 if waiting else None,
                "cleanup_delay_max_ms": max(cleanup_delays, default=0) * 1000,
                "cleanup_runs": len(cleanup_delays),
                "cleaned_records": sum(r.outcome.records_deleted or 0 for r in reports),
                "restart_ms": restart_duration * 1000,
                "recovered_retry": any(
                    r.attempt > 1 and r.run_id == next(iter(retries), None) for r in reports
                ),
                "observations": storage.get_storage_stats().observations,
                "peak_rss_kib": getrusage(RUSAGE_SELF).ru_maxrss,
            }


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--seconds", type=float, default=3)
    args = parser.parse_args()
    if not 2 <= args.seconds <= 60:
        parser.error("INVALID_DURATION")
    print(dumps(run(args.seconds), indent=2))
