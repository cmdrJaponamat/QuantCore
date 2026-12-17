"""Controlled-clock checks for the local coordinator and scheduled operations."""

from datetime import UTC, datetime, timedelta
from threading import Event, Lock

import duckdb
import pytest

from quantcore.adapters.base import MarketRequest, SnapshotRequest, SnapshotResult
from quantcore.adapters.synthetic import SyntheticHistoryAdapter
from quantcore.backfill.checkpoints import CheckpointStore
from quantcore.backfill.engine import BackfillEngine
from quantcore.backfill.models import BackfillRequest, TimeRange
from quantcore.collector.errors import ErrorCategory
from quantcore.core.enums import MarketDataType
from quantcore.core.execution import before_request, checkpoint
from quantcore.quality.engine import QualityEngine
from quantcore.scheduler.engine import JobExecutor, Scheduler
from quantcore.scheduler.models import (
    BackfillJob,
    CollectionJob,
    JobCode,
    JobDefinition,
    JobOutcome,
    JobSchedule,
    JobStatus,
    Misfire,
    Overlap,
    ProviderBudget,
    RateLimit,
    RetentionJob,
    RetryPolicy,
    SchedulerSettings,
)
from quantcore.scheduler.operations import (
    backfill_executor,
    collection_executor,
    retention_executor,
)
from quantcore.scheduler.state import StateStore
from quantcore.storage.base import StorageError, StoragePolicyError
from quantcore.storage.duckdb import DuckDBStorage
from quantcore.storage.raw import RawArchive

ORIGIN = datetime(2026, 12, 17, tzinfo=UTC)
HOUR = timedelta(hours=1)


class FakeClock:
    def __init__(self) -> None:
        self._lock = Lock()
        self.elapsed = 0.0
        self.wall = ORIGIN

    def now(self) -> datetime:
        with self._lock:
            return self.wall

    def steady(self) -> float:
        with self._lock:
            return self.elapsed

    def move(self, seconds: float, *, wall_only: bool = False) -> None:
        with self._lock:
            self.wall += timedelta(seconds=seconds)
            if not wall_only:
                self.elapsed += seconds

    def pause(self, stop: Event, seconds: float) -> bool:
        if not stop.is_set():
            self.move(seconds)
        return stop.is_set()


def make_job(job_id="quotes", **changes):
    return JobDefinition.model_validate(
        {
            "job_id": job_id,
            "execution": CollectionJob(source_id=job_id),
            "schedule": JobSchedule(interval_seconds=10),
            "timeout_seconds": 5,
            "provider": job_id,
            "request_limit": 3,
            **changes,
        }
    )


def settings(*jobs, **changes):
    budgets = {
        job.provider: ProviderBudget(rate=RateLimit(requests=1, window_seconds=0.1))
        for job in jobs
        if job.provider
    }
    return SchedulerSettings.model_validate({"jobs": jobs, "providers": budgets, **changes})


def make_scheduler(config, store, clock, executors, **extra):
    return Scheduler(
        config,
        store,
        executors,
        clock=clock.now,
        steady=clock.steady,
        jitter=lambda: 0.5,
        pause=clock.pause,
        **extra,
    )


def success(_):
    return JobOutcome(status=JobStatus.SUCCESS)


def settle(scheduler):
    reports = list(scheduler.tick())
    for _ in range(25):
        if not scheduler.in_flight:
            return reports
        assert scheduler.wait_for_progress(3)
        reports.extend(scheduler.tick())
    raise AssertionError("bounded test did not settle")


def test_schedule_offset_and_wall_clock_correction(tmp_path):
    clock = FakeClock()
    job = make_job(
        schedule=JobSchedule(
            interval_seconds=10,
            offset_seconds=2,
            publication_delay_seconds=1,
        )
    )
    with StateStore(tmp_path / "ops.sqlite") as state:
        scheduler = make_scheduler(settings(job), state, clock, {"quotes": JobExecutor(success)})
        try:
            assert scheduler.states()["quotes"].next_scheduled_at == ORIGIN + timedelta(seconds=3)
            assert not settle(scheduler)
            clock.move(3)
            (report,) = settle(scheduler)
            assert report.scheduled_at == report.started_at == clock.now()
            assert report.delay_seconds == report.duration_seconds == 0
            assert report.next_scheduled_at == ORIGIN + timedelta(seconds=13)
            clock.move(-2, wall_only=True)
            assert not settle(scheduler)
            assert scheduler.states()["quotes"].last_success_at == report.finished_at
        finally:
            scheduler.shutdown()


@pytest.mark.parametrize(
    ("overlap", "pending_seconds", "missed"),
    [
        (Overlap.SKIP, (), 3),
        (Overlap.COALESCE, (30,), 2),
        (Overlap.QUEUE, (10, 20), 1),
    ],
)
def test_overlap_is_bounded_even_while_running(tmp_path, overlap, pending_seconds, missed):
    clock = FakeClock()
    waiting = Event()
    release = Event()

    def block(_):
        waiting.set()
        assert release.wait(3)
        return success(None)

    job = make_job(overlap=overlap, queue_limit=2, timeout_seconds=60)
    with StateStore(tmp_path / "ops.sqlite") as state:
        scheduler = make_scheduler(settings(job), state, clock, {"quotes": JobExecutor(block)})
        try:
            scheduler.tick()
            assert waiting.wait(3)
            clock.move(30)
            scheduler.tick()
            current = scheduler.states()["quotes"]
            assert scheduler.in_flight == 1
            assert current.pending == tuple(ORIGIN + timedelta(seconds=s) for s in pending_seconds)
            assert current.missed_runs == missed
        finally:
            release.set()
            scheduler.shutdown()


@pytest.mark.parametrize(
    ("misfire", "started", "missed"),
    [
        (Misfire.SKIP, False, 4),
        (Misfire.LATEST, True, 3),
    ],
)
def test_downtime_records_misfires_without_reconstructing_slots(tmp_path, misfire, started, missed):
    clock = FakeClock()
    job = make_job(
        schedule=JobSchedule(
            interval_seconds=10,
            misfire=misfire,
            misfire_grace_seconds=1,
        )
    )
    config = settings(job)
    path = tmp_path / "ops.sqlite"
    with StateStore(path) as state:
        scheduler = make_scheduler(config, state, clock, {"quotes": JobExecutor(success)})
        scheduler.shutdown()
    clock.move(35)
    with StateStore(path) as state:
        scheduler = make_scheduler(config, state, clock, {"quotes": JobExecutor(success)})
        try:
            reports = settle(scheduler)
            assert bool(reports) == started
            assert scheduler.states()["quotes"].missed_runs == missed
            if started:
                assert reports[0].scheduled_at == ORIGIN + timedelta(seconds=30)
                assert reports[0].delay_seconds == 5
        finally:
            scheduler.shutdown()


def test_exponential_jitter_retry_after_provider_and_attempt_cap(tmp_path):
    clock = FakeClock()
    retry = RetryPolicy(
        max_attempts=3,
        initial_delay_seconds=2,
        max_delay_seconds=6,
        jitter_fraction=0.5,
        budget_seconds=20,
    )
    assert retry.delay(1, 0) == timedelta(seconds=1)
    assert retry.delay(1, 1) == timedelta(seconds=3)
    assert retry.delay(4, 1) == timedelta(seconds=6)
    job = make_job(retry=retry, schedule=JobSchedule(interval_seconds=60))

    def fail(invocation):
        before_request("/ohlc")
        return JobOutcome(
            status=JobStatus.FAILED,
            code=ErrorCategory.RATE_LIMIT,
            retryable=True,
            retry_after=timedelta(seconds=5) if invocation.attempt == 1 else None,
        )

    with StateStore(tmp_path / "ops.sqlite") as store:
        scheduler = make_scheduler(settings(job), store, clock, {"quotes": JobExecutor(fail)})
        try:
            (first,) = settle(scheduler)
            assert first.status == JobStatus.RETRY_WAIT
            assert first.next_attempt_at == ORIGIN + timedelta(seconds=5)
            clock.move(4)
            assert not settle(scheduler)
            clock.move(1)
            (second,) = settle(scheduler)
            assert second.next_attempt_at == ORIGIN + timedelta(seconds=9)
            clock.move(4)
            (third,) = settle(scheduler)
            assert third.status == JobStatus.FAILED and third.attempt == 3
            assert first.run_id == second.run_id == third.run_id
            assert third.consecutive_failures == 1
        finally:
            scheduler.shutdown()


@pytest.mark.parametrize(
    "code",
    [
        ErrorCategory.AUTHENTICATION,
        ErrorCategory.STORAGE,
        ErrorCategory.POLICY,
        ErrorCategory.CONFIGURATION,
    ],
)
def test_permanent_errors_are_not_retried(tmp_path, code):
    clock = FakeClock()
    job = make_job(retry=RetryPolicy(max_attempts=3))

    def fail(_):
        if code == ErrorCategory.STORAGE:
            raise StorageError("untrusted detail")
        return JobOutcome(
            status=JobStatus.POLICY_BLOCKED if code == ErrorCategory.POLICY else JobStatus.FAILED,
            code=code,
        )

    with StateStore(tmp_path / "ops.sqlite") as store:
        scheduler = make_scheduler(settings(job), store, clock, {"quotes": JobExecutor(fail)})
        try:
            (report,) = settle(scheduler)
            assert report.outcome.code == code and report.next_attempt_at is None
            assert "untrusted" not in report.model_dump_json()
            assert scheduler.states()["quotes"].last_success_at is None
        finally:
            scheduler.shutdown()


def test_provider_budget_survives_restart_and_paces_endpoint_requests(tmp_path):
    clock = FakeClock()
    a = make_job("a", provider="shared", request_limit=2, timeout_seconds=20)
    b = make_job("b", provider="shared", request_limit=1, timeout_seconds=20)
    config = settings(
        a,
        b,
        providers={
            "shared": ProviderBudget(
                rate=RateLimit(requests=2, window_seconds=2),
                endpoints={"/items": RateLimit(requests=1, window_seconds=3)},
            )
        },
    )
    moments = []

    def executor(invocation):
        for _ in range(3 if invocation.job_id == "a" else 1):
            before_request("/items")
            moments.append((invocation.job_id, clock.steady()))
        return success(None)

    path = tmp_path / "ops.sqlite"
    bindings = {job: JobExecutor(executor) for job in ("a", "b")}
    with StateStore(path) as store:
        scheduler = make_scheduler(config, store, clock, bindings)
        (first,) = settle(scheduler)
        assert first.status == JobStatus.PARTIAL
        assert first.outcome.code == JobCode.REQUEST_BUDGET and first.requests == 2
        scheduler.shutdown()
    with StateStore(path) as store:
        scheduler = make_scheduler(config, store, clock, bindings)
        try:
            assert not settle(scheduler)
            clock.move(1)
            (second,) = settle(scheduler)
            assert second.job_id == "b" and second.requests == 1
            assert moments == [("a", 0), ("a", 3), ("b", 6)]
        finally:
            scheduler.shutdown()


def test_budget_ends_while_retry_is_waiting(tmp_path):
    clock = FakeClock()
    job = make_job(
        retry=RetryPolicy(max_attempts=2, budget_seconds=2),
        schedule=JobSchedule(interval_seconds=30),
    )

    def temporary(_):
        return JobOutcome(
            status=JobStatus.FAILED, code=ErrorCategory.SOURCE_UNAVAILABLE, retryable=True
        )

    with StateStore(tmp_path / "ops.sqlite") as store:
        scheduler = make_scheduler(settings(job), store, clock, {"quotes": JobExecutor(temporary)})
        try:
            (first,) = settle(scheduler)
            assert first.status == JobStatus.RETRY_WAIT
            clock.move(3)
            (report,) = settle(scheduler)
            assert report == scheduler.states()["quotes"].last_report
            assert report.status == JobStatus.FAILED and report.next_attempt_at is None
        finally:
            scheduler.shutdown()


def test_timeout_and_shutdown_leave_no_unconfirmed_success(tmp_path):
    clock = FakeClock()
    job = make_job(timeout_seconds=2)
    alive = Event()
    release = Event()
    closed = Event()

    def slow(_):
        alive.set()
        assert release.wait(3)
        checkpoint()
        return success(None)

    with StateStore(tmp_path / "timeout.sqlite") as store:
        scheduler = make_scheduler(settings(job), store, clock, {"quotes": JobExecutor(slow)})
        scheduler.tick()
        assert alive.wait(3)
        clock.move(3)
        release.set()
        (report,) = settle(scheduler)
        assert report.status == JobStatus.TIMED_OUT and report.duration_seconds == 3
        scheduler.shutdown()

    alive.clear()
    release.clear()
    clock.move(7)
    with StateStore(tmp_path / "stopped.sqlite") as store:
        scheduler = make_scheduler(
            settings(job, shutdown_timeout_seconds=0.01),
            store,
            clock,
            {"quotes": JobExecutor(slow)},
        )
        scheduler.tick()
        assert alive.wait(3)
        reports, drained = scheduler.shutdown()
        assert not drained and not reports
        assert store.load("quotes").active.running
        scheduler.close_when_idle(closed.set)
        release.set()
        assert closed.wait(3)


def test_same_state_file_rejects_second_coordinator(tmp_path):
    path = tmp_path / "ops.sqlite"
    with StateStore(path), pytest.raises(BlockingIOError):
        StateStore(path)


def test_update_capability_rejects_overpolling(tmp_path):
    with (
        StateStore(tmp_path / "ops.sqlite") as store,
        pytest.raises(ValueError, match="JOB_EXECUTOR_OR_POLL_INTERVAL"),
    ):
        clock = FakeClock()
        make_scheduler(settings(make_job()), store, clock, {"quotes": JobExecutor(success, HOUR)})


def test_committed_collection_recovered_without_duplicate_observations(tmp_path, monkeypatch):
    clock = FakeClock()
    adapter = SyntheticHistoryAdapter(observed_at=ORIGIN - timedelta(seconds=2))
    collection = CollectionJob(source_id=adapter.source.source_id, mode="PERSIST")
    job = make_job(execution=collection)
    retention = make_job("clean", execution=RetentionJob(), provider=None, request_limit=None)
    config = settings(job, retention)
    checkpoint_path = tmp_path / "ops.sqlite"
    market_path = tmp_path / "market.duckdb"

    def bind(storage):
        return {
            "quotes": collection_executor(
                collection,
                adapter,
                adapter.market_mapping,
                storage=storage,
                clock=clock.now,
            ),
            "clean": retention_executor(retention.execution, storage),
        }

    with (
        StateStore(checkpoint_path) as store,
        DuckDBStorage(market_path, clock=clock.now) as storage,
    ):
        scheduler = make_scheduler(config, store, clock, bind(storage))
        scheduler.tick()
        while any(not f.done() for f in scheduler._futures.values()):
            # Simulate the point of process failure after worker I/O and before coordinator harvest.
            for f in tuple(scheduler._futures.values()):
                f.result(timeout=3)
        assert storage.get_storage_stats().observations == 3
        pending = store.load("quotes")
        assert pending.active.running and pending.last_success_at is None
        with monkeypatch.context() as patch:
            patch.setattr(scheduler, "_harvest", lambda: ())
            scheduler.shutdown()
    clock.move(1)
    with (
        StateStore(checkpoint_path) as store,
        DuckDBStorage(market_path, clock=clock.now) as storage,
    ):
        scheduler = make_scheduler(config, store, clock, bind(storage))
        try:
            reports = {report.job_id: report for report in settle(scheduler)}
            recovered = reports["quotes"]
            assert recovered.run_id == pending.active.run_id and recovered.attempt == 1
            assert recovered.status == JobStatus.SUCCESS
            assert recovered.outcome.records_saved == 0 and recovered.outcome.duplicates == 3
            assert scheduler.states()["quotes"].interrupted_runs == 1
            assert storage.get_storage_stats().observations == 3
        finally:
            scheduler.shutdown()


def test_scheduled_retention_recovers_managed_copies_and_blocks_ttl_persist(tmp_path, monkeypatch):
    clock = FakeClock()
    adapter = SyntheticHistoryAdapter(observed_at=ORIGIN - timedelta(seconds=2))
    original = adapter.fetch_snapshot(SnapshotRequest(market=adapter.market_mapping))
    values = original.model_dump()
    values["usage_policy"]["allowed_retention_period"] = timedelta(seconds=3)
    values["usage_policy"]["usage_policy_id"] = "scheduler-ttl"
    values["provenance"]["usage_policy_id"] = "scheduler-ttl"
    values["response"]["raw_body"] = b'{"test": "synthetic expiry"}'
    bounded = SnapshotResult.model_validate(values)
    task = CollectionJob(source_id=adapter.source.source_id, mode="PERSIST")
    jobs = (
        make_job(execution=task, schedule=JobSchedule(interval_seconds=60)),
        make_job(
            "clean",
            execution=RetentionJob(),
            provider=None,
            request_limit=None,
            schedule=JobSchedule(interval_seconds=60, offset_seconds=3),
            retry=RetryPolicy(max_attempts=2),
        ),
    )
    raw = RawArchive(tmp_path / "bronze", clock=clock.now)
    export = tmp_path / "controlled.parquet"
    database = tmp_path / "market.duckdb"
    state_path = tmp_path / "ops.sqlite"

    def bind(storage):
        return {
            "quotes": collection_executor(
                task, adapter, adapter.market_mapping, clock=clock.now, storage=storage
            ),
            "clean": retention_executor(jobs[1].execution, storage, raw),
        }

    with DuckDBStorage(database, clock=clock.now) as storage, StateStore(state_path) as store:
        # Seed explicitly allowed bounded fixtures through Storage for cleanup verification.
        receipt = raw.save(bounded)
        linked = bounded.model_copy(
            update={
                "response": bounded.response.model_copy(
                    update={"bronze_archive_id": receipt.archive_id}
                )
            }
        )
        quality = QualityEngine()
        assessment = quality.begin(
            "scheduler-ttl-seed",
            adapter.source.source_id,
            adapter.market_mapping.market_segment_id,
            MarketDataType.OFFER_SNAPSHOT,
            "PERSIST",
            clock.now(),
        )
        quality.assess(
            assessment,
            linked,
            SnapshotRequest(market=adapter.market_mapping),
            adapter.source,
            clock.now(),
        )
        storage.save_with_quality(lambda: storage.save_snapshot(linked), linked, assessment)
        assert storage.read_quality(response_id=bounded.response.response_id)
        assert storage.export_parquet(export) == 3

        scheduler = make_scheduler(settings(*jobs), store, clock, bind(storage))
        try:
            # Give Collector a valid typed response with the same bounded policy.
            fetch = adapter.fetch_snapshot

            def with_ttl(spec):
                populated = fetch(spec)
                return populated.model_copy(
                    update={
                        "usage_policy": bounded.usage_policy,
                        "provenance": populated.provenance.model_copy(
                            update={"usage_policy_id": bounded.usage_policy.usage_policy_id}
                        ),
                    }
                )

            monkeypatch.setattr(adapter, "fetch_snapshot", with_ttl)
            (blocked,) = settle(scheduler)
            assert blocked.status == JobStatus.POLICY_BLOCKED
            clock.move(3)
            assert not storage.read_observations()
            assert not storage.read_quality()
            with pytest.raises(StoragePolicyError):
                raw.read(receipt.archive_id)

            def fail(*_):
                raise OSError("private file error")

            with monkeypatch.context() as patch:
                patch.setattr(raw, "retire", fail)
                (partial,) = settle(scheduler)
            assert partial.status == JobStatus.RETRY_WAIT
            assert partial.outcome.records_deleted >= 5 and not export.exists()
        finally:
            scheduler.shutdown()
    clock.move(1)
    with DuckDBStorage(database, clock=clock.now) as storage, StateStore(state_path) as store:
        scheduler = make_scheduler(settings(*jobs), store, clock, bind(storage))
        try:
            (resumed,) = settle(scheduler)
            assert resumed.job_id == "clean" and resumed.attempt == 2
            assert resumed.status == JobStatus.SUCCESS and resumed.outcome.files_deleted == 1
            assert not storage.read_quality()
        finally:
            scheduler.shutdown()
    with duckdb.connect(str(database), read_only=True) as db:
        assert db.execute("SELECT COUNT(*) FROM quality_assessments").fetchone() == (0,)


def test_manual_backfill_uses_same_rate_budget_and_durable_checkpoint(tmp_path):
    clock = FakeClock()
    adapter = SyntheticHistoryAdapter(observed_at=ORIGIN - timedelta(seconds=2))
    mapping = adapter.get_instruments(MarketRequest(market=adapter.market_mapping)).mappings[0]
    spec = BackfillRequest(
        market=adapter.market_mapping,
        instruments=(mapping,),
        resolution="1h",
        interval=TimeRange(start=ORIGIN - 3 * HOUR, end=ORIGIN - HOUR),
        data_type=MarketDataType.OFFER_HISTORY,
        batch_size=1,
        request_budget=2,
        mode="PERSIST",
    )
    backfill = BackfillJob(request=spec)
    job = make_job("backfill", execution=backfill, request_limit=2, schedule=None)
    cleanup = make_job("clean", execution=RetentionJob(), provider=None, request_limit=None)
    path = tmp_path / "market.duckdb"
    checkpoints = CheckpointStore(tmp_path / "checkpoints")
    with StateStore(tmp_path / "ops.sqlite") as store, DuckDBStorage(path, clock=clock.now) as db:
        runner = BackfillEngine(adapter, storage=db, clock=clock.now, checkpoints=checkpoints)
        scheduler = make_scheduler(
            settings(job, cleanup),
            store,
            clock,
            {
                "backfill": backfill_executor(backfill, runner, clock=clock.now),
                "clean": retention_executor(cleanup.execution, db),
            },
        )
        try:
            assert scheduler.trigger("backfill") and not scheduler.trigger("backfill")
            report = {r.job_id: r for r in settle(scheduler)}["backfill"]
            assert report.status == JobStatus.SUCCESS and report.requests == 2
            assert report.outcome.backfill_id == report.run_id
            assert len(db.read_history()) == 2
            assert (checkpoints.directory / f"{report.run_id}.json").is_file()
            assert runner.run(spec, checkpoint_id=report.run_id).requests_this_run == 0
        finally:
            scheduler.shutdown()


def test_permanent_authentication_suspends_until_explicit_resume(tmp_path):
    clock = FakeClock()
    job = make_job()
    needs_access = True

    def execute(_):
        if needs_access:
            return JobOutcome(status=JobStatus.FAILED, code=ErrorCategory.AUTHENTICATION)
        return success(None)

    with StateStore(tmp_path / "ops.sqlite") as state:
        scheduler = make_scheduler(settings(job), state, clock, {"quotes": JobExecutor(execute)})
        try:
            assert settle(scheduler)[0].outcome.code == ErrorCategory.AUTHENTICATION
            assert scheduler.states()["quotes"].suspended_code == ErrorCategory.AUTHENTICATION
            clock.move(35)
            assert not settle(scheduler)
            needs_access = False
            assert scheduler.resume("quotes")
            assert scheduler.states()["quotes"].missed_runs == 3
            clock.move(5)
            assert settle(scheduler)[0].status == JobStatus.SUCCESS
        finally:
            scheduler.shutdown()


def test_umbral_transport_hook_counts_http_requests_and_clips_timeout(tmp_path):
    import httpx

    from quantcore.adapters.umbral import UmbralMarketAdapter
    from quantcore.adapters.umbral.config import UmbralSettings

    clock = FakeClock()
    requests = []

    def respond(request):
        requests.append(request)
        return httpx.Response(429, headers={"Retry-After": "11"})

    with (
        UmbralMarketAdapter(
            UmbralSettings(_env_file=None), clock=clock.now, transport=httpx.MockTransport(respond)
        ) as adapter,
        StateStore(tmp_path / "ops.sqlite") as store,
    ):
        task = CollectionJob(source_id=adapter.source.source_id)
        job = make_job(
            execution=task,
            schedule=JobSchedule(interval_seconds=3600),
            request_limit=1,
            timeout_seconds=2,
        )
        scheduler = make_scheduler(
            settings(job),
            store,
            clock,
            {"quotes": collection_executor(task, adapter, adapter.market_mapping, clock=clock.now)},
        )
        try:
            (report,) = settle(scheduler)
            assert report.requests == len(requests) == 1
            assert report.outcome.code == ErrorCategory.RATE_LIMIT
            assert report.outcome.retry_after == timedelta(seconds=11)
            assert requests[0].extensions["timeout"]["read"] <= 2
            assert store.deadlines()["quotes", ""] == ORIGIN + timedelta(seconds=11)
        finally:
            scheduler.shutdown()


def test_cooperative_shutdown_persists_interruption_and_stops_dispatching(tmp_path):
    clock = FakeClock()
    job = make_job()
    started = Event()
    release = Event()

    def execute(_):
        started.set()
        assert release.wait(3)
        checkpoint()
        return success(None)

    with StateStore(tmp_path / "ops.sqlite") as store:
        scheduler = make_scheduler(settings(job), store, clock, {"quotes": JobExecutor(execute)})
        scheduler.tick()
        assert started.wait(3)
        scheduler.stop()
        clock.move(10)
        release.set()
        reports, drained = scheduler.shutdown()
        assert drained and len(reports) == 1
        assert reports[0].status == JobStatus.INTERRUPTED
        saved = store.load("quotes")
        assert saved.active.attempt == 0 and not saved.active.running
        assert saved.last_success_at is None and not saved.pending


def test_provider_retry_after_beyond_datetime_range_is_fail_closed(tmp_path):
    clock = FakeClock()
    halted = make_job("halted")
    independent = make_job("independent")

    def excessive(_):
        return JobOutcome(
            status=JobStatus.FAILED,
            code=ErrorCategory.RATE_LIMIT,
            retryable=True,
            retry_after=timedelta.max,
        )

    with StateStore(tmp_path / "ops.sqlite") as store:
        scheduler = make_scheduler(
            settings(halted, independent),
            store,
            clock,
            {
                "halted": JobExecutor(excessive),
                "independent": JobExecutor(success),
            },
        )
        try:
            reports = {report.job_id: report for report in settle(scheduler)}
            assert reports["halted"].outcome.code == ErrorCategory.RATE_LIMIT
            assert store.deadlines()["halted", ""] == datetime.max.replace(tzinfo=UTC)
            assert reports["independent"].status == JobStatus.SUCCESS
            clock.move(10)
            assert [report.job_id for report in settle(scheduler)] == ["independent"]
        finally:
            scheduler.shutdown()
