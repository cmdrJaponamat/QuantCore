"""One coordinator, independent UTC schedules and bounded worker lanes."""

import logging
from collections.abc import Callable
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from json import dumps
from os import getpid
from random import random
from threading import Event, Lock
from time import monotonic
from uuid import uuid4

from pydantic import TypeAdapter

from quantcore.collector.errors import ErrorCategory
from quantcore.core.execution import ExecutionHooks, bounded_deadline, execution_scope
from quantcore.core.models import Instant
from quantcore.observability.logging import event
from quantcore.observability.models import Heartbeat, OperationalSettings, SupervisorPhase
from quantcore.scheduler.limits import ExecutionStopped, RequestLimiter
from quantcore.scheduler.models import (
    JobCode,
    JobDefinition,
    JobOutcome,
    JobReport,
    JobState,
    JobStatus,
    Misfire,
    Overlap,
    RetentionJob,
    ScheduledWork,
    SchedulerSettings,
)
from quantcore.scheduler.state import StateStore
from quantcore.storage.base import StorageError, StoragePolicyError

_INSTANT = TypeAdapter(Instant)
_LOG = logging.getLogger(__name__)
_SUCCESS = frozenset((JobStatus.SUCCESS, JobStatus.NO_UPDATE, JobStatus.EMPTY))
_SUSPEND = frozenset(
    (
        ErrorCategory.AUTHENTICATION,
        ErrorCategory.CONFIGURATION,
        ErrorCategory.POLICY,
        ErrorCategory.SCHEMA_MISMATCH,
        ErrorCategory.UNSUPPORTED_OPERATION,
    )
)


@dataclass(frozen=True)
class JobInvocation:
    job_id: str
    run_id: str
    scheduled_at: datetime
    attempt: int


@dataclass(frozen=True)
class JobExecutor:
    execute: Callable[[JobInvocation], JobOutcome]
    update_frequency: timedelta | None = None


def validate_executors(settings: SchedulerSettings, executors: dict[str, JobExecutor]) -> None:
    for job in settings.jobs:
        if not job.enabled:
            continue
        executor = executors.get(job.job_id)
        if executor is None or (
            executor.update_frequency is not None
            and job.schedule is not None
            and job.schedule.interval < executor.update_frequency
        ):
            raise ValueError("JOB_EXECUTOR_OR_POLL_INTERVAL")


@dataclass(frozen=True)
class _Completion:
    outcome: JobOutcome
    duration: float
    requests: int
    started_at: datetime
    finished_at: datetime


class Scheduler:
    """Call tick/trigger/shutdown from one coordinator; stop() is thread safe."""

    def __init__(
        self,
        settings: SchedulerSettings,
        store: StateStore,
        executors: dict[str, JobExecutor],
        *,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
        steady: Callable[[], float] = monotonic,
        jitter: Callable[[], float] = random,
        pause: Callable[[Event, float], bool] = Event.wait,
        observation: OperationalSettings | None = None,
    ) -> None:
        validate_executors(settings, executors)
        self.settings = settings
        self._store = store
        self._executors = executors
        self._clock = clock
        self._steady = steady
        self._jitter = jitter
        self._pause = pause
        self._stopping = Event()
        self._futures: dict[str, Future[_Completion]] = {}
        self._jobs = {job.job_id: job for job in settings.jobs if job.enabled}
        self._states: dict[str, JobState] = {}
        self._retry_deadlines: dict[str, float] = {}
        self._observation = observation or OperationalSettings()
        self._instance_id = uuid4().hex
        self._started_at = self._now()
        self._last_tick: datetime | None = None
        self._heartbeat_due = float("-inf")
        self._maintenance_due = float("-inf")
        self._limiter = RequestLimiter(settings.providers, store, self._now, steady)
        for job in self._jobs.values():
            self._initialize(job)
        self._publish(SupervisorPhase.STARTING)
        self._heartbeat_due = float("-inf")
        self._network = ThreadPoolExecutor(settings.network_workers, "quantcore-pull")
        self._retention = ThreadPoolExecutor(1, "quantcore-retention")

    def _now(self) -> datetime:
        return _INSTANT.validate_python(self._clock())

    def _initialize(self, job: JobDefinition) -> None:
        encoded = dumps(job.model_dump(mode="json", exclude={"enabled"}), sort_keys=True)
        identity = sha256(encoded.encode()).hexdigest()
        state = self._store.load(job.job_id)
        now = self._now()
        if state is None or state.config_id != identity:
            if state is not None and (state.active is not None or state.pending):
                raise ValueError("PENDING_JOB_CONFIGURATION_CHANGED")
            first = None
            if job.schedule is not None:
                latest = job.schedule.latest(now)
                first = latest if latest == now else latest + job.schedule.interval
            state = JobState(config_id=identity, next_scheduled_at=first)
        elif state.active is not None and state.active.running:
            work = state.active
            state = state.model_copy(
                update={
                    "active": work.model_copy(
                        update={
                            "running": False,
                            "attempt": work.attempt - 1,
                            "ready_at": now,
                        }
                    ),
                    "interrupted_runs": state.interrupted_runs + 1,
                }
            )
        schedule = job.schedule
        if schedule is not None and state.pending:
            cutoff = now - timedelta(seconds=schedule.misfire_grace_seconds)
            expired = tuple(slot for slot in state.pending if slot < cutoff)
            current = tuple(slot for slot in state.pending if slot >= cutoff)
            if expired and not current and schedule.misfire == Misfire.LATEST:
                current, expired = expired[-1:], expired[:-1]
            if expired:
                state = state.model_copy(
                    update={
                        "pending": current,
                        "missed_runs": state.missed_runs + len(expired),
                        "last_missed_at": expired[-1],
                    }
                )
        self._save(job.job_id, state)

    def _save(self, job_id: str, state: JobState, *, report: JobReport | None = None) -> None:
        if report is None:
            self._store.save(job_id, state)
        else:
            self._store.save(
                job_id, state, report=report, history_limit=self._observation.history_per_job
            )
        self._states[job_id] = state

    def _publish(self, phase: SupervisorPhase) -> None:
        steady = self._steady()
        if phase == SupervisorPhase.RUNNING and steady < self._heartbeat_due:
            return
        maintain = steady >= self._maintenance_due
        self._store.heartbeat(
            Heartbeat(
                instance_id=self._instance_id,
                pid=getpid(),
                started_at=self._started_at,
                updated_at=self._now(),
                last_tick_at=self._last_tick,
                phase=phase,
                active_workers=len(self._futures),
            ),
            maintain=self._observation if maintain else None,
            jobs=tuple(job.describe() for job in self.settings.jobs) if maintain else (),
        )
        self._heartbeat_due = steady + self._observation.heartbeat_interval_seconds
        if maintain:
            self._maintenance_due = steady + self._observation.maintenance_seconds

    @property
    def in_flight(self) -> int:
        return len(self._futures)

    def states(self) -> dict[str, JobState]:
        return self._states.copy()

    def trigger(self, job_id: str) -> bool:
        if self._stopping.is_set() or self._jobs[job_id].schedule is not None:
            return False
        state = self._states[job_id]
        if state.pending or state.active is not None or state.suspended_code is not None:
            return False
        self._save(job_id, state.model_copy(update={"pending": (self._now(),)}))
        return True

    def resume(self, job_id: str) -> bool:
        if self._stopping.is_set():
            return False
        state = self._states[job_id]
        if state.suspended_code is None:
            return False
        schedule = self._jobs[job_id].schedule
        next_run = state.next_scheduled_at
        missed = 0
        last_missed = state.last_missed_at
        if schedule is not None and next_run is not None:
            latest = schedule.latest(self._now())
            if next_run <= latest:
                missed = (latest - next_run) // schedule.interval + 1
                last_missed = latest
                next_run = latest + schedule.interval
        self._save(
            job_id,
            state.model_copy(
                update={
                    "suspended_code": None,
                    "next_scheduled_at": next_run,
                    "missed_runs": state.missed_runs + missed,
                    "last_missed_at": last_missed,
                }
            ),
        )
        return True

    def _admit(self, job: JobDefinition, now: datetime) -> None:
        state = self._states[job.job_id]
        schedule = job.schedule
        start = state.next_scheduled_at
        if schedule is None or start is None or start > now or state.suspended_code is not None:
            return
        interval = schedule.interval
        latest = schedule.latest(now)
        count = (latest - start) // interval + 1
        pending = state.pending
        first = start
        cutoff = now - timedelta(seconds=schedule.misfire_grace_seconds)
        if first < cutoff:
            expired = min(count, (cutoff - first - timedelta(microseconds=1)) // interval + 1)
            keep_latest = schedule.misfire == Misfire.LATEST and expired == count
            first += (expired - int(keep_latest)) * interval
        prior = state.last_report
        if job.overlap == Overlap.SKIP and prior is not None and first < prior.finished_at:
            overlapped = (prior.finished_at - first - timedelta(microseconds=1)) // interval + 1
            first = min(latest + interval, first + overlapped * interval)
        eligible = max(0, (latest - first) // interval + 1)
        dropped_at = first - interval if first > start else None
        added = 0
        replaced = 0
        if eligible and job.overlap == Overlap.COALESCE:
            replaced = len(pending)
            if replaced or eligible > 1:
                dropped_at = latest - interval if eligible > 1 else pending[-1]
            pending = (latest,)
            added = 1
        elif eligible:
            room = job.queue_limit - len(pending)
            if job.overlap == Overlap.SKIP:
                room = int(not pending and state.active is None)
            added = min(eligible, room)
            pending += tuple(first + index * interval for index in range(added))
            if added < eligible:
                dropped_at = latest
        missed = count - added + replaced
        self._save(
            job.job_id,
            state.model_copy(
                update={
                    "pending": pending,
                    "next_scheduled_at": latest + interval,
                    "missed_runs": state.missed_runs + missed,
                    "last_missed_at": dropped_at if missed else state.last_missed_at,
                }
            ),
        )

    def _execute(self, job: JobDefinition, work: ScheduledWork) -> _Completion:
        started_at = self._now()
        began = self._steady()
        deadline = began + job.timeout_seconds
        requests = 0

        def checkpoint() -> None:
            if self._stopping.is_set():
                raise ExecutionStopped(JobCode.INTERRUPTED)
            if self._steady() >= deadline:
                raise ExecutionStopped(JobCode.TIMEOUT)

        def request(endpoint: str) -> float:
            nonlocal requests
            checkpoint()
            if job.provider is None or job.request_limit is None or requests >= job.request_limit:
                raise ExecutionStopped(JobCode.REQUEST_BUDGET)
            while delay := self._limiter.acquire(job.provider, endpoint):
                remaining = deadline - self._steady()
                if remaining <= 0:
                    raise ExecutionStopped(JobCode.TIMEOUT)
                self._pause(self._stopping, min(delay, remaining))
                checkpoint()
            requests += 1
            checkpoint()
            return deadline - self._steady()

        try:
            with execution_scope(ExecutionHooks(checkpoint, request)):
                checkpoint()
                outcome = self._executors[job.job_id].execute(
                    JobInvocation(job.job_id, work.run_id, work.scheduled_at, work.attempt)
                )
                if self._steady() >= deadline:
                    outcome = outcome.model_copy(
                        update={
                            "status": JobStatus.TIMED_OUT,
                            "code": JobCode.TIMEOUT,
                            "retryable": True,
                        }
                    )
        except ExecutionStopped as error:
            status = {
                JobCode.TIMEOUT: JobStatus.TIMED_OUT,
                JobCode.INTERRUPTED: JobStatus.INTERRUPTED,
                JobCode.REQUEST_BUDGET: JobStatus.PARTIAL,
            }[error.code]
            outcome = JobOutcome(
                status=status,
                code=error.code,
                retryable=status == JobStatus.TIMED_OUT,
            )
        except StoragePolicyError:
            outcome = JobOutcome(status=JobStatus.POLICY_BLOCKED, code=ErrorCategory.POLICY)
        except StorageError:
            outcome = JobOutcome(status=JobStatus.FAILED, code=ErrorCategory.STORAGE)
        except Exception:
            outcome = JobOutcome(status=JobStatus.FAILED, code=JobCode.EXECUTOR_ERROR)
        return _Completion(
            outcome,
            max(0.0, self._steady() - began),
            requests,
            started_at,
            max(started_at, self._now()),
        )

    def _finish(self, job: JobDefinition, completion: _Completion) -> JobReport:
        job_id = job.job_id
        state = self._states[job_id]
        work = state.active
        started = completion.started_at
        assert work is not None and work.first_started_at is not None
        outcome = completion.outcome
        now = completion.finished_at
        delay = outcome.retry_after or timedelta(0)
        if job.provider is not None and outcome.retry_after is not None:
            self._limiter.defer(job.provider, delay)
        ready = bounded_deadline(now, max(delay, job.retry.delay(work.attempt, self._jitter())))
        retry = (
            outcome.retryable
            and work.attempt < job.retry.max_attempts
            and ready <= work.first_started_at + timedelta(seconds=job.retry.budget_seconds)
            and not self._stopping.is_set()
        )
        success = outcome.status in _SUCCESS
        failures = (
            0
            if success
            else state.consecutive_failures
            if retry or outcome.status == JobStatus.INTERRUPTED
            else state.consecutive_failures + 1
        )
        report = JobReport(
            job_id=job_id,
            run_id=work.run_id,
            job_type=job.execution.kind,
            scheduled_at=work.scheduled_at,
            started_at=started,
            finished_at=now,
            duration_seconds=completion.duration,
            delay_seconds=max(0.0, (started - work.scheduled_at).total_seconds()),
            attempt=work.attempt,
            status=JobStatus.RETRY_WAIT if retry else outcome.status,
            outcome=outcome,
            next_scheduled_at=state.next_scheduled_at,
            next_attempt_at=ready if retry else None,
            consecutive_failures=failures,
            requests=completion.requests,
        )
        if retry:
            self._retry_deadlines[job_id] = self._steady() + (ready - now).total_seconds()
        else:
            self._retry_deadlines.pop(job_id, None)
        suspended = (
            outcome.code
            if isinstance(outcome.code, ErrorCategory) and outcome.code in _SUSPEND and not retry
            else None
        )
        active = work.model_copy(update={"running": False, "ready_at": ready}) if retry else None
        interrupted = outcome.status == JobStatus.INTERRUPTED
        if interrupted:
            active = work.model_copy(
                update={"running": False, "attempt": work.attempt - 1, "ready_at": now}
            )
        self._save(
            job_id,
            state.model_copy(
                update={
                    "active": active,
                    "last_report": report,
                    "consecutive_failures": failures,
                    "last_success_at": now if success else state.last_success_at,
                    "last_started_at": started,
                    "interrupted_runs": state.interrupted_runs + int(interrupted),
                    "suspended_code": suspended,
                    "pending": () if suspended else state.pending,
                    "missed_runs": state.missed_runs + (len(state.pending) if suspended else 0),
                    "last_missed_at": state.pending[-1]
                    if suspended and state.pending
                    else state.last_missed_at,
                }
            ),
            report=report,
        )
        event(
            _LOG,
            logging.INFO if job.execution.kind == "COLLECTION" or success else logging.WARNING,
            "JOB_FINISHED",
            job_id=job_id,
            correlation_id=work.run_id,
            run_id=outcome.collection_run_id,
            attempt=work.attempt,
            status=report.status,
            duration_seconds=report.duration_seconds,
            error_code=outcome.code if job.execution.kind != "COLLECTION" else None,
        )
        return report

    def _harvest(self) -> tuple[JobReport, ...]:
        reports = []
        for job_id, future in tuple(self._futures.items()):
            if future.done():
                reports.append(self._finish(self._jobs[job_id], future.result()))
                del self._futures[job_id]
        return tuple(reports)

    def _dispatch(self, job: JobDefinition, now: datetime) -> None:
        state = self._states[job.job_id]
        work = state.active
        pending = state.pending
        if work is None:
            scheduled, *rest = pending
            pending = tuple(rest)
            work = ScheduledWork(run_id=uuid4().hex, scheduled_at=scheduled, ready_at=scheduled)
        work = work.model_copy(
            update={
                "running": True,
                "attempt": work.attempt + 1,
                "first_started_at": work.first_started_at or now,
            }
        )
        self._save(
            job.job_id,
            state.model_copy(
                update={
                    "active": work,
                    "pending": pending,
                    "last_scheduled_at": work.scheduled_at,
                    "last_started_at": now,
                }
            ),
        )
        pool = self._retention if isinstance(job.execution, RetentionJob) else self._network
        self._futures[job.job_id] = pool.submit(self._execute, job, work)

    def tick(self) -> tuple[JobReport, ...]:
        reports = list(self._harvest())
        if self._stopping.is_set():
            return tuple(reports)
        now = self._now()
        for job in self._jobs.values():
            self._admit(job, now)
        active_providers = {self._jobs[key].provider for key in self._futures}
        retention_busy = None in active_providers
        network_busy = len(self._futures) - int(retention_busy)
        for job in sorted(self._jobs.values(), key=lambda item: (-item.priority, item.job_id)):
            if self._stopping.is_set() or job.job_id in self._futures:
                continue
            state = self._states[job.job_id]
            work = state.active
            if state.suspended_code is not None:
                continue
            if work is None and not state.pending or work is not None and work.ready_at > now:
                continue
            if work is not None and work.attempt > 0 and work.first_started_at is not None:
                expires = work.first_started_at + timedelta(seconds=job.retry.budget_seconds)
                if now > expires:
                    prior = state.last_report
                    assert prior is not None
                    failures = state.consecutive_failures + 1
                    terminal = prior.model_copy(
                        update={
                            "status": prior.outcome.status,
                            "next_attempt_at": None,
                            "consecutive_failures": failures,
                        }
                    )
                    self._save(
                        job.job_id,
                        state.model_copy(
                            update={
                                "active": None,
                                "consecutive_failures": failures,
                                "last_report": terminal,
                            }
                        ),
                    )
                    self._retry_deadlines.pop(job.job_id, None)
                    reports.append(terminal)
                    continue
            schedule = job.schedule
            if schedule is not None and work is None and state.last_started_at is not None:
                source_update = self._executors[job.job_id].update_frequency or timedelta(0)
                expected = timedelta(seconds=schedule.expected_update_seconds or 0)
                if now < state.last_started_at + max(source_update, expected):
                    continue
            if self._steady() < self._retry_deadlines.get(job.job_id, 0):
                continue
            if job.provider is not None:
                if (
                    network_busy >= self.settings.network_workers
                    or job.provider in active_providers
                    or self._limiter.delay(job.provider) > 0
                ):
                    continue
                active_providers.add(job.provider)
                network_busy += 1
            elif retention_busy:
                continue
            else:
                retention_busy = True
            self._dispatch(job, now)
        self._last_tick = self._now()
        self._publish(SupervisorPhase.RUNNING)
        return tuple(reports)

    def stop(self) -> None:
        self._stopping.set()

    @property
    def stopped(self) -> bool:
        return self._stopping.is_set()

    def idle_wait(self, seconds: float) -> None:
        self._stopping.wait(seconds)

    def wait_for_progress(self, timeout: float) -> bool:
        """Await a worker without polling wall time, also useful for deterministic tests."""
        if not self._futures:
            return False
        done, _ = wait(tuple(self._futures.values()), timeout, FIRST_COMPLETED)
        return bool(done)

    def shutdown(self) -> tuple[tuple[JobReport, ...], bool]:
        self.stop()
        _, pending = wait(
            tuple(self._futures.values()), timeout=self.settings.shutdown_timeout_seconds
        )
        try:
            reports = self._harvest()
            self._publish(SupervisorPhase.INCOMPLETE if pending else SupervisorPhase.STOPPED)
            return reports, not pending
        finally:
            self._network.shutdown(wait=not pending)
            self._retention.shutdown(wait=not pending)

    def close_when_idle(self, close: Callable[[], None]) -> None:
        """Release borrowed resources only after every in-flight call has returned."""
        lock = Lock()
        futures = set(self._futures.values())

        def finished(future: Future[_Completion]) -> None:
            with lock:
                futures.remove(future)
                last = not futures
            if last:
                close()

        if not futures:
            close()
            return
        for future in tuple(futures):
            future.add_done_callback(finished)
