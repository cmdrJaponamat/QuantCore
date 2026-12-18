"""Worker execution, request budgets and translation of outcomes."""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from threading import Event

from quantcore.collector.errors import ErrorCategory
from quantcore.core.execution import ExecutionHooks, execution_scope
from quantcore.scheduler.limits import ExecutionStopped, RequestLimiter
from quantcore.scheduler.models import (
    JobCode,
    JobDefinition,
    JobOutcome,
    JobStatus,
    ScheduledWork,
    SchedulerSettings,
)
from quantcore.storage.base import StorageError, StoragePolicyError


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
class Completion:
    outcome: JobOutcome
    duration: float
    requests: int
    started_at: datetime
    finished_at: datetime


def execute_job(
    job: JobDefinition,
    work: ScheduledWork,
    executors: dict[str, JobExecutor],
    limiter: RequestLimiter,
    stopping: Event,
    now: Callable[[], datetime],
    steady: Callable[[], float],
    pause: Callable[[Event, float], bool],
) -> Completion:
    started_at = now()
    began = steady()
    deadline = began + job.timeout_seconds
    requests = 0

    def checkpoint() -> None:
        if stopping.is_set():
            raise ExecutionStopped(JobCode.INTERRUPTED)
        if steady() >= deadline:
            raise ExecutionStopped(JobCode.TIMEOUT)

    def request(endpoint: str) -> float:
        nonlocal requests
        checkpoint()
        if job.provider is None or job.request_limit is None or requests >= job.request_limit:
            raise ExecutionStopped(JobCode.REQUEST_BUDGET)
        while delay := limiter.acquire(job.provider, endpoint):
            remaining = deadline - steady()
            if remaining <= 0:
                raise ExecutionStopped(JobCode.TIMEOUT)
            pause(stopping, min(delay, remaining))
            checkpoint()
        requests += 1
        checkpoint()
        return deadline - steady()

    try:
        with execution_scope(ExecutionHooks(checkpoint, request)):
            checkpoint()
            outcome = executors[job.job_id].execute(
                JobInvocation(job.job_id, work.run_id, work.scheduled_at, work.attempt)
            )
            if steady() >= deadline:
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
    return Completion(
        outcome,
        max(0.0, steady() - began),
        requests,
        started_at,
        max(started_at, now()),
    )
