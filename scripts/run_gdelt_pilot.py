"""Run one historical pilot slot or the prospective GDELT research Scheduler."""

import argparse
import logging
import signal
from datetime import UTC, datetime, timedelta
from pathlib import Path
from time import monotonic
from zipfile import BadZipFile

import httpx
from pydantic import TypeAdapter

from quantcore.adapters.gdelt_pilot import SLOT, capture
from quantcore.adapters.http import parse_retry_after
from quantcore.collector.errors import ErrorCategory
from quantcore.core.models import Instant
from quantcore.scheduler.engine import JobExecutor, JobInvocation, Scheduler
from quantcore.scheduler.models import GDELTCaptureJob, JobOutcome, JobStatus, SchedulerSettings
from quantcore.scheduler.state import StateStore
from quantcore.storage.base import StoragePolicyError

UTC_INSTANT = TypeAdapter(Instant)


def run(
    config: Path, workspace: Path, history_slot: datetime | None, duration: float | None
) -> int:
    settings = SchedulerSettings.model_validate_json(config.read_text(encoding="utf-8"))
    active = {
        job.job_id: job
        for job in settings.jobs
        if job.enabled and (job.schedule is None) == (history_slot is not None)
    }
    if len(active) != 1 or any(
        not isinstance(j.execution, GDELTCaptureJob) for j in active.values()
    ):
        raise ValueError("GDELT_PILOT_REQUIRES_ONE_CAPTURE_JOB")
    settings = settings.model_copy(update={"jobs": tuple(active.values())})
    workspace = workspace.resolve()
    project = Path(__file__).resolve().parents[1]
    if (
        workspace == project
        or project in workspace.parents
        or any((parent / ".git").exists() for parent in (workspace, *workspace.parents))
    ):
        raise ValueError("GDELT_PILOT_REQUIRES_PRIVATE_WORKSPACE")
    workspace.mkdir(mode=0o700, parents=True, exist_ok=True)
    job = next(iter(active.values()))
    database = workspace / ("historical.sqlite3" if history_slot else "prospective.sqlite3")
    if database.is_symlink() or workspace.stat().st_mode & 0o077:
        raise ValueError("GDELT_PILOT_REQUIRES_PRIVATE_WORKSPACE")

    with httpx.Client(
        follow_redirects=False, headers={"User-Agent": "QuantCore GDELT Research Pilot/1"}
    ) as client:
        with StateStore(
            workspace / ("historical-scheduler.sqlite3" if history_slot else "scheduler.sqlite3")
        ) as state:

            def execute(invocation: JobInvocation) -> JobOutcome:
                assert isinstance(job.execution, GDELTCaptureJob)
                due = invocation.scheduled_at.astimezone(UTC)
                aligned = due.replace(minute=due.minute // 15 * 15, second=0, microsecond=0)
                slot = history_slot or aligned - SLOT * job.execution.lag_slots
                try:
                    saved, duplicates = capture(
                        database, slot, historical=history_slot is not None, client=client
                    )
                except StoragePolicyError:
                    return JobOutcome(status=JobStatus.POLICY_BLOCKED, code=ErrorCategory.POLICY)
                except httpx.TimeoutException:
                    return JobOutcome(
                        status=JobStatus.TIMED_OUT,
                        code=ErrorCategory.SOURCE_TIMEOUT,
                        retryable=True,
                    )
                except httpx.HTTPStatusError as failure:
                    status = failure.response.status_code
                    return JobOutcome(
                        status=JobStatus.FAILED,
                        code=ErrorCategory.RATE_LIMIT
                        if status == 429
                        else ErrorCategory.SOURCE_UNAVAILABLE,
                        retryable=status in {404, 429} or status >= 500,
                        retry_after=parse_retry_after(
                            failure.response.headers.get("Retry-After"), datetime.now(UTC)
                        ),
                        source_request_ok=False,
                    )
                except httpx.RequestError:
                    return JobOutcome(
                        status=JobStatus.FAILED,
                        code=ErrorCategory.SOURCE_UNAVAILABLE,
                        retryable=True,
                    )
                except (ValueError, BadZipFile):
                    return JobOutcome(status=JobStatus.FAILED, code=ErrorCategory.SCHEMA_MISMATCH)
                return JobOutcome(
                    status=JobStatus.SUCCESS
                    if saved
                    else JobStatus.NO_UPDATE
                    if duplicates
                    else JobStatus.EMPTY,
                    records_saved=saved,
                    duplicates=duplicates,
                    source_request_ok=True,
                )

            scheduler = Scheduler(
                settings, state, {job.job_id: JobExecutor(execute, timedelta(minutes=15))}
            )
            handlers = {
                sig: signal.signal(sig, lambda *_: scheduler.stop())
                for sig in (signal.SIGINT, signal.SIGTERM)
            }
            deadline = monotonic() + duration if duration is not None else None
            try:
                if history_slot is not None and not scheduler.trigger(job.job_id):
                    raise ValueError("GDELT_PILOT_TRIGGER_UNAVAILABLE")
                while not scheduler.stopped and (deadline is None or monotonic() < deadline):
                    reports = scheduler.tick()
                    for report in reports:
                        print(report.model_dump_json(), flush=True)
                        if history_slot is not None and report.status != JobStatus.RETRY_WAIT:
                            return (
                                0
                                if report.status
                                in {JobStatus.SUCCESS, JobStatus.NO_UPDATE, JobStatus.EMPTY}
                                else 1
                            )
                    scheduler.idle_wait(settings.tick_seconds)
                return 1 if history_slot is not None else 0
            finally:
                for report in scheduler.shutdown()[0]:
                    print(report.model_dump_json(), flush=True)
                for sig, handler in handlers.items():
                    signal.signal(sig, handler)


def main() -> None:
    logging.basicConfig(level=logging.WARNING)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--workspace", type=Path, required=True)
    parser.add_argument("--historical-slot", type=UTC_INSTANT.validate_python)
    parser.add_argument("--duration", type=int)
    parser.add_argument("--allow-network", action="store_true")
    args = parser.parse_args()
    if not args.allow_network or (args.duration is not None and args.duration <= 0):
        parser.error("GDELT_PILOT_REQUIRES_NETWORK_OPT_IN_AND_POSITIVE_DURATION")
    raise SystemExit(run(args.config, args.workspace, args.historical_slot, args.duration))


if __name__ == "__main__":
    main()
