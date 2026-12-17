"""Run the existing Scheduler for receipt-time ECB EXR capture."""

import argparse
import json
import signal
from datetime import UTC, datetime, timedelta
from pathlib import Path
from time import monotonic

import httpx

from quantcore.adapters.ecb_prospective import ProspectiveECBStore, capture_once
from quantcore.collector.errors import ErrorCategory
from quantcore.observability.models import QualitySummary
from quantcore.scheduler.engine import JobExecutor, Scheduler
from quantcore.scheduler.models import ECBCaptureJob, JobOutcome, JobStatus, SchedulerSettings
from quantcore.scheduler.state import StateStore


def run(
    config: Path, workspace: Path, *, allow_network: bool, once: bool, duration: float | None
) -> int:
    if not allow_network:
        raise ValueError("NETWORK_DISABLED")
    settings = SchedulerSettings.model_validate_json(config.read_text())
    enabled = [job for job in settings.jobs if job.enabled]
    if not enabled or any(not isinstance(job.execution, ECBCaptureJob) for job in enabled):
        raise ValueError("ECB_CAPTURE_JOB_REQUIRED")
    manual = next((job for job in enabled if job.schedule is None), None)
    if once and manual is None:
        raise ValueError("ECB_MANUAL_JOB_REQUIRED")
    workspace = workspace.resolve()
    project = Path(__file__).resolve().parents[1]
    if (
        workspace == project
        or project in workspace.parents
        or any((parent / ".git").exists() for parent in (workspace, *workspace.parents))
    ):
        raise ValueError("market_payload_must_stay_outside_git")
    workspace.mkdir(parents=True, exist_ok=True)
    with ProspectiveECBStore(workspace / "prospective") as market:
        with StateStore(workspace / "scheduler.sqlite3") as state:

            def execute(invocation) -> JobOutcome:
                job = next(item for item in enabled if item.job_id == invocation.job_id)
                try:
                    saved, duplicates, revisions = capture_once(
                        market, lookback_days=job.execution.lookback_days
                    )
                except httpx.TimeoutException:
                    return JobOutcome(
                        status=JobStatus.TIMED_OUT,
                        code=ErrorCategory.SOURCE_TIMEOUT,
                        retryable=True,
                    )
                except httpx.HTTPStatusError as error:
                    status = error.response.status_code
                    if status == 429:
                        delay = error.response.headers.get("retry-after", "60")
                        seconds = int(delay) if delay.isdigit() else 60
                        return JobOutcome(
                            status=JobStatus.FAILED,
                            code=ErrorCategory.RATE_LIMIT,
                            retryable=True,
                            retry_after=timedelta(seconds=max(1, min(seconds, 3600))),
                        )
                    return JobOutcome(
                        status=JobStatus.FAILED,
                        code=ErrorCategory.SOURCE_UNAVAILABLE
                        if status >= 500
                        else ErrorCategory.CONFIGURATION,
                        retryable=status >= 500,
                    )
                except httpx.RequestError:
                    return JobOutcome(
                        status=JobStatus.FAILED,
                        code=ErrorCategory.SOURCE_UNAVAILABLE,
                        retryable=True,
                    )
                return JobOutcome(
                    status=JobStatus.SUCCESS if saved else JobStatus.NO_UPDATE,
                    records_saved=saved,
                    duplicates=duplicates,
                    source_request_ok=True,
                    quality=QualitySummary(revisions=revisions, duplicate_deliveries=duplicates),
                )

            scheduler = Scheduler(
                settings,
                state,
                {job.job_id: JobExecutor(execute) for job in enabled},
            )
            previous = {
                signum: signal.signal(signum, lambda *_: scheduler.stop())
                for signum in (signal.SIGINT, signal.SIGTERM)
            }
            try:
                if once and not scheduler.trigger(manual.job_id):
                    raise ValueError("ECB_CAPTURE_TRIGGER_UNAVAILABLE")
                deadline = monotonic() + duration if duration is not None else None
                finished = False
                while not scheduler.stopped and (deadline is None or monotonic() < deadline):
                    reports = scheduler.tick()
                    for report in reports:
                        print(
                            json.dumps(
                                {
                                    "at": datetime.now(UTC).isoformat(),
                                    "job_id": report.job_id,
                                    "status": report.status,
                                    "records_saved": report.outcome.records_saved,
                                    "duplicates": report.outcome.duplicates,
                                    "requests": report.requests,
                                }
                            ),
                            flush=True,
                        )
                        if (
                            once
                            and report.job_id == manual.job_id
                            and report.status != JobStatus.RETRY_WAIT
                        ):
                            finished = True
                    if finished:
                        break
                    scheduler.idle_wait(settings.tick_seconds)
                reports, complete = scheduler.shutdown()
                for report in reports:
                    print(report.model_dump_json(), flush=True)
                if not complete:
                    return 2
                if once:
                    latest = state.load(manual.job_id)
                    return (
                        0
                        if latest
                        and latest.last_report
                        and latest.last_report.status in {JobStatus.SUCCESS, JobStatus.NO_UPDATE}
                        else 1
                    )
                return 0
            finally:
                for signum, handler in previous.items():
                    signal.signal(signum, handler)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--workspace", type=Path, required=True)
    parser.add_argument("--allow-network", action="store_true")
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--duration", type=float)
    args = parser.parse_args()
    raise SystemExit(
        run(
            args.config,
            args.workspace,
            allow_network=args.allow_network,
            once=args.once,
            duration=args.duration,
        )
    )


if __name__ == "__main__":
    main()
