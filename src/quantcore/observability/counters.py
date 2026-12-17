"""Roll up confirmed scheduler attempts without copying market payloads."""

from quantcore.collector.errors import ErrorCategory
from quantcore.observability.models import JobMetrics
from quantcore.scheduler.models import JobReport, JobStatus


def record_attempt(metrics: JobMetrics, report: JobReport) -> JobMetrics:
    outcome = report.outcome
    success = outcome.status in (JobStatus.SUCCESS, JobStatus.EMPTY, JobStatus.NO_UPDATE)
    changes = {
        "attempts": metrics.attempts + 1,
        "successful": metrics.successful + int(success),
        "failed": metrics.failed
        + int(
            outcome.status
            in (
                JobStatus.FAILED,
                JobStatus.TIMED_OUT,
                JobStatus.POLICY_BLOCKED,
            )
        ),
        "partial": metrics.partial + int(outcome.status == JobStatus.PARTIAL),
        "no_update": metrics.no_update + int(outcome.status == JobStatus.NO_UPDATE),
        "retries": metrics.retries + int(report.attempt > 1),
        "requests": metrics.requests + report.requests,
        "duration_seconds_total": metrics.duration_seconds_total + report.duration_seconds,
        "schedule_delay_seconds_total": metrics.schedule_delay_seconds_total + report.delay_seconds,
        "storage_errors": metrics.storage_errors
        + int(
            outcome.code
            in (
                ErrorCategory.STORAGE,
                ErrorCategory.RAW_STORAGE,
            )
        ),
    }
    increments = {
        "records_deleted": outcome.records_deleted,
        "files_deleted": outcome.files_deleted,
    }
    if outcome.source_request_ok:
        changes["last_request_success_at"] = report.finished_at
    if outcome.expected_update_seconds is not None:
        changes["expected_update_seconds"] = outcome.expected_update_seconds
    quality = outcome.quality
    if quality is not None:
        increments.update(
            quality.model_dump(
                include={
                    "accepted",
                    "rejected",
                    "warnings",
                    "duplicate_deliveries",
                    "revisions",
                }
            )
        )
        # A failed or duplicate delivery does not replace the last usable quality assessment.
        if outcome.status in (JobStatus.SUCCESS, JobStatus.PARTIAL):
            changes["last_quality"] = quality
            if quality.observed_at is not None:
                changes["last_observation"] = max(
                    quality.observed_at, metrics.last_observation or quality.observed_at
                )
    if outcome.cleanup is not None:
        changes["last_cleanup"] = outcome.cleanup
        increments["failed_cleanup_operations"] = outcome.cleanup.failed
    if outcome.import_progress is not None:
        changes["last_import"] = outcome.import_progress
        increments.update(
            backfill_resumes=int(outcome.import_progress.resumed),
            completed_backfills=int(success),
            interrupted_backfills=int(outcome.import_progress.interrupted),
        )
    for key, value in increments.items():
        if value is not None:
            changes[key] = (getattr(metrics, key) or 0) + value
    return metrics.model_copy(update=changes)
