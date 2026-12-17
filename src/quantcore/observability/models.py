"""Contracts for bounded telemetry and operational inspection."""

from enum import StrEnum
from typing import Annotated, Self

from pydantic import Field, PositiveInt, StrictBool, model_validator

from quantcore.core.enums import Completeness
from quantcore.core.models import Count, DomainModel, Id, Instant
from quantcore.quality.models import Freshness


class OperationalSettings(DomainModel):
    heartbeat_interval_seconds: Annotated[float, Field(gt=0, le=3600)] = 2
    stale_after_seconds: Annotated[float, Field(gt=0, le=86400)] = 15
    history_days: Annotated[int, Field(ge=1, le=36500)] = 7
    history_per_job: Annotated[int, Field(ge=1, le=10000)] = 100
    obsolete_jobs_days: Annotated[int, Field(ge=1, le=36500)] = 30
    maintenance_seconds: PositiveInt = 3600
    health_window_attempts: Annotated[int, Field(ge=1, le=50)] = 5
    minimum_free_bytes: Count | None = None

    @model_validator(mode="after")
    def check_heartbeat_threshold(self) -> Self:
        if self.stale_after_seconds < self.heartbeat_interval_seconds:
            raise ValueError("HEARTBEAT_THRESHOLD")
        return self


class SupervisorPhase(StrEnum):
    STARTING = "STARTING"
    RUNNING = "RUNNING"
    STOPPED = "STOPPED"
    INCOMPLETE = "INCOMPLETE"


class JobDescriptor(DomainModel):
    job_id: Id
    kind: Id
    enabled: StrictBool
    source_id: Id | None = None
    market_segment_id: Id | None = None
    provider: Id | None = None
    expected_update_seconds: float | None = None


class Heartbeat(DomainModel):
    instance_id: Id
    pid: PositiveInt
    started_at: Instant
    updated_at: Instant
    last_tick_at: Instant | None = None
    phase: SupervisorPhase
    active_workers: Count


class QualitySummary(DomainModel):
    observed_at: Instant | None = None
    freshness: Freshness = Freshness.UNKNOWN
    coverage: Completeness = Completeness.UNKNOWN
    missing_intervals: Count | None = None
    accepted: Count | None = None
    rejected: Count | None = None
    warnings: Count | None = None
    duplicate_deliveries: Count | None = None
    revisions: Count | None = None


class CleanupSummary(DomainModel):
    pending: Count
    failed: Count
    expired: Count
    planned_files: Count
    reclaimed_bytes: Count | None = None


class ImportSummary(DomainModel):
    pages: Count
    gaps: Count
    resumed: StrictBool
    interrupted: StrictBool


class JobMetrics(DomainModel):
    config_id: Id
    since: Instant
    attempts: Count = 0
    successful: Count = 0
    failed: Count = 0
    partial: Count = 0
    no_update: Count = 0
    retries: Count = 0
    requests: Count = 0
    duration_seconds_total: float = 0
    schedule_delay_seconds_total: float = 0
    accepted: Count | None = None
    rejected: Count | None = None
    warnings: Count | None = None
    duplicate_deliveries: Count | None = None
    revisions: Count | None = None
    records_deleted: Count | None = None
    files_deleted: Count | None = None
    failed_cleanup_operations: Count | None = None
    completed_backfills: Count | None = None
    interrupted_backfills: Count | None = None
    backfill_resumes: Count | None = None
    storage_errors: Count = 0
    last_observation: Instant | None = None
    last_request_success_at: Instant | None = None
    expected_update_seconds: float | None = None
    last_quality: QualitySummary | None = None
    last_cleanup: CleanupSummary | None = None
    last_import: ImportSummary | None = None
