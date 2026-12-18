"""Validated job definitions and metadata-only operational state."""

from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Annotated, Literal, Self

from pydantic import Field, PositiveInt, StrictBool, model_validator

from quantcore.adapters.base import MarketBarRequest
from quantcore.backfill.models import BackfillRequest
from quantcore.collector.errors import ErrorCategory
from quantcore.collector.models import CollectionMode
from quantcore.core.enums import Resolution
from quantcore.core.models import Count, DomainModel, Id, Instant, SourceMarketMapping
from quantcore.observability.models import (
    CleanupSummary,
    ImportSummary,
    JobDescriptor,
    QualitySummary,
)
from quantcore.storage.retention import RetentionCode, RetentionOptions

UTC_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
type Seconds = Annotated[float, Field(gt=0, le=31_536_000, allow_inf_nan=False)]
type Offset = Annotated[float, Field(ge=0, le=31_536_000, allow_inf_nan=False)]


class Overlap(StrEnum):
    SKIP = "SKIP"
    COALESCE = "COALESCE"
    QUEUE = "QUEUE"


class Misfire(StrEnum):
    SKIP = "SKIP"
    LATEST = "LATEST"


class JobStatus(StrEnum):
    SUCCESS = "SUCCESS"
    NO_UPDATE = "NO_UPDATE"
    EMPTY = "EMPTY"
    PARTIAL = "PARTIAL"
    POLICY_BLOCKED = "POLICY_BLOCKED"
    FAILED = "FAILED"
    RETRY_WAIT = "RETRY_WAIT"
    TIMED_OUT = "TIMED_OUT"
    INTERRUPTED = "INTERRUPTED"


class JobCode(StrEnum):
    TIMEOUT = "TIMEOUT"
    INTERRUPTED = "INTERRUPTED"
    EXECUTOR_ERROR = "EXECUTOR_ERROR"
    REQUEST_BUDGET = "REQUEST_BUDGET"
    RATE_WAIT = "RATE_WAIT"
    RETENTION_INCOMPLETE = "RETENTION_INCOMPLETE"
    BACKFILL_INCOMPLETE = "BACKFILL_INCOMPLETE"


class JobSchedule(DomainModel):
    interval_seconds: Seconds
    offset_seconds: Offset = 0
    publication_delay_seconds: Offset = 0
    expected_update_seconds: Seconds | None = None
    misfire: Misfire = Misfire.LATEST
    misfire_grace_seconds: Offset = 30

    @property
    def interval(self) -> timedelta:
        return timedelta(seconds=self.interval_seconds)

    @property
    def anchor(self) -> datetime:
        return UTC_EPOCH + timedelta(seconds=self.offset_seconds + self.publication_delay_seconds)

    def latest(self, now: datetime) -> datetime:
        return self.anchor + ((now - self.anchor) // self.interval) * self.interval

    @model_validator(mode="after")
    def check_interval(self) -> Self:
        if (
            self.interval < timedelta(milliseconds=1)
            or self.anchor - UTC_EPOCH >= self.interval
            or self.expected_update_seconds is not None
            and self.interval_seconds < self.expected_update_seconds
        ):
            raise ValueError("SCHEDULE_INTERVAL")
        return self


class RetryPolicy(DomainModel):
    max_attempts: Annotated[int, Field(ge=1, le=100)] = 1
    initial_delay_seconds: Seconds = 1
    max_delay_seconds: Seconds = 60
    jitter_fraction: Annotated[float, Field(ge=0, le=1, allow_inf_nan=False)] = 0
    budget_seconds: Seconds = 300

    @model_validator(mode="after")
    def check_delays(self) -> Self:
        if self.initial_delay_seconds > self.max_delay_seconds:
            raise ValueError("RETRY_DELAY")
        return self

    def delay(self, attempt: int, random_value: float) -> timedelta:
        base = min(self.max_delay_seconds, self.initial_delay_seconds * 2 ** (attempt - 1))
        multiplier = 1 + self.jitter_fraction * (2 * random_value - 1)
        return timedelta(seconds=min(self.max_delay_seconds, base * multiplier))


class RateLimit(DomainModel):
    requests: PositiveInt
    window_seconds: Seconds

    @property
    def spacing(self) -> timedelta:
        return timedelta(seconds=self.window_seconds / self.requests)

    @model_validator(mode="after")
    def check_spacing(self) -> Self:
        if self.spacing < timedelta(microseconds=1):
            raise ValueError("RATE_SPACING")
        return self


class ProviderBudget(DomainModel):
    rate: RateLimit
    endpoints: dict[Id, RateLimit] = Field(default_factory=dict)


class CollectionJob(DomainModel):
    kind: Literal["COLLECTION"] = "COLLECTION"
    source_id: Id
    market_segment_id: Id | None = None
    mode: CollectionMode = CollectionMode.DRY_RUN
    archive_raw: StrictBool = False
    symbol: Id | None = None
    timeframe: Resolution | None = None
    limit: PositiveInt | None = None

    @model_validator(mode="after")
    def check_series(self) -> Self:
        count = sum(value is not None for value in (self.symbol, self.timeframe, self.limit))
        if count not in (0, 3):
            raise ValueError("COLLECTION_SERIES")
        return self

    def bars(self, market: SourceMarketMapping) -> MarketBarRequest | None:
        if self.symbol is None or self.timeframe is None or self.limit is None:
            return None
        return MarketBarRequest(
            market=market, symbol=self.symbol, timeframe=self.timeframe, limit=self.limit
        )


class RetentionJob(DomainModel):
    kind: Literal["RETENTION"] = "RETENTION"
    options: RetentionOptions = Field(default_factory=RetentionOptions)


class BackfillJob(DomainModel):
    kind: Literal["BACKFILL"] = "BACKFILL"
    request: BackfillRequest


class ECBCaptureJob(DomainModel):
    """One prospective receipt snapshot of the eight authorized ECB reference series."""

    kind: Literal["ECB_CAPTURE"] = "ECB_CAPTURE"
    source_id: Literal["ecb:exr"] = "ecb:exr"
    lookback_days: Annotated[int, Field(ge=1, le=14)] = 7


class GDELTCaptureJob(DomainModel):
    """Bounded research capture of structured GDELT Events v2 fields."""

    kind: Literal["GDELT_CAPTURE"] = "GDELT_CAPTURE"
    source_id: Literal["gdelt:events-v2"] = "gdelt:events-v2"
    lag_slots: Annotated[int, Field(ge=1, le=4)] = 1


type JobConfig = Annotated[
    CollectionJob | RetentionJob | BackfillJob | ECBCaptureJob | GDELTCaptureJob,
    Field(discriminator="kind"),
]


class JobDefinition(DomainModel):
    job_id: Id
    execution: JobConfig
    schedule: JobSchedule | None = None
    enabled: StrictBool = True
    priority: int = 0
    timeout_seconds: Seconds
    retry: RetryPolicy = Field(default_factory=RetryPolicy)
    overlap: Overlap = Overlap.COALESCE
    queue_limit: Annotated[int, Field(ge=1, le=100)] = 1
    provider: Id | None = None
    request_limit: PositiveInt | None = None

    def describe(self) -> JobDescriptor:
        source, segment = None, None
        if isinstance(self.execution, CollectionJob):
            source, segment = self.execution.source_id, self.execution.market_segment_id
        elif isinstance(self.execution, (ECBCaptureJob, GDELTCaptureJob)):
            source = self.execution.source_id
        elif isinstance(self.execution, BackfillJob):
            market = self.execution.request.market
            source, segment = market.source_id, market.market_segment_id
        return JobDescriptor(
            job_id=self.job_id,
            kind=self.execution.kind,
            enabled=self.enabled,
            source_id=source,
            market_segment_id=segment,
            provider=self.provider,
            expected_update_seconds=self.schedule.expected_update_seconds
            if self.schedule
            else None,
        )

    @model_validator(mode="after")
    def check_job(self) -> Self:
        market = not isinstance(self.execution, RetentionJob)
        manual = isinstance(self.execution, BackfillJob) or (
            isinstance(self.execution, (ECBCaptureJob, GDELTCaptureJob)) and self.schedule is None
        )
        if (
            manual != (self.schedule is None)
            or market != (self.provider is not None and self.request_limit is not None)
            or not market
            and (self.provider is not None or self.request_limit is not None)
        ):
            raise ValueError("JOB_EXECUTION")
        return self


class SchedulerSettings(DomainModel):
    jobs: tuple[JobDefinition, ...] = Field(min_length=1)
    providers: dict[Id, ProviderBudget] = Field(default_factory=dict)
    network_workers: Annotated[int, Field(ge=1, le=32)] = 2
    tick_seconds: Seconds = 0.1
    shutdown_timeout_seconds: Seconds = 30

    @model_validator(mode="after")
    def check_bindings(self) -> Self:
        ids = {job.job_id for job in self.jobs}
        if len(ids) != len(self.jobs):
            raise ValueError("DUPLICATE_JOB")
        if any(job.provider not in self.providers for job in self.jobs if job.provider):
            raise ValueError("UNKNOWN_PROVIDER")
        active = [job for job in self.jobs if job.enabled]
        groups: dict[str, str] = {}
        for job in active:
            execution = job.execution
            if isinstance(execution, RetentionJob):
                continue
            source = (
                execution.source_id
                if isinstance(execution, (CollectionJob, ECBCaptureJob, GDELTCaptureJob))
                else execution.request.market.source_id
            )
            assert job.provider is not None
            if groups.setdefault(source, job.provider) != job.provider:
                raise ValueError("SPLIT_PROVIDER_BUDGET")
        if any(
            (
                job.execution.request if isinstance(job.execution, BackfillJob) else job.execution
            ).mode
            == CollectionMode.PERSIST
            for job in active
            if isinstance(job.execution, (CollectionJob, BackfillJob))
        ) and not any(isinstance(job.execution, RetentionJob) for job in active):
            raise ValueError("RETENTION_REQUIRED")
        return self


class JobOutcome(DomainModel):
    status: JobStatus
    code: JobCode | ErrorCategory | RetentionCode | None = None
    retryable: StrictBool = False
    retry_after: timedelta | None = None
    collection_run_id: Id | None = None
    retention_run_id: Id | None = None
    backfill_id: Id | None = None
    records_saved: Count | None = None
    duplicates: Count | None = None
    records_deleted: Count | None = None
    files_deleted: Count | None = None
    quality: QualitySummary | None = None
    expected_update_seconds: Seconds | None = None
    source_request_ok: StrictBool | None = None
    cleanup: CleanupSummary | None = None
    import_progress: ImportSummary | None = None


class ScheduledWork(DomainModel):
    run_id: Id
    scheduled_at: Instant
    attempt: Count = 0
    first_started_at: Instant | None = None
    ready_at: Instant
    running: StrictBool = False


class JobReport(DomainModel):
    job_id: Id
    run_id: Id
    job_type: Literal["COLLECTION", "RETENTION", "BACKFILL", "ECB_CAPTURE", "GDELT_CAPTURE"]
    scheduled_at: Instant
    started_at: Instant
    finished_at: Instant
    duration_seconds: Annotated[float, Field(ge=0, allow_inf_nan=False)]
    delay_seconds: Annotated[float, Field(ge=0, allow_inf_nan=False)]
    attempt: PositiveInt
    status: JobStatus
    outcome: JobOutcome
    next_scheduled_at: Instant | None
    next_attempt_at: Instant | None
    consecutive_failures: Count
    requests: Count


class JobState(DomainModel):
    config_id: Id
    next_scheduled_at: Instant | None
    pending: tuple[Instant, ...] = ()
    active: ScheduledWork | None = None
    last_scheduled_at: Instant | None = None
    last_started_at: Instant | None = None
    last_success_at: Instant | None = None
    missed_runs: Count = 0
    last_missed_at: Instant | None = None
    consecutive_failures: Count = 0
    interrupted_runs: Count = 0
    suspended_code: ErrorCategory | None = None
    last_report: JobReport | None = None
