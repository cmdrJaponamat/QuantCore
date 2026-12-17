"""Read-only diagnostic queries, independent of CLI output and rendering."""

import os
import sqlite3
import sys
from contextlib import closing
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from fcntl import LOCK_NB, LOCK_SH, flock
from pathlib import Path
from shutil import disk_usage

from pydantic import ValidationError

from quantcore.collector.errors import ErrorCategory
from quantcore.config import Settings
from quantcore.core.enums import Completeness
from quantcore.core.models import Count, DomainModel, Id, Instant
from quantcore.observability.models import Heartbeat, JobDescriptor, JobMetrics, SupervisorPhase
from quantcore.quality.freshness import classify_freshness
from quantcore.quality.models import Freshness
from quantcore.scheduler.models import (
    JobReport,
    JobState,
    JobStatus,
    SchedulerSettings,
)
from quantcore.storage.schema import SCHEMA_VERSION


class Availability(StrEnum):
    AVAILABLE = "AVAILABLE"
    MISSING = "MISSING"
    BUSY = "BUSY"
    SCHEMA_MISMATCH = "SCHEMA_MISMATCH"
    UNAVAILABLE = "UNAVAILABLE"


class JobPhase(StrEnum):
    DISABLED = "DISABLED"
    UNKNOWN = "UNKNOWN"
    STALE = "STALE"
    INTERRUPTED = "INTERRUPTED"
    PAUSED = "PAUSED"
    RUNNING = "RUNNING"
    RETRY_WAIT = "RETRY_WAIT"
    SCHEDULED = "SCHEDULED"
    FAILED = "FAILED"


class Health(StrEnum):
    HEALTHY = "HEALTHY"
    DEGRADED = "DEGRADED"
    UNAVAILABLE = "UNAVAILABLE"
    RATE_LIMITED = "RATE_LIMITED"
    CONFIGURATION_ERROR = "CONFIGURATION_ERROR"
    POLICY_BLOCKED = "POLICY_BLOCKED"
    UNKNOWN = "UNKNOWN"


class CheckLevel(StrEnum):
    OK = "OK"
    WARNING = "WARNING"
    ERROR = "ERROR"
    UNKNOWN = "UNKNOWN"


class SupervisorView(DomainModel):
    heartbeat: Heartbeat | None = None
    local_coordinator_lease: bool | None = None
    responsive: bool | None = None
    heartbeat_age_seconds: float | None = None


class JobView(DomainModel):
    job_id: Id
    job_type: Id | None = None
    enabled: bool | None = None
    source_id: Id | None = None
    market_segment_id: Id | None = None
    phase: JobPhase
    next_scheduled_at: Instant | None = None
    next_eligible_at: Instant | None = None
    last_scheduled_at: Instant | None = None
    last_started_at: Instant | None = None
    last_success_at: Instant | None = None
    retry_attempt: Count | None = None
    consecutive_failures: Count | None = None
    missed_runs: Count | None = None
    interrupted_runs: Count | None = None
    pending: Count | None = None
    error_code: Id | None = None
    latest_duration_seconds: float | None = None
    last_report: JobReport | None = None


class SourceView(DomainModel):
    job_id: Id
    source_id: Id
    market_segment_id: Id | None = None
    health: Health
    last_success_at: Instant | None = None
    last_successful_request_at: Instant | None = None
    consecutive_failures: Count | None = None
    failed_attempts_in_window: Count | None = None
    retry_not_before: Instant | None = None
    last_observation_at: Instant | None = None
    observation_age_seconds: float | None = None
    expected_update_seconds: float | None = None
    freshness: Freshness
    coverage: Completeness
    detected_gaps: Count | None = None


class StorageView(DomainModel):
    status: Availability
    supported_schema: int = SCHEMA_VERSION
    schema_version: int | None = None
    market_bytes: Count | None = None
    state_bytes: Count | None = None
    free_bytes: Count | None = None
    writer_lease: bool | None = None
    pending_raw: Count | None = None
    pending_exports: Count | None = None
    managed_exports: Count | None = None


class RetentionView(DomainModel):
    scheduled: bool | None
    ttl_persist_blocked: bool = True
    last_success_at: Instant | None = None
    next_execution_at: Instant | None = None
    pending_at_last_cleanup: Count | None = None
    failed_at_last_cleanup: Count | None = None
    expired_at_last_cleanup: Count | None = None
    planned_files_at_last_cleanup: Count | None = None
    logical_records_deleted: Count | None = None
    managed_files_deleted: Count | None = None
    physical_reclaimed_bytes: Count | None = None
    external_copies_verified: bool | None = None


class Check(DomainModel):
    code: Id
    level: CheckLevel


class OperationalReport(DomainModel):
    schema_version: int = 1
    generated_at: Instant
    state: Availability
    supervisor: SupervisorView
    storage: StorageView
    jobs: tuple[JobView, ...]
    sources: tuple[SourceView, ...]
    retention: RetentionView


class JobMeasurements(DomainModel):
    job_id: Id
    metrics: JobMetrics


class MetricsReport(DomainModel):
    schema_version: int = 1
    state: Availability
    generated_at: Instant
    counters_and_durations: tuple[JobMeasurements, ...]
    pending_jobs: Count | None
    missed_runs: Count | None
    active_workers: Count | None
    storage: StorageView


class DoctorReport(DomainModel):
    schema_version: int = 1
    checks: tuple[Check, ...]
    status: OperationalReport


def lease_held(path: Path) -> bool | None:
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    except FileNotFoundError:
        return None
    except OSError:
        return None
    try:
        flock(fd, LOCK_SH | LOCK_NB)
        return False
    except BlockingIOError:
        return True
    except OSError:
        return None
    finally:
        os.close(fd)


class _StateSnapshot(DomainModel):
    status: Availability
    states: dict[str, JobState] = {}
    registry: dict[str, JobDescriptor] = {}
    metrics: dict[str, JobMetrics] = {}
    recent_failures: dict[str, int] = {}
    deadlines: dict[str, Instant] = {}
    heartbeat: Heartbeat | None = None


def _read_state(path: Path, limit: int) -> _StateSnapshot:
    if not path.is_file():
        return _StateSnapshot(status=Availability.MISSING)
    try:
        with closing(
            sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=0.1)
        ) as db:
            db.execute("PRAGMA query_only=ON")
            db.execute("BEGIN")
            available = {
                name
                for (name,) in db.execute("SELECT name FROM sqlite_master WHERE type = 'table'")
            }
            if "job_state" not in available:
                return _StateSnapshot(status=Availability.SCHEMA_MISMATCH)
            states = {
                key: JobState.model_validate_json(payload)
                for key, payload in db.execute("SELECT job_id, payload FROM job_state")
            }
            metrics = (
                {
                    key: JobMetrics.model_validate_json(payload)
                    for key, payload in db.execute("SELECT job_id, payload FROM job_metrics")
                }
                if "job_metrics" in available
                else {}
            )
            row = (
                db.execute("SELECT payload FROM scheduler_heartbeat WHERE singleton = 1").fetchone()
                if "scheduler_heartbeat" in available
                else None
            )
            registry = (
                {
                    key: JobDescriptor.model_validate_json(payload)
                    for key, payload in db.execute("SELECT job_id, payload FROM job_registry")
                }
                if "job_registry" in available
                else {}
            )
            metrics = {
                key: value
                for key, value in metrics.items()
                if key in states and states[key].config_id == value.config_id
            }
            recent = {}
            if "execution_history" in available:
                for key in states:
                    reports = db.execute(
                        "SELECT payload FROM execution_history WHERE job_id = ? "
                        "ORDER BY sequence DESC LIMIT ?",
                        (key, limit),
                    )
                    recent[key] = sum(
                        JobReport.model_validate_json(payload).outcome.status
                        in (JobStatus.FAILED, JobStatus.TIMED_OUT)
                        for (payload,) in reports
                    )
            deadlines = (
                dict(
                    db.execute(
                        "SELECT provider, not_before FROM request_deadlines WHERE endpoint = ''"
                    )
                )
                if "request_deadlines" in available
                else {}
            )
            return _StateSnapshot(
                status=Availability.AVAILABLE,
                states=states,
                registry=registry,
                metrics=metrics,
                deadlines=deadlines,
                heartbeat=Heartbeat.model_validate_json(row[0]) if row else None,
                recent_failures=recent,
            )
    except sqlite3.OperationalError as error:
        return _StateSnapshot(
            status=(
                Availability.BUSY
                if error.sqlite_errorcode in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)
                else Availability.UNAVAILABLE
            )
        )
    except (sqlite3.Error, OSError, ValidationError):
        return _StateSnapshot(status=Availability.UNAVAILABLE)


def _file_bytes(path: Path, suffixes: tuple[str, ...]) -> int | None:
    try:
        size = path.stat().st_size
    except OSError:
        return None
    for suffix in suffixes:
        try:
            size += path.with_name(path.name + suffix).stat().st_size
        except OSError:
            continue
    return size


def _storage(path: Path, state: Path, now: datetime) -> StorageView:
    root = next((p for p in path.absolute().parents if p.is_dir()), None)
    try:
        free = disk_usage(root).free if root else None
    except OSError:
        free = None
    lease = lease_held(path.with_name(path.name + ".writer.lock"))
    values = StorageView(
        status=Availability.MISSING,
        market_bytes=_file_bytes(path, (".wal",)),
        state_bytes=_file_bytes(state, ("-wal", "-shm", "-journal")),
        free_bytes=free,
        writer_lease=lease,
    )
    if not path.is_file():
        return values
    if lease is True:
        return values.model_copy(update={"status": Availability.BUSY})

    import duckdb

    try:
        with duckdb.connect(str(path), read_only=True) as db:
            metadata = db.execute(
                "SELECT count(*) FROM information_schema.tables "
                "WHERE table_name = 'schema_metadata'"
            ).fetchone()
            version = None
            if metadata and metadata[0]:
                row = db.execute("SELECT version FROM schema_metadata").fetchone()
                version = row[0] if row else None
            if version != SCHEMA_VERSION:
                return values.model_copy(
                    update={"status": Availability.SCHEMA_MISMATCH, "schema_version": version}
                )
            raw, exports, total = db.execute(
                """
                SELECT (SELECT count(*) FROM retention_raw_pending),
                       count(*) FILTER (WHERE status <> 'READY' OR expires_at <= ?),
                       count(*) FROM managed_exports
                """,
                [now],
            ).fetchone()
            return values.model_copy(
                update={
                    "status": Availability.AVAILABLE,
                    "schema_version": version,
                    "pending_raw": raw,
                    "pending_exports": exports,
                    "managed_exports": total,
                }
            )
    except duckdb.Error as error:
        details = str(error).lower()
        locked = (
            "could not set lock" in details
            or "different configuration" in details
            or "conflicting lock" in details
        )
        return values.model_copy(
            update={
                "status": Availability.BUSY if locked else Availability.UNAVAILABLE,
            }
        )


def _kind(job: JobDescriptor | None, state: JobState | None) -> str | None:
    if job is not None:
        return job.kind
    return state.last_report.job_type if state and state.last_report else None


class Inspector:
    """Point-in-time operational views of SQLite and permitted storage metadata."""

    def __init__(
        self,
        settings: Settings,
        market_path: Path,
        state_path: Path,
        schedule: SchedulerSettings | None = None,
        *,
        now: datetime | None = None,
    ) -> None:
        self.settings = settings
        self.market_path = market_path
        self.state_path = state_path
        self.schedule = schedule
        self.now = now or datetime.now(UTC)
        self.snapshot = _read_state(state_path, settings.observation.health_window_attempts)

    def _supervisor(self) -> SupervisorView:
        lock = lease_held(self.state_path.with_name(self.state_path.name + ".lock"))
        heartbeat = self.snapshot.heartbeat
        age = (self.now - heartbeat.updated_at).total_seconds() if heartbeat else None
        responsive = (
            True
            if heartbeat
            and lock
            and heartbeat.phase == SupervisorPhase.RUNNING
            and heartbeat.last_tick_at is not None
            and age is not None
            and 0 <= age <= self.settings.observation.stale_after_seconds
            else False
            if heartbeat is not None or lock is False
            else None
        )
        return SupervisorView(
            heartbeat=heartbeat,
            local_coordinator_lease=lock,
            responsive=responsive,
            heartbeat_age_seconds=age,
        )

    def _job(
        self,
        key: str,
        definition: JobDescriptor | None,
        supervisor: SupervisorView,
    ) -> JobView:
        state = self.snapshot.states.get(key)
        source = definition.source_id if definition else None
        segment = definition.market_segment_id if definition else None
        report = state.last_report if state else None
        active = state.active if state else None
        deadline = (
            self.snapshot.deadlines.get(definition.provider)
            if definition and definition.provider
            else None
        )
        phase = JobPhase.UNKNOWN
        if definition and not definition.enabled:
            phase = JobPhase.DISABLED
        elif state:
            if state.suspended_code:
                phase = JobPhase.PAUSED
            elif active and active.running:
                phase = (
                    JobPhase.RUNNING
                    if supervisor.responsive
                    else JobPhase.STALE
                    if supervisor.local_coordinator_lease
                    else JobPhase.INTERRUPTED
                )
            elif active and report and report.status == JobStatus.RETRY_WAIT:
                phase = JobPhase.RETRY_WAIT
            elif (
                active
                and state.interrupted_runs
                and (not report or report.status == JobStatus.INTERRUPTED)
            ):
                phase = JobPhase.INTERRUPTED
            elif report and report.status in (
                JobStatus.FAILED,
                JobStatus.TIMED_OUT,
                JobStatus.POLICY_BLOCKED,
            ):
                phase = JobPhase.FAILED
            elif state.next_scheduled_at or state.pending:
                phase = JobPhase.SCHEDULED
        ready = (
            active.ready_at
            if active and not active.running
            else state.pending[0]
            if state and state.pending and not active
            else state.next_scheduled_at
            if state and not active
            else None
        )
        if phase in (JobPhase.PAUSED, JobPhase.DISABLED):
            ready = None
        if ready and deadline and deadline > ready:
            ready = deadline
        return JobView(
            job_id=key,
            job_type=_kind(definition, state),
            enabled=definition.enabled if definition else None,
            source_id=source,
            market_segment_id=segment,
            phase=phase,
            next_scheduled_at=state.next_scheduled_at if state else None,
            next_eligible_at=ready,
            last_scheduled_at=state.last_scheduled_at if state else None,
            last_started_at=state.last_started_at if state else None,
            last_success_at=state.last_success_at if state else None,
            retry_attempt=active.attempt if active else None,
            consecutive_failures=state.consecutive_failures if state else None,
            missed_runs=state.missed_runs if state else None,
            interrupted_runs=state.interrupted_runs if state else None,
            pending=len(state.pending) if state else None,
            error_code=state.suspended_code
            if state and state.suspended_code
            else (report.outcome.code if report else None),
            latest_duration_seconds=report.duration_seconds if report else None,
            last_report=report,
        )

    def _source(self, view: JobView, job: JobDescriptor) -> SourceView:
        assert view.source_id is not None
        metrics = self.snapshot.metrics.get(view.job_id)
        last_observation = metrics.last_observation if metrics else None
        quality = metrics.last_quality if metrics else None
        cadence = metrics.expected_update_seconds if metrics else None
        if cadence is None:
            cadence = job.expected_update_seconds
        freshness = classify_freshness(
            self.settings.quality,
            now=self.now,
            observed=last_observation,
            cadence=timedelta(seconds=cadence) if cadence else None,
        )
        deadline = self.snapshot.deadlines.get(job.provider) if job.provider else None
        throttled = bool(deadline and deadline > self.now)
        code = view.error_code
        outcome = view.last_report.outcome.status if view.last_report else None
        health = Health.UNKNOWN
        if view.enabled is not False:
            if code == ErrorCategory.POLICY or outcome == JobStatus.POLICY_BLOCKED:
                health = Health.POLICY_BLOCKED
            elif code in (
                ErrorCategory.CONFIGURATION,
                ErrorCategory.AUTHENTICATION,
                ErrorCategory.UNSUPPORTED_OPERATION,
                ErrorCategory.SCHEMA_MISMATCH,
            ):
                health = Health.CONFIGURATION_ERROR
            elif code == ErrorCategory.RATE_LIMIT:
                health = Health.RATE_LIMITED
            elif code in (ErrorCategory.SOURCE_UNAVAILABLE, ErrorCategory.SOURCE_TIMEOUT):
                health = Health.UNAVAILABLE
            elif (
                outcome == JobStatus.FAILED
                or outcome == JobStatus.PARTIAL
                or freshness == Freshness.STALE
            ):
                health = Health.DEGRADED
            elif outcome in (JobStatus.SUCCESS, JobStatus.EMPTY, JobStatus.NO_UPDATE):
                health = Health.HEALTHY
        return SourceView(
            job_id=view.job_id,
            source_id=view.source_id,
            market_segment_id=view.market_segment_id,
            health=health,
            last_success_at=view.last_success_at,
            last_successful_request_at=metrics.last_request_success_at if metrics else None,
            consecutive_failures=view.consecutive_failures,
            failed_attempts_in_window=self.snapshot.recent_failures.get(view.job_id),
            retry_not_before=deadline if throttled and code == ErrorCategory.RATE_LIMIT else None,
            last_observation_at=last_observation,
            observation_age_seconds=(self.now - last_observation).total_seconds()
            if last_observation and self.now >= last_observation
            else None,
            expected_update_seconds=cadence,
            freshness=freshness,
            coverage=quality.coverage if quality else Completeness.UNKNOWN,
            detected_gaps=quality.missing_intervals if quality else None,
        )

    def status(self) -> OperationalReport:
        definitions = self.snapshot.registry.copy()
        if self.schedule:
            definitions.update((job.job_id, job.describe()) for job in self.schedule.jobs)
        supervisor = self._supervisor()
        jobs = tuple(
            self._job(key, definitions.get(key), supervisor)
            for key in sorted(definitions.keys() | self.snapshot.states.keys())
        )
        sources = tuple(
            self._source(job, definitions[job.job_id])
            for job in jobs
            if job.source_id is not None and job.job_id in definitions
        )
        retention_jobs = [job for job in jobs if job.job_type == "RETENTION"]
        cleanup = max(
            (job for job in retention_jobs if job.last_report and job.last_report.outcome.cleanup),
            key=lambda job: job.last_report.finished_at,
            default=None,
        )
        last = cleanup.last_report.outcome if cleanup is not None else None
        counts = last.cleanup if last else None
        successes = [job.last_success_at for job in retention_jobs if job.last_success_at]
        future = [job.next_eligible_at for job in retention_jobs if job.next_eligible_at]
        return OperationalReport(
            generated_at=self.now,
            state=self.snapshot.status,
            supervisor=supervisor,
            storage=_storage(self.market_path, self.state_path, self.now),
            jobs=jobs,
            sources=sources,
            retention=RetentionView(
                scheduled=any(
                    job.kind == "RETENTION" and job.enabled for job in definitions.values()
                )
                if definitions
                else None,
                last_success_at=max(successes, default=None),
                next_execution_at=min(future, default=None),
                pending_at_last_cleanup=counts.pending if counts else None,
                failed_at_last_cleanup=counts.failed if counts else None,
                expired_at_last_cleanup=counts.expired if counts else None,
                planned_files_at_last_cleanup=counts.planned_files if counts else None,
                logical_records_deleted=last.records_deleted if last else None,
                managed_files_deleted=last.files_deleted if last else None,
                physical_reclaimed_bytes=counts.reclaimed_bytes if counts else None,
            ),
        )

    def metrics(self) -> MetricsReport:
        supervisor = self._supervisor()
        available = self.snapshot.status == Availability.AVAILABLE
        return MetricsReport(
            state=self.snapshot.status,
            generated_at=self.now,
            counters_and_durations=tuple(
                JobMeasurements(job_id=key, metrics=value)
                for key, value in sorted(self.snapshot.metrics.items())
            ),
            pending_jobs=sum(bool(state.pending) for state in self.snapshot.states.values())
            if available
            else None,
            missed_runs=sum(state.missed_runs for state in self.snapshot.states.values())
            if available
            else None,
            active_workers=supervisor.heartbeat.active_workers
            if supervisor.responsive and supervisor.heartbeat
            else None,
            storage=_storage(self.market_path, self.state_path, self.now),
        )

    def doctor(self) -> DoctorReport:
        status = self.status()
        storage = status.storage
        minimum = self.settings.observation.minimum_free_bytes
        checks = [
            Check(
                code="RUNTIME",
                level=CheckLevel.OK if sys.version_info[:2] == (3, 12) else CheckLevel.ERROR,
            ),
            Check(code="CONFIGURATION", level=CheckLevel.OK),
        ]
        for code, value in (
            ("MARKET_DATABASE", storage.status),
            ("OPERATIONAL_STATE", status.state),
        ):
            checks.append(
                Check(
                    code=code,
                    level={
                        Availability.AVAILABLE: CheckLevel.OK,
                        Availability.MISSING: CheckLevel.UNKNOWN,
                        Availability.BUSY: CheckLevel.WARNING,
                        Availability.UNAVAILABLE: CheckLevel.ERROR,
                        Availability.SCHEMA_MISMATCH: CheckLevel.ERROR,
                    }[value],
                )
            )
        checks.extend(
            (
                Check(
                    code="DISK_SPACE",
                    level=CheckLevel.UNKNOWN
                    if storage.free_bytes is None
                    else CheckLevel.ERROR
                    if minimum is not None and storage.free_bytes < minimum
                    else CheckLevel.OK,
                ),
                Check(
                    code="DIRECTORIES",
                    level=CheckLevel.OK
                    if self.market_path.parent.is_dir() and self.state_path.parent.is_dir()
                    else CheckLevel.WARNING,
                ),
                Check(
                    code="SCHEDULER_RESPONSIVE",
                    level=CheckLevel.OK
                    if status.supervisor.responsive
                    else CheckLevel.WARNING
                    if status.supervisor.local_coordinator_lease
                    else CheckLevel.UNKNOWN,
                ),
                Check(
                    code="RECOVERY",
                    level=CheckLevel.WARNING
                    if (
                        storage.pending_raw
                        or storage.pending_exports
                        or any(job.phase == JobPhase.INTERRUPTED for job in status.jobs)
                    )
                    else CheckLevel.OK
                    if storage.status == Availability.AVAILABLE
                    else CheckLevel.UNKNOWN,
                ),
                Check(
                    code="RETENTION_SCHEDULE",
                    level=CheckLevel.OK
                    if status.retention.scheduled
                    else CheckLevel.WARNING
                    if self.schedule
                    else CheckLevel.UNKNOWN,
                ),
                Check(code="DATA_POLICY_TTL_BLOCKED", level=CheckLevel.OK),
                Check(
                    code="SOURCE_CONFIGURATION",
                    level=CheckLevel.WARNING
                    if any(
                        source.health in (Health.CONFIGURATION_ERROR, Health.POLICY_BLOCKED)
                        for source in status.sources
                    )
                    else CheckLevel.OK
                    if self.schedule
                    else CheckLevel.UNKNOWN,
                ),
            )
        )
        return DoctorReport(status=status, checks=tuple(checks))
