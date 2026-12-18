"""Read-only inspection of scheduler state and local storage."""

import os
import sqlite3
from contextlib import closing
from datetime import datetime
from enum import StrEnum
from fcntl import LOCK_NB, LOCK_SH, flock
from pathlib import Path
from shutil import disk_usage

from pydantic import ValidationError

from quantcore.core.models import Count, DomainModel, Instant
from quantcore.observability.models import Heartbeat, JobDescriptor, JobMetrics
from quantcore.scheduler.models import (
    JobReport,
    JobState,
    JobStatus,
)
from quantcore.storage.schema import SCHEMA_VERSION


class Availability(StrEnum):
    AVAILABLE = "AVAILABLE"
    MISSING = "MISSING"
    BUSY = "BUSY"
    SCHEMA_MISMATCH = "SCHEMA_MISMATCH"
    UNAVAILABLE = "UNAVAILABLE"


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


def read_state(path: Path, limit: int) -> _StateSnapshot:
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


def inspect_storage(path: Path, state: Path, now: datetime) -> StorageView:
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
