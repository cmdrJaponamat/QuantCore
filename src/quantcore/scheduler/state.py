"""A single-owner SQLite file for scheduler metadata and provider deadlines."""

import os
import sqlite3
from datetime import datetime, timedelta
from fcntl import LOCK_EX, LOCK_NB, flock
from pathlib import Path
from threading import RLock
from typing import Self

from quantcore.observability.counters import record_attempt
from quantcore.observability.models import Heartbeat, JobDescriptor, JobMetrics, OperationalSettings
from quantcore.scheduler.models import JobReport, JobState


class StateStore:
    def __init__(self, path: Path) -> None:
        self._lock = RLock()
        path.parent.mkdir(parents=True, exist_ok=True)
        self._lease = os.open(
            path.with_name(path.name + ".lock"), os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600
        )
        self._db: sqlite3.Connection | None = None
        try:
            flock(self._lease, LOCK_EX | LOCK_NB)
            fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
            os.close(fd)
            self._db = sqlite3.connect(path, check_same_thread=False)
            self._db.executescript("""
                CREATE TABLE IF NOT EXISTS job_state (
                    job_id TEXT PRIMARY KEY, payload TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS scheduler_heartbeat (
                    singleton INTEGER PRIMARY KEY CHECK (singleton = 1), payload TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS job_registry (
                    job_id TEXT PRIMARY KEY, payload TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS job_metrics (
                    job_id TEXT PRIMARY KEY, payload TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS execution_history (
                    sequence INTEGER PRIMARY KEY, job_id TEXT NOT NULL,
                    finished_at TEXT NOT NULL, payload TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS execution_by_job ON execution_history(job_id, sequence);
                CREATE INDEX IF NOT EXISTS execution_by_age ON execution_history(finished_at);
                CREATE TABLE IF NOT EXISTS job_presence (
                    job_id TEXT PRIMARY KEY, last_seen TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS request_deadlines (
                    provider TEXT NOT NULL, endpoint TEXT NOT NULL, not_before TEXT NOT NULL,
                    PRIMARY KEY (provider, endpoint)
                );
            """)
        except BaseException:
            self.close()
            raise

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def close(self) -> None:
        with self._lock:
            if self._db is not None:
                self._db.close()
                self._db = None
            if self._lease is not None:
                os.close(self._lease)
                self._lease = None

    def load(self, job_id: str) -> JobState | None:
        with self._lock:
            assert self._db is not None
            row = self._db.execute("SELECT payload FROM job_state WHERE job_id = ?", (job_id,))
            value = row.fetchone()
            return JobState.model_validate_json(value[0]) if value is not None else None

    def save(
        self,
        job_id: str,
        state: JobState,
        *,
        report: JobReport | None = None,
        history_limit: int = 100,
    ) -> None:
        with self._lock:
            assert self._db is not None
            with self._db:
                self._db.execute(
                    "INSERT OR REPLACE INTO job_state VALUES (?, ?)",
                    (job_id, state.model_dump_json()),
                )

                if report is not None:
                    self._record(job_id, state, report, history_limit)

    def _record(self, job_id: str, state: JobState, report: JobReport, limit: int) -> None:
        assert self._db is not None
        row = self._db.execute("SELECT payload FROM job_metrics WHERE job_id = ?", (job_id,))
        found = row.fetchone()
        metrics = JobMetrics.model_validate_json(found[0]) if found else None
        if metrics is None or metrics.config_id != state.config_id:
            metrics = JobMetrics(config_id=state.config_id, since=report.started_at)
        updated = record_attempt(metrics, report)
        self._db.execute(
            "INSERT OR REPLACE INTO job_metrics VALUES (?, ?)", (job_id, updated.model_dump_json())
        )
        self._db.execute(
            "INSERT INTO execution_history (job_id, finished_at, payload) VALUES (?, ?, ?)",
            (job_id, report.finished_at.isoformat(), report.model_dump_json()),
        )
        self._db.execute(
            """
            DELETE FROM execution_history WHERE job_id = ? AND sequence <= (
                SELECT sequence FROM execution_history WHERE job_id = ?
                ORDER BY sequence DESC LIMIT 1 OFFSET ?
            )
            """,
            (job_id, job_id, limit),
        )

    def heartbeat(
        self,
        value: Heartbeat,
        *,
        maintain: OperationalSettings | None = None,
        jobs: tuple[JobDescriptor, ...] = (),
    ) -> None:
        with self._lock:
            assert self._db is not None
            with self._db:
                self._db.execute(
                    "INSERT OR REPLACE INTO scheduler_heartbeat VALUES (1, ?)",
                    (value.model_dump_json(),),
                )
                if maintain is not None:
                    self._prune(value.updated_at, maintain, jobs)

    def _prune(
        self, now: datetime, settings: OperationalSettings, jobs: tuple[JobDescriptor, ...]
    ) -> None:
        assert self._db is not None
        stamp = now.isoformat()
        self._db.execute(
            "INSERT OR IGNORE INTO job_presence SELECT job_id, ? FROM job_state", (stamp,)
        )
        self._db.executemany(
            "INSERT OR REPLACE INTO job_presence VALUES (?, ?)",
            [(job.job_id, stamp) for job in jobs],
        )
        # Entries removed from a configuration stay inspectable until expiry.
        current = {job.job_id for job in jobs}
        registered = self._db.execute("SELECT job_id, payload FROM job_registry").fetchall()
        old = [
            (
                key,
                JobDescriptor.model_validate_json(payload)
                .model_copy(update={"enabled": False})
                .model_dump_json(),
            )
            for key, payload in registered
            if key not in current
        ]
        self._db.executemany(
            "INSERT OR REPLACE INTO job_registry VALUES (?, ?)",
            old + [(job.job_id, job.model_dump_json()) for job in jobs],
        )
        cutoff = (now - timedelta(days=settings.obsolete_jobs_days)).isoformat()
        for table in (
            "job_state",
            "job_metrics",
            "execution_history",
            "job_registry",
            "job_presence",
        ):
            self._db.execute(
                f"DELETE FROM {table} WHERE job_id IN ("
                "SELECT job_id FROM job_presence WHERE last_seen < ?"
                ")",
                (cutoff,),
            )
        end = (now - timedelta(days=settings.history_days)).isoformat()
        self._db.execute("DELETE FROM execution_history WHERE finished_at < ?", (end,))
        self._db.execute(
            """
            DELETE FROM execution_history WHERE sequence IN (
                SELECT sequence FROM (
                    SELECT sequence, row_number() OVER (
                        PARTITION BY job_id ORDER BY sequence DESC
                    ) n
                    FROM execution_history
                ) WHERE n > ?
            )
            """,
            (settings.history_per_job,),
        )
        self._db.execute("DELETE FROM request_deadlines WHERE not_before <= ?", (stamp,))

    def deadlines(self) -> dict[tuple[str, str], datetime]:
        with self._lock:
            assert self._db is not None
            rows = self._db.execute("SELECT * FROM request_deadlines")
            return {
                (provider, endpoint): datetime.fromisoformat(value)
                for provider, endpoint, value in rows
            }

    def reserve(self, deadlines: dict[tuple[str, str], datetime]) -> None:
        with self._lock:
            assert self._db is not None
            with self._db:
                self._db.executemany(
                    "INSERT OR REPLACE INTO request_deadlines VALUES (?, ?, ?)",
                    [
                        (provider, endpoint, at.isoformat())
                        for (provider, endpoint), at in deadlines.items()
                    ],
                )
