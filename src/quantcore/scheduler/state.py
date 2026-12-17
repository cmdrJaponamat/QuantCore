"""A single-owner SQLite file for scheduler metadata and provider deadlines."""

import os
import sqlite3
from datetime import datetime
from fcntl import LOCK_EX, LOCK_NB, flock
from pathlib import Path
from threading import RLock
from typing import Self

from quantcore.scheduler.models import JobState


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

    def save(self, job_id: str, state: JobState) -> None:
        with self._lock:
            assert self._db is not None
            with self._db:
                self._db.execute(
                    "INSERT OR REPLACE INTO job_state VALUES (?, ?)",
                    (job_id, state.model_dump_json()),
                )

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
