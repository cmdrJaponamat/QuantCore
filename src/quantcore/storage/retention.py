"""Plan and execute expiry in Silver, Bronze and managed exports."""

from collections.abc import Callable
from contextlib import AbstractContextManager
from datetime import datetime
from enum import StrEnum
from pathlib import Path
from time import monotonic
from typing import Annotated
from uuid import uuid4

from duckdb import DuckDBPyConnection
from duckdb import Error as DuckDBError
from pydantic import Field

from quantcore.core.models import DomainModel, Instant
from quantcore.storage.base import StorageError
from quantcore.storage.exports import EXPORT_DEADLINES, cleanup_stage
from quantcore.storage.managed import managed_directory, root_identity, unlink_managed
from quantcore.storage.raw import RawArchive


class RetentionMode(StrEnum):
    PLAN = "PLAN"
    EXECUTE = "EXECUTE"


class RetentionCode(StrEnum):
    DATABASE_ROLLBACK = "DATABASE_ROLLBACK"
    RAW_INVENTORY = "RAW_INVENTORY"
    RAW_DELETE = "RAW_DELETE"
    EXPORT_ROOT = "EXPORT_ROOT"
    EXPORT_DELETE = "EXPORT_DELETE"


class RetentionStatus(StrEnum):
    COMPLETE = "COMPLETE"
    PENDING = "PENDING"
    PARTIAL = "PARTIAL"
    FAILED = "FAILED"


class RetentionOptions(DomainModel):
    batch_size: Annotated[int, Field(gt=0)] = 1000


class RetentionReport(DomainModel):
    run_id: str
    mode: RetentionMode
    started_at: Instant
    finished_at: Instant
    duration_seconds: float
    examined_records: int
    expired_records: int
    planned_files: int
    deleted_records: int
    deleted_files: int
    missing_files: int
    failed_operations: int
    pending_operations: int
    unlinked_file_bytes: int
    estimated_reclaimed_bytes: int | None = None
    measured_reclaimed_bytes: int | None = None
    status: RetentionStatus
    error_codes: tuple[RetentionCode, ...] = ()


_EXPIRED = """
    WITH expired_snapshots AS (
        SELECT source_id, market_key, snapshot_id, revision
        FROM market_snapshots s
        LEFT JOIN effective_retention_deadlines d ON d.retention_key =
            retention_key(['snapshot', s.source_id, s.market_key, s.snapshot_id])
        WHERE least(s.expires_at, d.expires_at) <= $cutoff
    ), expired_bars AS (
        SELECT bar_id, revision FROM bar_deadlines WHERE expires_at <= $cutoff
    ), expired_history AS (
        SELECT history_id, revision FROM history_deadlines WHERE expires_at <= $cutoff
    ), expired_quality AS (
        SELECT assessment_id FROM quality_deadlines WHERE expires_at <= $cutoff
    ), expired_responses AS (
        SELECT r.source_id, r.response_id,
               json_extract_string(r.response_json, '$.bronze_archive_id') AS archive_id,
               least(r.expires_at, d.expires_at, s.expires_at) AS cutoff
        FROM source_responses r
        LEFT JOIN effective_retention_deadlines d
            ON d.retention_key = retention_key(['response', r.source_id, r.response_id])
        LEFT JOIN market_snapshots s USING (source_id, market_key, snapshot_id, revision)
        WHERE least(r.expires_at, d.expires_at, s.expires_at) <= $cutoff
    )
"""
_KEY = "source_id, market_key, snapshot_id, revision"


def _counts(db: DuckDBPyConnection, now: datetime) -> tuple[int, int]:
    return db.execute(
        f"""{_EXPIRED}
        SELECT
            (SELECT count(*) FROM market_snapshots) +
            (SELECT count(*) FROM market_offer_observations) +
            (SELECT count(*) FROM market_bars) +
            (SELECT count(*) FROM source_responses) +
            (SELECT count(*) FROM quality_assessments) +
            (SELECT count(*) FROM market_offer_history) +
            (SELECT count(*) FROM history_deliveries) +
            (SELECT count(*) FROM bar_deliveries),
            (SELECT count(*) FROM expired_snapshots) +
            (SELECT count(*) FROM market_offer_observations JOIN expired_snapshots USING ({_KEY})) +
            (SELECT count(*) FROM expired_bars) +
            (SELECT count(*) FROM expired_responses) +
            (SELECT count(*) FROM expired_history) +
            (SELECT count(*) FROM quality_assessments a WHERE
                EXISTS (SELECT 1 FROM expired_quality q WHERE q.assessment_id = a.assessment_id)
                OR EXISTS (SELECT 1 FROM expired_responses r WHERE
                    (r.source_id, r.response_id) = (a.source_id, a.response_id))) +
            (SELECT count(*) FROM history_deliveries d WHERE
                EXISTS (SELECT 1 FROM expired_history h WHERE
                    (h.history_id, h.revision) = (d.history_id, d.revision)) OR
                EXISTS (SELECT 1 FROM expired_responses r WHERE
                    (r.source_id, r.response_id) = (d.source_id, d.response_id))) +
            (SELECT count(*) FROM bar_deliveries d WHERE
                EXISTS (SELECT 1 FROM expired_bars b WHERE
                    (b.bar_id, b.revision) = (d.bar_id, d.revision)) OR
                EXISTS (SELECT 1 FROM expired_responses r WHERE
                    (r.source_id, r.response_id) = (d.source_id, d.response_id)))
        """,
        {"cutoff": now},
    ).fetchone()


def _delete_records(db: DuckDBPyConnection, now: datetime, batch: int) -> int:
    db.execute(
        f"""{_EXPIRED}, batch AS (
            SELECT {_KEY} FROM expired_snapshots ORDER BY {_KEY} LIMIT $batch_size
        )
        UPDATE source_responses SET snapshot_id = NULL, revision = NULL
        WHERE ({_KEY}) IN (SELECT {_KEY} FROM batch)""",
        {"cutoff": now, "batch_size": batch},
    )
    db.execute(
        """
        INSERT INTO retention_deadlines
        SELECT retention_key(['history', history_id]), min(expires_at)
        FROM history_deadlines WHERE expires_at <= ? GROUP BY history_id
        ON CONFLICT (retention_key) DO UPDATE
        SET expires_at = least(retention_deadlines.expires_at, excluded.expires_at)
        """,
        [now],
    )
    deleted = 0
    for table, related, key in (
        ("quality_assessments", "expired_quality", "assessment_id"),
        ("market_offer_observations", "expired_snapshots", _KEY),
        ("market_snapshots", "expired_snapshots", _KEY),
        ("bar_deliveries", "expired_bars", "bar_id, revision"),
        ("market_bars", "expired_bars", "bar_id, revision"),
        ("history_deliveries", "expired_history", "history_id, revision"),
        ("market_offer_history", "expired_history", "history_id, revision"),
    ):
        # Materialize the same ordered batch for parent and children before deleting rows.
        result = db.execute(
            f"""{_EXPIRED}, batch AS (
                   SELECT {key} FROM {related} ORDER BY {key} LIMIT $batch_size
               )
               DELETE FROM {table} WHERE ({key}) IN (SELECT {key} FROM batch)""",
            {"cutoff": now, "batch_size": batch},
        ).fetchone()
        deleted += result[0]

    db.execute(
        f"""CREATE TEMP TABLE retention_response_batch AS
        {_EXPIRED}
        SELECT r.source_id, r.response_id
        FROM expired_responses r
        WHERE NOT EXISTS (SELECT 1 FROM market_snapshots s
                          WHERE (s.source_id, s.first_response_id) = (r.source_id, r.response_id))
          AND NOT EXISTS (SELECT 1 FROM market_bars b
                          WHERE (b.source_id, b.first_response_id) = (r.source_id, r.response_id))
          AND NOT EXISTS (SELECT 1 FROM market_offer_history h
                          WHERE (h.source_id, h.first_response_id) = (r.source_id, r.response_id))
        ORDER BY r.source_id, r.response_id LIMIT $batch_size
        """,
        {"cutoff": now, "batch_size": batch},
    )
    for table in (
        "bar_deliveries",
        "history_deliveries",
        "quality_assessments",
        "source_responses",
    ):
        deleted += db.execute(f"""
            DELETE FROM {table} WHERE (source_id, response_id) IN (
                SELECT source_id, response_id FROM retention_response_batch
            )
        """).fetchone()[0]
    db.execute("DROP TABLE retention_response_batch")
    broken = db.execute("""
        SELECT EXISTS (
            SELECT 1 FROM market_offer_observations o
            ANTI JOIN market_snapshots s USING (source_id, market_key, snapshot_id, revision)
        ) OR EXISTS (
            SELECT 1 FROM market_snapshots s ANTI JOIN source_responses r
              ON r.source_id = s.source_id AND r.response_id = s.first_response_id
        ) OR EXISTS (
            SELECT 1 FROM market_bars b ANTI JOIN source_responses r
              ON r.source_id = b.source_id AND r.response_id = b.first_response_id
        ) OR EXISTS (
            SELECT 1 FROM bar_deliveries d ANTI JOIN market_bars b USING (bar_id, revision)
        ) OR EXISTS (
            SELECT 1 FROM bar_deliveries d
            ANTI JOIN source_responses r USING (source_id, response_id)
        ) OR EXISTS (
            SELECT 1 FROM market_offer_history h ANTI JOIN source_responses r
              ON r.source_id = h.source_id AND r.response_id = h.first_response_id
        ) OR EXISTS (
            SELECT 1 FROM history_deliveries d
            ANTI JOIN market_offer_history h USING (history_id, revision)
        ) OR EXISTS (
            SELECT 1 FROM history_deliveries d
            ANTI JOIN source_responses r USING (source_id, response_id)
        ) OR EXISTS (
            SELECT 1 FROM source_responses r
            ANTI JOIN market_snapshots s USING (source_id, market_key, snapshot_id, revision)
            WHERE r.snapshot_id IS NOT NULL AND r.revision IS NOT NULL
        )
    """).fetchone()[0]
    if broken:
        raise StorageError("Нарушена ссылочная целостность рыночных записей.")
    return deleted


def _raw_plan(
    db: DuckDBPyConnection, raw: RawArchive | None, now: datetime
) -> tuple[dict[str, datetime], int, int]:
    pending = dict(
        db.execute("SELECT archive_id, expires_at FROM retention_raw_pending").fetchall()
    )
    linked = db.execute(
        f"""{_EXPIRED}
        SELECT r.archive_id, min(r.cutoff) FROM expired_responses r
        WHERE r.archive_id IS NOT NULL AND NOT EXISTS (
            SELECT 1 FROM source_responses live
            WHERE json_extract_string(live.response_json, '$.bronze_archive_id') = r.archive_id
              AND NOT EXISTS (
                  SELECT 1 FROM expired_responses e
                  WHERE (e.source_id, e.response_id) = (live.source_id, live.response_id)
              )
        ) GROUP BY r.archive_id
        """,
        {"cutoff": now},
    ).fetchall()
    for archive_id, cutoff in linked:
        pending[archive_id] = min(cutoff, pending.get(archive_id, now))
    if raw is None:
        return pending, 0, 0
    try:
        receipts, failures = raw.retention_inventory()
    except (OSError, StorageError):
        return pending, 0, 1
    for archive_id, receipt in receipts.items():
        if receipt.expires_at is not None and receipt.expires_at <= now:
            pending[archive_id] = min(receipt.expires_at, pending.get(archive_id, now))
    return pending, len(receipts), failures


def _export_plan(db: DuckDBPyConnection, now: datetime) -> list[tuple]:
    return db.execute(
        f"""
        SELECT artifact_id, root_id, filename, stage_name, device, inode, mtime_ns,
               stage_device, stage_inode, status
        FROM ({EXPORT_DEADLINES})
        WHERE status IN ('WRITING', 'PUBLISHING') OR deadline <= ? ORDER BY artifact_id
    """,
        [now],
    ).fetchall()


def _delete_export(db: DuckDBPyConnection, root: Path | None, row: tuple) -> tuple[int, int, int]:
    (
        artifact_id,
        recorded_root,
        filename,
        stage,
        device,
        inode,
        mtime_ns,
        stage_dev,
        stage_ino,
        status,
    ) = row
    if root is None:
        raise StorageError("Не настроен каталог управляемого экспорта.")
    with managed_directory(root) as directory:
        if root_identity(root, directory) != recorded_root:
            raise StorageError("Каталог не соответствует зарегистрированному экспорту.")
        size = None
        if status in ("READY", "DELETING"):
            db.execute(
                "UPDATE managed_exports SET status = 'DELETING' WHERE artifact_id = ?",
                [artifact_id],
            )
            size = unlink_managed(directory, filename, (device, inode, mtime_ns))
        elif status == "PUBLISHING":
            # A concurrently created unrelated target is left untouched.
            try:
                size = unlink_managed(directory, filename, (device, inode, mtime_ns))
            except StorageError:
                pass
        staged = cleanup_stage(directory, stage, (stage_dev, stage_ino))
    db.execute("DELETE FROM managed_exports WHERE artifact_id = ?", [artifact_id])
    removed = (size is not None) + len(staged)
    return removed, int(removed == 0), max(size or 0, sum(staged))


def run_retention(
    db: DuckDBPyConnection,
    *,
    mode: RetentionMode,
    options: RetentionOptions,
    clock: Callable[[], datetime],
    transaction: Callable[[], AbstractContextManager],
    raw: RawArchive | None,
    exports_root: Path | None,
) -> RetentionReport:
    timer = monotonic()
    now = clock()
    errors = []
    examined, expired = _counts(db, now)
    raw_plan, raw_count, failures = _raw_plan(db, raw, now)
    raw_pending = 0
    try:
        raw_root = raw.retention_root_id() if raw is not None else None
        raw_pending = raw.count_pending() if raw is not None else 0
    except (OSError, StorageError):
        raw_root = None
    if failures:
        errors.extend([RetentionCode.RAW_INVENTORY] * failures)
    exports = _export_plan(db, now)
    examined += raw_count + raw_pending
    examined += db.execute("SELECT count(*) FROM managed_exports").fetchone()[0]
    eligible_raw = {key: expiry for key, expiry in raw_plan.items() if expiry <= now}
    planned_files = len(exports) + len(eligible_raw) + raw_pending
    records = removed = missing = size = 0
    pending = expired + planned_files
    if mode == RetentionMode.EXECUTE:
        try:
            with transaction():
                # Commit the deletion intent and detach references before touching Bronze.
                for archive_id, deadline in list(eligible_raw.items())[: options.batch_size]:
                    db.execute(
                        """
                        INSERT INTO retention_raw_pending VALUES (?, ?, ?)
                        ON CONFLICT (archive_id) DO UPDATE
                        SET expires_at = least(retention_raw_pending.expires_at,
                                               excluded.expires_at),
                            root_id = coalesce(retention_raw_pending.root_id, excluded.root_id)
                    """,
                        [archive_id, deadline, raw_root],
                    )
                    db.execute(
                        """
                        UPDATE source_responses
                        SET response_json = json_merge_patch(
                            response_json, '{"bronze_archive_id":null}'
                        )
                        WHERE json_extract_string(response_json, '$.bronze_archive_id') = ?
                    """,
                        [archive_id],
                    )
                records = _delete_records(db, now, options.batch_size)
        except (DuckDBError, StorageError):
            errors.append(RetentionCode.DATABASE_ROLLBACK)
        else:
            for archive_id, deadline in list(eligible_raw.items())[: options.batch_size]:
                try:
                    if raw is None:
                        raise StorageError("Каталог Bronze не настроен.")
                    (expected_root,) = db.execute(
                        "SELECT root_id FROM retention_raw_pending WHERE archive_id = ?",
                        [archive_id],
                    ).fetchone()
                    unlinked = raw.retire(archive_id, deadline, now, expected_root)
                    db.execute(
                        "DELETE FROM retention_raw_pending WHERE archive_id = ?", [archive_id]
                    )
                    if unlinked is None:
                        missing += 1
                    else:
                        removed += 1
                        size += unlinked
                except (OSError, StorageError, DuckDBError):
                    errors.append(RetentionCode.RAW_DELETE)
            for entry in exports[: options.batch_size]:
                try:
                    count, absent, unlinked = _delete_export(db, exports_root, entry)
                    removed += count
                    missing += absent
                    size += unlinked
                except (OSError, StorageError, DuckDBError):
                    errors.append(
                        RetentionCode.EXPORT_ROOT
                        if exports_root is None
                        else RetentionCode.EXPORT_DELETE
                    )
            if raw is not None and raw_pending:
                try:
                    removed += raw.cleanup_pending(limit=options.batch_size)
                    raw_pending = raw.count_pending()
                except StorageError:
                    errors.append(RetentionCode.RAW_DELETE)
            pending = (
                raw_pending
                + _counts(db, now)[1]
                + len(_export_plan(db, now))
                + len([expiry for expiry in _raw_plan(db, raw, now)[0].values() if expiry <= now])
            )
    status = RetentionStatus.COMPLETE
    if RetentionCode.DATABASE_ROLLBACK in errors:
        status = RetentionStatus.FAILED
    elif errors:
        status = RetentionStatus.PARTIAL
    elif mode == RetentionMode.EXECUTE and pending:
        status = RetentionStatus.PENDING
    return RetentionReport(
        run_id=uuid4().hex,
        mode=mode,
        started_at=now,
        finished_at=clock(),
        duration_seconds=monotonic() - timer,
        examined_records=examined,
        expired_records=expired,
        planned_files=planned_files,
        deleted_records=records,
        deleted_files=removed,
        missing_files=missing,
        failed_operations=len(errors),
        pending_operations=pending,
        unlinked_file_bytes=size,
        status=status,
        error_codes=tuple(dict.fromkeys(errors)),
    )
