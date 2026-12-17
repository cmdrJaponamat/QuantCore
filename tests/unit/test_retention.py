from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path

import duckdb
import pytest

from quantcore.adapters.base import SnapshotRequest, SnapshotResult
from quantcore.adapters.synthetic import SyntheticAdapter
from quantcore.storage import retention as engine
from quantcore.storage.base import StorageError, StorageFilter, StoragePolicyError
from quantcore.storage.duckdb import DuckDBStorage
from quantcore.storage.raw import RawArchive
from quantcore.storage.retention import (
    RetentionCode,
    RetentionMode,
    RetentionOptions,
    RetentionStatus,
)

START = datetime(2026, 12, 16, 8, tzinfo=UTC)
HOUR = timedelta(hours=1)


def snapshot(offset=0, *, ttl=None, event=False, tag="retention", raw=False):
    adapter = SyntheticAdapter(observed_at=START + offset * HOUR)
    result = adapter.fetch_snapshot(SnapshotRequest(market=adapter.market_mapping, run_id=tag))
    values = result.model_dump()
    values["usage_policy"]["allowed_retention_period"] = ttl
    values["usage_policy"]["usage_policy_id"] = values["provenance"]["usage_policy_id"] = tag
    if event:
        values["usage_policy"]["retention_start"] = "SOURCE_EVENT"
        values["provenance"]["retention_started_at"] = result.snapshot.observed_at.astimezone(
            timezone(timedelta(hours=3))
        )
    if raw:
        values["response"]["raw_body"] = b'{"test": "synthetic retention"}'
    return SnapshotResult.model_validate(values)


def test_plan_execute_access_replay_and_parquet(tmp_path):
    now = [START + HOUR + timedelta(seconds=1)]
    path = tmp_path / "market.db"
    raw = RawArchive(tmp_path / "bronze", clock=lambda: now[0])
    expiring = snapshot(ttl=3 * HOUR, event=True, raw=True)
    receipt = raw.save(expiring)
    linked = expiring.model_copy(
        update={
            "response": expiring.response.model_copy(
                update={"bronze_archive_id": receipt.archive_id}
            )
        }
    )
    export = tmp_path / "controlled.parquet"
    with DuckDBStorage(path, clock=lambda: now[0]) as storage:
        assert receipt.expires_at == START + 3 * HOUR
        storage.save_snapshot(linked)
        storage.save_snapshot(snapshot(1, tag="retention-unbounded"))
        status = storage.export_parquet(export, StorageFilter(end=START + HOUR))
        assert status == 3 and storage.get_managed_export(export.name) == export
        with pytest.raises(StoragePolicyError):
            storage.export_parquet(
                tmp_path / "unmanaged" / "outside.parquet", StorageFilter(end=START + HOUR)
            )
        before = now[0]
        now[0] = START + 3 * HOUR
        historic = StorageFilter(end=START + HOUR, as_of=before)
        assert storage.list_snapshots(historic) == ()
        assert storage.read_observations(historic) == ()
        assert storage.export_parquet(tmp_path / "expired.parquet", historic) == 0
        with pytest.raises(StoragePolicyError):
            storage.get_managed_export(export.name)
        with pytest.raises(StoragePolicyError):
            raw.read(receipt.archive_id)

        plan = storage.retain(raw=raw)
        assert plan.expired_records == 5 and plan.planned_files == 2
        assert plan.deleted_records == 0 and export.exists()
        assert storage.get_storage_stats().observations == 6
        report = storage.retain(RetentionMode.EXECUTE, raw=raw)
        assert report.status == RetentionStatus.COMPLETE
        assert report.deleted_records == 5 and report.deleted_files == 2
        assert report.unlinked_file_bytes > 0 and report.measured_reclaimed_bytes is None
        assert not export.exists()
        assert storage.get_storage_stats().observations == 3
        assert not storage.has_archived_response(expiring.market.source_id, receipt.archive_id)
        assert storage.retain(RetentionMode.EXECUTE, raw=raw).deleted_records == 0
        replay = snapshot(ttl=6 * HOUR, raw=True, tag="replayed-arrival")
        with pytest.raises(StoragePolicyError):
            storage.save_snapshot(replay)
        with pytest.raises(StoragePolicyError):
            raw.save(replay)


def test_source_event_required_and_immutable_during_retry(tmp_path):
    now = START + HOUR
    original = snapshot(ttl=3 * HOUR, event=True)
    invalid = original.model_copy(
        update={"provenance": original.provenance.model_copy(update={"retention_started_at": None})}
    )
    with DuckDBStorage(tmp_path / "market.db", clock=lambda: now) as storage:
        with pytest.raises(StoragePolicyError):
            storage.save_snapshot(invalid)
        storage.save_snapshot(original)
        retry = snapshot(ttl=8 * HOUR, tag="later-delivery")
        storage.save_snapshot(retry)
        assert storage.list_snapshots()[0].expires_at == START + 3 * HOUR


def test_file_failure_and_resume_after_reopen(tmp_path, monkeypatch):
    now = [START + HOUR]
    path = tmp_path / "market.db"
    archive = RawArchive(tmp_path / "bronze", clock=lambda: now[0])
    expired = snapshot(ttl=2 * HOUR, event=True, raw=True)
    receipt = archive.save(expired)
    linked = expired.model_copy(
        update={
            "response": expired.response.model_copy(
                update={"bronze_archive_id": receipt.archive_id}
            )
        }
    )
    export = tmp_path / "export.parquet"
    interrupted = tmp_path / "bronze" / ".quantcore-raw-interrupted.tmp"
    interrupted.write_bytes(b"synthetic partial")
    with DuckDBStorage(path, clock=lambda: now[0]) as storage:
        storage.save_snapshot(linked)
        storage.export_parquet(export)
        now[0] = START + 2 * HOUR
        original_unlink = engine.unlink_managed

        def fail(*args):
            raise OSError("private payload")

        with monkeypatch.context() as patch:
            patch.setattr(archive, "retire", fail)
            patch.setattr(engine, "unlink_managed", fail)
            partial = storage.retain(RetentionMode.EXECUTE, raw=archive)
        assert engine.unlink_managed is original_unlink
        assert partial.status == RetentionStatus.PARTIAL
        assert partial.pending_operations == 2 and partial.failed_operations == 2
        assert partial.deleted_records == 5 and partial.deleted_files == 1
        assert not interrupted.exists()
        assert set(partial.error_codes) == {RetentionCode.RAW_DELETE, RetentionCode.EXPORT_DELETE}
        assert "private" not in partial.model_dump_json()
    export.unlink()
    with DuckDBStorage(path, clock=lambda: now[0]) as storage:
        recovered = storage.retain(RetentionMode.EXECUTE, raw=archive)
        assert recovered.status == RetentionStatus.COMPLETE
        assert recovered.deleted_files == 1 and recovered.missing_files == 1


def test_database_rollback_leaves_managed_copy_untouched(tmp_path, monkeypatch):
    now = [START + HOUR]
    path = tmp_path / "market.db"
    with DuckDBStorage(path, clock=lambda: now[0]) as storage:
        storage.save_snapshot(snapshot(ttl=2 * HOUR, event=True))
        export = tmp_path / "export.parquet"
        storage.export_parquet(export)
        now[0] = START + 2 * HOUR
        execute = engine._delete_records

        def fail(*args):
            execute(*args)
            raise StorageError("injected post-delete rollback")

        with monkeypatch.context() as patch:
            patch.setattr(engine, "_delete_records", fail)
            failed = storage.retain(RetentionMode.EXECUTE)
            assert failed.status == RetentionStatus.FAILED
            assert failed.error_codes == (RetentionCode.DATABASE_ROLLBACK,)
            assert storage.get_storage_stats().observations == 3 and export.exists()
        assert storage.retain(RetentionMode.EXECUTE).deleted_records == 5


def test_bounded_batches_and_readonly_plan(tmp_path):
    now = [START + 3 * HOUR]
    path = tmp_path / "market.db"
    with DuckDBStorage(path, clock=lambda: now[0]) as storage:
        for index in range(3):
            storage.save_snapshot(snapshot(index, ttl=4 * HOUR, event=True, tag=f"batch-{index}"))
    now[0] = START + 6 * HOUR
    database_bytes = path.read_bytes()
    plan_reader = DuckDBStorage(path, clock=lambda: now[0])
    plan_reader.open_existing_for_plan()
    try:
        assert plan_reader.retain().expired_records == 15
    finally:
        plan_reader.close()
    assert path.read_bytes() == database_bytes
    with DuckDBStorage(path, clock=lambda: now[0]) as storage:
        batch = RetentionOptions(batch_size=1)
        for expected in (10, 5, 0):
            report = storage.retain(RetentionMode.EXECUTE, options=batch)
            assert report.deleted_records == 5 and report.pending_operations == expected


def test_symlink_and_replaced_inode_are_not_deleted(tmp_path):
    now = [START + HOUR]
    target = tmp_path / "external"
    target.write_bytes(b"untouched")
    root = tmp_path / "exports"
    root.mkdir()
    with DuckDBStorage(
        tmp_path / "market.db", clock=lambda: now[0], managed_exports_root=root
    ) as storage:
        storage.save_snapshot(snapshot(ttl=2 * HOUR, event=True))
        exported = root / "controlled.parquet"
        storage.export_parquet(exported)
        exported.unlink()
        exported.symlink_to(target)
        now[0] = START + 2 * HOUR
        result = storage.retain(RetentionMode.EXECUTE)
        assert result.status == RetentionStatus.PARTIAL and result.deleted_files == 0
        assert result.error_codes == (RetentionCode.EXPORT_DELETE,)
        assert exported.is_symlink() and target.read_bytes() == b"untouched"
    symlink = tmp_path / "redirect"
    symlink.symlink_to(root, target_is_directory=True)
    with DuckDBStorage(
        tmp_path / "other.db", clock=lambda: now[0], managed_exports_root=symlink
    ) as storage:
        storage.save_snapshot(snapshot(1, tag="live"))
        with pytest.raises(StorageError):
            storage.export_parquet(symlink / "escaped.parquet")
    assert not (root / "escaped.parquet").exists()


def test_interrupted_export_is_recovered_before_expiry(tmp_path, monkeypatch):
    now = START + HOUR
    with DuckDBStorage(tmp_path / "market.db", clock=lambda: now) as storage:
        storage.save_snapshot(snapshot(ttl=3 * HOUR, event=True))
        target = tmp_path / "interrupted.parquet"

        def fail(path: Path, *_):
            path.write_bytes(b"partial")
            raise OSError("publish interrupted")

        with monkeypatch.context() as patch:
            patch.setattr(storage, "_write_parquet", fail)
            with pytest.raises(StorageError):
                storage.export_parquet(target)
        assert storage.retain().planned_files == 1
        completed = storage.retain(RetentionMode.EXECUTE)
        assert completed.deleted_files == 1 and completed.pending_operations == 0
        assert storage.get_storage_stats().observations == 3
        assert not target.exists()
        assert storage.export_parquet(target) == 3


def test_v3_migration_preserves_rows_and_finite_deadlines(tmp_path):
    now = [START + HOUR]
    path = tmp_path / "market.db"
    with DuckDBStorage(path, clock=lambda: now[0]) as storage:
        storage.save_snapshot(snapshot(ttl=3 * HOUR))
        before = storage.read_observations()
    with duckdb.connect(str(path)) as old:
        old.execute("""
            DROP TABLE retention_deadlines;
            DROP TABLE retention_dependencies;
            DROP TABLE retention_raw_pending;
            DROP TABLE managed_exports;
            UPDATE schema_metadata SET version = 3;
        """)
    with DuckDBStorage(path, clock=lambda: now[0]) as storage:
        assert storage.read_observations() == before
        now[0] = START + 4 * HOUR
        assert storage.retain(RetentionMode.EXECUTE).deleted_records == 5
        assert storage.get_storage_stats().deliveries == 0


def test_managed_bronze_honors_tightened_silver_deadline(tmp_path):
    now = [START + HOUR + timedelta(seconds=1)]
    raw = RawArchive(tmp_path / "bronze", clock=lambda: now[0])
    original = snapshot(tag="original-raw", raw=True)
    receipt = raw.save(original)
    linked = original.model_copy(
        update={
            "response": original.response.model_copy(
                update={"bronze_archive_id": receipt.archive_id}
            )
        }
    )
    with DuckDBStorage(tmp_path / "market.db", clock=lambda: now[0]) as storage:
        with pytest.raises(StoragePolicyError):
            storage.read_raw(raw, receipt.archive_id)
        storage.save_snapshot(linked)
        assert storage.read_raw(raw, receipt.archive_id)[1] == original.response.raw_body

        other = snapshot(1, tag="shared-raw", raw=True)
        assert raw.save(other).archive_id == receipt.archive_id
        storage.save_snapshot(
            other.model_copy(
                update={
                    "response": other.response.model_copy(
                        update={"bronze_archive_id": receipt.archive_id}
                    )
                }
            )
        )
        tighter = snapshot(ttl=2 * HOUR, event=True, tag="tightened")
        storage.save_snapshot(tighter)
        assert storage.read_raw(raw, receipt.archive_id)[0].expires_at == START + 2 * HOUR
        now[0] = START + 2 * HOUR
        assert storage.read_observations(StorageFilter(end=START + HOUR)) == ()
        # The standalone file view cannot see the policy tightened by Silver.
        assert raw.read(receipt.archive_id)[0].expires_at is None
        with pytest.raises(StoragePolicyError):
            storage.read_raw(raw, receipt.archive_id)

        cleanup = storage.retain(RetentionMode.EXECUTE, raw=raw)
        assert cleanup.deleted_files == 1
        assert cleanup.status == RetentionStatus.COMPLETE
        assert len(storage.read_observations()) == 3
