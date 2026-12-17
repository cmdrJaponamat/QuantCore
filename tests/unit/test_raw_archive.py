from datetime import UTC, datetime, timedelta
from hashlib import sha256
from pathlib import Path

import pytest

from quantcore.adapters.base import SnapshotRequest, SnapshotResult
from quantcore.adapters.synthetic import SyntheticAdapter
from quantcore.storage.base import StorageError, StoragePolicyError
from quantcore.storage.raw import RawArchive

ORIGIN = datetime(2026, 12, 16, 8, tzinfo=UTC)


def _with_raw(
    body: bytes = b'{"rows":[[42,123]]}', *, received_offset: int = 0, ttl: int = 4
) -> SnapshotResult:
    adapter = SyntheticAdapter(observed_at=ORIGIN + timedelta(hours=received_offset))
    result = adapter.fetch_snapshot(SnapshotRequest(market=adapter.market_mapping))
    data = result.model_dump()
    data["response"]["raw_body"] = body
    data["response"]["raw_checksum"] = data["provenance"]["raw_checksum"] = sha256(body).hexdigest()
    data["usage_policy"]["allowed_retention_period"] = timedelta(hours=ttl)
    return SnapshotResult.model_validate(data)


def test_archive_roundtrip_and_identical_copy_retains_expiry(tmp_path: Path) -> None:
    now = [ORIGIN + timedelta(hours=2)]
    archive = RawArchive(tmp_path / "bronze", clock=lambda: now[0])
    received = _with_raw()
    receipt = archive.save(received)
    assert receipt.expires_at == received.response.received_at + timedelta(hours=4)
    assert receipt.response_id == received.response.response_id
    assert receipt.sha256 == sha256(received.response.raw_body).hexdigest()
    assert archive.read(receipt.archive_id) == (receipt, received.response.raw_body)
    assert archive.save(_with_raw(received_offset=1)) == receipt
    assert len(list((tmp_path / "bronze").iterdir())) == 1
    now[0] = ORIGIN + timedelta(hours=5)
    with pytest.raises(StoragePolicyError):
        archive.read(receipt.archive_id)
    with pytest.raises(StoragePolicyError):
        archive.save(_with_raw(received_offset=2))


@pytest.mark.parametrize(
    "body",
    [
        b'{"Authorization":"Bearer secret"}',
        b'{"nested":[{"cookies":"abcdef"}]}',
        b'{"price":"Bearer secret"}',
        b"not-json",
    ],
)
def test_invalid_or_sensitive_raw_body_is_never_written(tmp_path: Path, body: bytes) -> None:
    root = tmp_path / "bronze"
    archive = RawArchive(root, clock=lambda: ORIGIN + timedelta(minutes=5))
    with pytest.raises(StorageError):
        archive.save(_with_raw(body))
    assert not root.exists()


def test_raw_requires_archive_permission(tmp_path: Path) -> None:
    root = tmp_path / "bronze"
    archive = RawArchive(root, clock=lambda: ORIGIN + timedelta(minutes=5))
    data = _with_raw().model_dump()
    data["usage_policy"]["historical_archive_allowed"] = "UNKNOWN"
    with pytest.raises(StoragePolicyError):
        archive.save(SnapshotResult.model_validate(data))
    assert not root.exists()


def test_archive_atomic_failure_cleanup_and_retry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "bronze"
    archive = RawArchive(root, clock=lambda: ORIGIN + timedelta(minutes=5))
    initial = archive.save(_with_raw())
    second = _with_raw(b'{"rows":[]}')
    with monkeypatch.context() as patch:

        def fail(*args):
            raise OSError("injected replace failure")

        patch.setattr(Path, "replace", fail)
        with pytest.raises(StorageError):
            archive.save(second)
    assert list(root.iterdir()) == [root / f"{initial.archive_id}.json.gz"]
    assert archive.read(initial.archive_id)[0] == initial
    interrupted = root / ".quantcore-raw-uncommitted.tmp"
    interrupted.write_bytes(b"partial")
    assert archive.cleanup_pending() == 1
    assert not interrupted.exists()
    assert archive.save(second).archive_id != initial.archive_id


def test_archive_blocks_path_traversal_and_symlinks(tmp_path: Path) -> None:
    root = tmp_path / "bronze"
    archive = RawArchive(root, clock=lambda: ORIGIN + timedelta(minutes=5))
    with pytest.raises(StorageError):
        archive.read("../outside")
    receipt = archive.save(_with_raw())
    target = root / f"{receipt.archive_id}.json.gz"
    outside = tmp_path / "outside.gz"
    outside.write_bytes(b"external")
    target.unlink()
    target.symlink_to(outside)
    with pytest.raises(StorageError):
        archive.save(_with_raw())
    with pytest.raises(StorageError):
        archive.read(receipt.archive_id)
    assert outside.read_bytes() == b"external"


def test_archive_rejects_oversized_envelope_before_parsing(tmp_path, monkeypatch):
    from quantcore.storage import raw

    root = tmp_path / "bronze"
    archive = RawArchive(root, clock=lambda: ORIGIN + timedelta(minutes=5))
    receipt = archive.save(_with_raw(b'{"rows":"' + b"x" * 2048 + b'"}'))

    def reject_parse(*args, **kwargs):
        pytest.fail("payload over the configured budget reached the parser")

    original_read = raw.gzip.GzipFile.read
    read_sizes = []

    def track_read(file, size=-1):
        read_sizes.append(size)
        return original_read(file, size)

    archive = RawArchive(
        root, clock=lambda: ORIGIN + timedelta(minutes=5), max_uncompressed_bytes=1024
    )
    monkeypatch.setattr(raw.gzip.GzipFile, "read", track_read)
    monkeypatch.setattr(raw._RawEnvelope, "model_validate_json", reject_parse)
    with pytest.raises(StorageError):
        archive.read(receipt.archive_id)

    assert read_sizes == [1025]


def test_archive_refuses_to_write_an_envelope_it_cannot_read(tmp_path):
    root = tmp_path / "bronze"
    archive = RawArchive(
        root, clock=lambda: ORIGIN + timedelta(minutes=5), max_uncompressed_bytes=256
    )
    with pytest.raises(StorageError, match="лимит"):
        archive.save(_with_raw())
    assert not list(root.glob("*.json.gz"))
