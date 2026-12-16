from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import duckdb
import pytest

from quantcore.adapters.base import SnapshotRequest, SnapshotResult
from quantcore.adapters.synthetic import SyntheticAdapter, SyntheticScenario
from quantcore.core.enums import DataPermission, SnapshotStatus
from quantcore.core.models import SnapshotIdentity
from quantcore.storage.base import (
    SaveStatus,
    StorageConflictError,
    StorageError,
    StorageFilter,
    StoragePolicyError,
    StoragePrecisionError,
)
from quantcore.storage.duckdb import DuckDBStorage
from quantcore.storage.policy import ConditionEvidence, StoragePermission

ORIGIN = datetime(2026, 12, 16, 8, tzinfo=UTC)
NOW = ORIGIN + timedelta(hours=5)


def sample(
    *,
    observed: datetime = ORIGIN,
    scenario: SyntheticScenario = SyntheticScenario.FULL,
    request_id: str = "fixture",
) -> SnapshotResult:
    adapter = SyntheticAdapter(observed_at=observed, scenario=scenario)
    return adapter.fetch_snapshot(SnapshotRequest(market=adapter.market_mapping, run_id=request_id))


@pytest.fixture
def storage(tmp_path: Path):
    with DuckDBStorage(tmp_path / "market.duckdb", clock=lambda: NOW) as instance:
        yield instance


def revised(result: SnapshotResult, *, price: Decimal, response_suffix: str) -> SnapshotResult:
    data = result.model_dump()
    data["response"]["response_id"] += response_suffix
    data["provenance"]["response_id"] = data["response"]["response_id"]
    data["provenance"]["provenance_id"] += response_suffix
    data["snapshot"]["provenance_id"] = data["provenance"]["provenance_id"]
    for row in data["observations"]:
        row["provenance_id"] = data["provenance"]["provenance_id"]
    data["observations"][0]["minimum_offer_price"] = price
    return SnapshotResult.model_validate(data)


def test_initialize_read_reopen(storage: DuckDBStorage, tmp_path: Path) -> None:
    storage.initialize()
    result = sample()
    outcome = storage.save_snapshot(result)
    assert outcome.status == SaveStatus.SAVED and outcome.observations_written == 3
    assert outcome.new_revisions == 0
    snapshots = storage.list_snapshots()
    assert len(snapshots) == 1
    assert snapshots[0].catalog == result.catalog
    assert snapshots[0].response == result.response
    assert snapshots[0].provenance == result.provenance
    assert snapshots[0].usage_policy == result.usage_policy
    assert snapshots[0].snapshot.observed_at == ORIGIN
    assert snapshots[0].snapshot.published_at is None
    assert snapshots[0].response.received_at == ORIGIN + timedelta(seconds=1)
    assert snapshots[0].available_at == snapshots[0].ingested_at == NOW
    offers = storage.read_observations()
    assert len(offers) == 3
    assert (
        len({offer.instrument_variant_id for offer in offers if offer.instrument_variant_id}) == 2
    )
    assert offers[0].active_listings_count is None
    storage.close()
    with DuckDBStorage(tmp_path / "market.duckdb", clock=lambda: NOW) as reopened:
        assert reopened.get_snapshot(result.market.source_id, outcome.snapshot_id) == snapshots[0]
        assert reopened.read_observations() == offers


def test_repeated_delivery_new_hour_and_revision(storage: DuckDBStorage) -> None:
    original = sample()
    first = storage.save_snapshot(original)
    assert storage.save_snapshot(original).duplicates == 3
    duplicate = storage.save_snapshot(sample(request_id="other-delivery"))
    assert duplicate.status == SaveStatus.DUPLICATE and duplicate.revision == first.revision
    changed = revised(original, price=Decimal("91"), response_suffix="-changed")
    update = storage.save_snapshot(changed)
    assert update.revision == 2 and update.new_revisions == 1
    assert storage.save_snapshot(changed).revision == 2
    assert storage.save_snapshot(sample(request_id="out-of-order")).revision == 1
    assert storage.save_snapshot(sample(observed=ORIGIN + timedelta(hours=1))).revision == 1
    assert storage.get_storage_stats().snapshots == 2
    assert storage.get_storage_stats().revisions == 3
    assert storage.get_storage_stats().observations == 9
    assert len(storage.read_observations()) == 6
    archived = storage.get_snapshot(original.market.source_id, first.snapshot_id, revision=1)
    assert archived and archived.snapshot.revision == 1


def test_empty_partial_and_no_update(storage: DuckDBStorage) -> None:
    full = sample()
    saved = storage.save_snapshot(full)
    partial = storage.save_snapshot(
        sample(scenario=SyntheticScenario.PARTIAL, request_id="partial")
    )
    assert partial.revision == 2 and partial.observations_written == 1
    assert storage.list_snapshots()[0].snapshot.revision == 1
    assert len(storage.read_observations()) == 3

    empty = sample(observed=ORIGIN + timedelta(hours=1), scenario=SyntheticScenario.EMPTY)
    assert storage.save_snapshot(empty).observations_written == 0
    assert storage.list_snapshots()[1].status == SnapshotStatus.EMPTY
    adapter = SyntheticAdapter(observed_at=ORIGIN)
    no_update = adapter.fetch_snapshot(
        SnapshotRequest(
            market=adapter.market_mapping,
            run_id="no-update",
            known_snapshot=SnapshotIdentity(snapshot_id=saved.snapshot_id, revision=saved.revision),
        )
    )
    assert storage.save_snapshot(no_update).status == SaveStatus.NO_UPDATE
    assert storage.save_snapshot(no_update).status == SaveStatus.NO_UPDATE
    assert storage.get_storage_stats().snapshots == 2
    assert storage.get_storage_stats().deliveries == 4


def test_partial_is_visible_as_of_until_full_is_available(tmp_path: Path) -> None:
    now = [NOW]
    with DuckDBStorage(tmp_path / "as-of.duckdb", clock=lambda: now[0]) as storage:
        partial = sample(scenario=SyntheticScenario.PARTIAL, request_id="partial")
        original = sample()
        storage.save_snapshot(partial)
        now[0] += timedelta(minutes=5)
        storage.save_snapshot(original)
        now[0] += timedelta(minutes=5)
        storage.save_snapshot(revised(original, price=Decimal("91"), response_suffix="-revision"))
        before = storage.read_observations(StorageFilter(as_of=NOW - timedelta(seconds=1)))
        first = storage.read_observations(StorageFilter(as_of=NOW))
        second = storage.read_observations(StorageFilter(as_of=NOW + timedelta(minutes=5)))
        third = storage.read_observations(
            StorageFilter(
                as_of=now[0].astimezone(timezone(timedelta(hours=3))),
            )
        )
        assert before == ()
        assert len(first) == 1 and first[0].snapshot_revision == 1
        assert len(second) == 3 and second[0].minimum_offer_price == Decimal("12")
        assert len(third) == 3 and third[0].minimum_offer_price == Decimal("91")


def test_different_sources_and_delivery_collision(storage: DuckDBStorage) -> None:
    first = sample()
    data = first.model_dump()
    data["market"]["source_id"] = "other-synthetic"
    data["snapshot"]["source_id"] = "other-synthetic"
    data["provenance"]["source_id"] = "other-synthetic"
    data["usage_policy"]["source_id"] = "other-synthetic"
    data["catalog"] = None
    for offer in data["observations"]:
        offer["source_id"] = "other-synthetic"
    second = SnapshotResult.model_validate(data)
    storage.save_snapshot(first)
    storage.save_snapshot(second)
    assert storage.get_storage_stats().snapshots == 2
    assert len(storage.read_observations(StorageFilter(source_id="other-synthetic"))) == 3
    data["observations"][0]["minimum_offer_price"] = Decimal("16")
    with pytest.raises(StorageConflictError):
        storage.save_snapshot(SnapshotResult.model_validate(data))
    assert storage.get_storage_stats().observations == 6


def test_transaction_rolls_back_after_snapshot_insert(
    storage: DuckDBStorage, monkeypatch: pytest.MonkeyPatch
) -> None:
    storage.save_snapshot(sample())
    later = sample(observed=ORIGIN + timedelta(hours=1))

    def fail(*args):
        raise duckdb.InvalidInputException("injected")

    with monkeypatch.context() as patch:
        patch.setattr(storage, "_insert_observations", fail)
        with pytest.raises(StorageError):
            storage.save_snapshot(later)
    assert storage.get_storage_stats().deliveries == 1
    assert storage.get_storage_stats().snapshots == 1
    assert storage.get_storage_stats().observations == 3
    assert storage.save_snapshot(later).observations_written == 3


def test_exact_decimal_null_zero_and_filtered_parquet(
    storage: DuckDBStorage, tmp_path: Path
) -> None:
    exact = Decimal("12345678901234567890.123456789012345678")
    original = sample()
    data = original.model_dump()
    data["observations"][0]["minimum_offer_price"] = exact
    data["observations"][0]["listed_quantity"] = Decimal(0)
    data["observations"][0]["active_listings_count"] = None
    original = SnapshotResult.model_validate(data)
    storage.save_snapshot(original)
    instrument = original.observations[0].instrument_id
    selection = StorageFilter(
        source_id=original.market.source_id,
        market_segment_id=original.market.market_segment_id,
        instrument_id=instrument,
        start=ORIGIN,
        end=ORIGIN + timedelta(seconds=1),
    )
    (row,) = storage.read_observations(selection)
    assert row.minimum_offer_price == exact
    assert row.listed_quantity == 0 and row.active_listings_count is None
    output = tmp_path / "quote's snapshot.parquet"
    assert storage.export_parquet(output, selection) == 1
    with duckdb.connect() as database:
        database.execute("SET TimeZone = 'UTC'")
        rows = database.execute(
            """
            SELECT minimum_offer_price, listed_quantity, active_listings_count,
                   typeof(minimum_offer_price), CAST(observed_at AS VARCHAR),
                   json_extract_string(provenance_json, '$.run_id'), policy_id
            FROM read_parquet(?)
        """,
            [str(output)],
        ).fetchall()
    assert rows == [
        (
            exact,
            Decimal(0),
            None,
            "DECIMAL(38,18)",
            "2026-12-16 08:00:00+00",
            "fixture",
            "synthetic-policy-1",
        )
    ]


@pytest.mark.parametrize("price", ["100000000000000000000", "0.0000000000000000001", "1E+40"])
def test_precision_loss_is_rejected_before_writing(storage: DuckDBStorage, price: str) -> None:
    with pytest.raises(StoragePrecisionError):
        storage.save_snapshot(revised(sample(), price=Decimal(price), response_suffix="-precision"))
    assert storage.get_storage_stats().deliveries == 0
    assert storage.get_storage_stats().snapshots == 0


@pytest.mark.parametrize("permission", [DataPermission.UNKNOWN, DataPermission.PROHIBITED])
def test_storage_policy_denies_unknown_or_prohibited(
    storage: DuckDBStorage, permission: DataPermission
) -> None:
    data = sample().model_dump()
    data["usage_policy"]["normalized_storage_allowed"] = permission
    with pytest.raises(StoragePolicyError):
        storage.save_snapshot(SnapshotResult.model_validate(data))
    assert storage.get_storage_stats().deliveries == 0


def test_conditional_requires_scoped_evidence(storage: DuckDBStorage) -> None:
    data = sample().model_dump()
    data["usage_policy"]["normalized_storage_allowed"] = DataPermission.CONDITIONAL
    result = SnapshotResult.model_validate(data)
    with pytest.raises(StoragePolicyError):
        storage.save_snapshot(result)
    policy = result.usage_policy
    proof = ConditionEvidence(
        source_id=policy.source_id,
        usage_policy_id=policy.usage_policy_id,
        policy_version=policy.policy_version,
        dataset_scope=policy.dataset_scope,
        permission=StoragePermission.NORMALIZED,
        evidence_reference="confirmed-fixture",
        verified_at=NOW,
        expires_at=NOW + timedelta(hours=1),
    )
    with pytest.raises(StoragePolicyError):
        storage.save_snapshot(
            result, evidence=(proof.model_copy(update={"source_id": "different"}),)
        )
    assert storage.save_snapshot(result, evidence=(proof,)).observations_written == 3
    assert storage.list_snapshots()[0].expires_at == proof.expires_at


def test_expiry_remains_on_repeat_and_export(storage: DuckDBStorage, tmp_path: Path) -> None:
    data = sample().model_dump()
    data["usage_policy"]["allowed_retention_period"] = timedelta(hours=10)
    stored = SnapshotResult.model_validate(data)
    storage.save_snapshot(stored)

    other = sample(request_id="late-copy").model_dump()
    other["usage_policy"] = data["usage_policy"]
    received = ORIGIN + timedelta(hours=1)
    other["response"]["received_at"] = other["provenance"]["received_at"] = received
    for row in other["observations"]:
        row["received_at"] = received
    assert (
        storage.save_snapshot(SnapshotResult.model_validate(other)).status == SaveStatus.DUPLICATE
    )
    expiry = stored.response.received_at + timedelta(hours=10)
    assert storage.list_snapshots()[0].expires_at == expiry
    output = tmp_path / "expiring.parquet"
    assert storage.export_parquet(output) == 3
    with duckdb.connect() as database:
        database.execute("SET TimeZone = 'UTC'")
        saved = database.execute(
            "SELECT CAST(min(expires_at) AS VARCHAR) FROM read_parquet(?)", [str(output)]
        ).fetchone()
    assert saved == ("2026-12-16 18:00:01+00",)


def test_export_policy_denial_leaves_no_file(storage: DuckDBStorage, tmp_path: Path) -> None:
    data = sample().model_dump()
    data["usage_policy"]["export_allowed"] = DataPermission.UNKNOWN
    storage.save_snapshot(SnapshotResult.model_validate(data))
    target = tmp_path / "denied.parquet"
    with pytest.raises(StoragePolicyError):
        storage.export_parquet(target)
    assert not target.exists()


def test_reingestion_tightens_expiry_and_expired_data_is_hidden(tmp_path: Path) -> None:
    now = [NOW]
    with DuckDBStorage(tmp_path / "deadline.duckdb", clock=lambda: now[0]) as storage:
        original = sample()
        storage.save_snapshot(original)
        retry = sample(request_id="shorter-policy").model_dump()
        retry["usage_policy"]["usage_policy_id"] = "policy-with-shorter-ttl"
        retry["provenance"]["usage_policy_id"] = "policy-with-shorter-ttl"
        retry["usage_policy"]["allowed_retention_period"] = timedelta(hours=6)
        assert (
            storage.save_snapshot(SnapshotResult.model_validate(retry)).status
            == SaveStatus.DUPLICATE
        )
        assert storage.list_snapshots()[0].expires_at == ORIGIN + timedelta(hours=6, seconds=1)
        now[0] = ORIGIN + timedelta(hours=7)
        assert storage.read_observations() == ()
        assert storage.export_parquet(tmp_path / "expired.parquet") == 0
        assert not (tmp_path / "expired.parquet").exists()
        with pytest.raises(StoragePolicyError):
            storage.save_snapshot(
                revised(original, price=Decimal(13), response_suffix="-after-ttl")
            )


def test_silver_does_not_keep_raw_even_with_permission(storage: DuckDBStorage) -> None:
    data = sample().model_dump()
    data["response"]["raw_body"] = b'{"value":"synthetic"}'
    data["response"]["raw_checksum"] = data["provenance"]["raw_checksum"] = "sample-hash"
    storage.save_snapshot(SnapshotResult.model_validate(data))
    (stored,) = storage.list_snapshots()
    assert stored.response.raw_body is stored.response.raw_checksum is None
    assert stored.provenance.raw_checksum is None


def test_unsupported_schema_is_rejected(tmp_path: Path) -> None:
    path = tmp_path / "future.duckdb"
    with duckdb.connect(str(path)) as database:
        database.execute("CREATE TABLE schema_metadata (singleton BOOLEAN, version INTEGER)")
        database.execute("INSERT INTO schema_metadata VALUES (TRUE, 99)")
    store = DuckDBStorage(path)
    with pytest.raises(StorageError, match="Версия"):
        store.initialize()
    with duckdb.connect(str(path)) as database:
        assert database.execute("SELECT version FROM schema_metadata").fetchone() == (99,)


def test_export_honors_stricter_policy_on_repeated_delivery(
    storage: DuckDBStorage, tmp_path: Path
) -> None:
    storage.save_snapshot(sample())
    data = sample(request_id="rights-change").model_dump()
    data["usage_policy"]["usage_policy_id"] = "stricter"
    data["usage_policy"]["export_allowed"] = DataPermission.PROHIBITED
    data["provenance"]["usage_policy_id"] = "stricter"
    assert storage.save_snapshot(SnapshotResult.model_validate(data)).status == SaveStatus.DUPLICATE
    with pytest.raises(StoragePolicyError):
        storage.export_parquet(tmp_path / "forbidden.parquet")
