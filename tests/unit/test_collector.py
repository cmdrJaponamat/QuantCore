from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import duckdb
import httpx
import pytest

from quantcore.adapters.base import SnapshotRequest, SnapshotResult
from quantcore.adapters.synthetic import SyntheticAdapter, SyntheticScenario
from quantcore.adapters.umbral import UmbralMarketAdapter, UmbralSettings
from quantcore.collector.collector import Collector
from quantcore.collector.errors import ErrorCategory
from quantcore.collector.models import (
    CollectionMode,
    CollectionRequest,
    CollectionRun,
    CollectionStatus,
    RawStatus,
)
from quantcore.core.enums import DataPermission, Operation, SnapshotStatus
from quantcore.core.errors import (
    AuthenticationError,
    ConfigurationError,
    InvalidResponseError,
    RateLimitError,
    SchemaMismatchError,
    SourceUnavailableError,
    UnsupportedOperationError,
)
from quantcore.storage.base import SaveStatus, StorageFilter
from quantcore.storage.duckdb import DuckDBStorage
from quantcore.storage.policy import ConditionEvidence, StoragePermission
from quantcore.storage.raw import RawArchive

ORIGIN = datetime(2026, 12, 16, 8, tzinfo=UTC)
NOW = ORIGIN + timedelta(hours=5)


def _clock() -> datetime:
    return NOW


def _request(adapter, *, persist: bool = True, known=None, archive_raw: bool = False):
    return CollectionRequest(
        mode=CollectionMode.PERSIST if persist else CollectionMode.DRY_RUN,
        snapshot_request=SnapshotRequest(market=adapter.market_mapping, known_snapshot=known),
        archive_raw=archive_raw,
    )


class FixtureAdapter(SyntheticAdapter):
    def __init__(
        self,
        transform: Callable[[SnapshotResult], SnapshotResult],
        **kwargs,
    ) -> None:
        super().__init__(observed_at=ORIGIN, **kwargs)
        self._transform = transform

    def fetch_snapshot(self, request: SnapshotRequest) -> SnapshotResult:
        return self._transform(super().fetch_snapshot(request))


def _with_raw(result: SnapshotResult) -> SnapshotResult:
    return result.model_copy(
        update={"response": result.response.model_copy(update={"raw_body": b'{"rows":[[42,123]]}'})}
    )


def _with_policy(result: SnapshotResult, **fields) -> SnapshotResult:
    return result.model_copy(
        update={
            "usage_policy": result.usage_policy.model_copy(update=fields),
        }
    )


def test_end_to_end_replay_revision_as_of_and_reopen(tmp_path: Path) -> None:
    path = tmp_path / "market.duckdb"
    now = [NOW]
    adapter = SyntheticAdapter(observed_at=ORIGIN)

    def revise(result: SnapshotResult) -> SnapshotResult:
        first, *rest = result.observations
        return result.model_copy(
            update={
                "observations": (
                    first.model_copy(update={"minimum_offer_price": Decimal("99.125")}),
                    *rest,
                ),
            }
        )

    with DuckDBStorage(path, clock=lambda: now[0]) as storage:
        collector = Collector(adapter, storage=storage, clock=lambda: now[0])
        first_run = collector.collect(_request(adapter))
        assert first_run.status == CollectionStatus.SUCCESS
        assert (
            first_run.records_received
            == first_run.records_validated
            == first_run.records_saved
            == 3
        )
        assert (
            first_run.records_rejected == first_run.duplicate_count == first_run.revision_count == 0
        )
        assert first_run.started_at == first_run.finished_at == NOW
        assert first_run.duration == timedelta(0)
        assert CollectionRun.model_validate_json(first_run.model_dump_json()) == first_run

        now[0] += timedelta(minutes=1)
        repeated = collector.collect(_request(adapter))
        assert repeated.run_id != first_run.run_id
        assert repeated.snapshot_id == first_run.snapshot_id
        assert repeated.source_response_id != first_run.source_response_id
        assert repeated.save_status == SaveStatus.DUPLICATE
        assert repeated.records_saved == 0 and repeated.duplicate_count == 3
        assert collector.list_runs() == (first_run, repeated)
        assert collector.last_run == repeated

        now[0] += timedelta(minutes=1)
        later = SyntheticAdapter(observed_at=ORIGIN + timedelta(hours=1))
        later_run = Collector(later, storage=storage, clock=lambda: now[0]).collect(_request(later))
        assert later_run.snapshot_id != first_run.snapshot_id
        assert later_run.records_saved == 3

        now[0] += timedelta(minutes=1)
        changed = FixtureAdapter(revise)
        revised = Collector(changed, storage=storage, clock=lambda: now[0]).collect(
            _request(changed)
        )
        assert revised.snapshot_id == first_run.snapshot_id and revised.revision == 2
        assert revised.revision_count == 1 and revised.records_saved == 3

        interval = {"start": ORIGIN, "end": ORIGIN + timedelta(minutes=1)}
        before = storage.read_observations(StorageFilter(as_of=NOW, **interval))
        after = storage.read_observations(StorageFilter(as_of=now[0], **interval))
        assert len(before) == len(after) == 3
        assert before[0].minimum_offer_price == Decimal("12")
        assert after[0].minimum_offer_price == Decimal("99.125")
        assert [row.minimum_offer_price for row in before] == [
            row.minimum_offer_price
            for row in storage.read_observations(
                StorageFilter(
                    start=ORIGIN + timedelta(hours=1),
                )
            )
        ]
        stats = storage.get_storage_stats()
        assert (stats.snapshots, stats.revisions, stats.observations, stats.deliveries) == (
            2,
            3,
            9,
            4,
        )

    with DuckDBStorage(path, clock=lambda: now[0]) as reopened:
        assert reopened.get_storage_stats().observations == 9
        stored = reopened.get_snapshot(adapter.source.source_id, revised.snapshot_id, revision=2)
        assert stored is not None
        assert stored.provenance.run_id == revised.run_id
        assert len(reopened.read_observations()) == 6


@pytest.mark.parametrize(
    ("scenario", "status", "count", "snapshot_status"),
    [
        (SyntheticScenario.FULL, CollectionStatus.SUCCESS, 3, SnapshotStatus.NEW),
        (SyntheticScenario.EMPTY, CollectionStatus.EMPTY, 0, SnapshotStatus.EMPTY),
        (SyntheticScenario.PARTIAL, CollectionStatus.PARTIAL, 1, SnapshotStatus.PARTIAL),
    ],
)
def test_modes_and_snapshot_status(
    tmp_path: Path,
    scenario: SyntheticScenario,
    status: CollectionStatus,
    count: int,
    snapshot_status: SnapshotStatus,
) -> None:
    path = tmp_path / "market.duckdb"
    raw_root = tmp_path / "bronze"
    adapter = SyntheticAdapter(observed_at=ORIGIN, scenario=scenario)
    storage = DuckDBStorage(path, clock=_clock)
    collector = Collector(adapter, storage=storage, raw_archive=RawArchive(raw_root), clock=_clock)

    dry = collector.collect(_request(adapter, persist=False, archive_raw=True))
    assert dry.status == status and dry.snapshot_status == snapshot_status
    assert dry.records_received == dry.records_validated == count
    assert dry.records_saved is None and dry.save_status is None and dry.duplicate_count is None
    assert dry.raw_status == RawStatus.SKIPPED
    assert not list(tmp_path.iterdir())

    try:
        persisted = collector.collect(_request(adapter))
        assert persisted.status == status and persisted.records_saved == count
        assert persisted.save_status == SaveStatus.SAVED
        assert storage.get_storage_stats().observations == count
        assert len(storage.list_snapshots()) == 1
        assert not raw_root.exists()
    finally:
        storage.close()


def test_no_update_distinct_from_empty(tmp_path: Path) -> None:
    adapter = SyntheticAdapter(observed_at=ORIGIN)
    with DuckDBStorage(tmp_path / "market.duckdb", clock=_clock) as storage:
        collector = Collector(adapter, storage=storage, clock=_clock)
        collector.collect(_request(adapter))
        known = storage.list_snapshots()[0].snapshot
        no_update = collector.collect(_request(adapter, known=known))
        assert no_update.status == CollectionStatus.NO_UPDATE
        assert no_update.save_status == SaveStatus.NO_UPDATE
        assert no_update.snapshot_id == known.snapshot_id
        assert no_update.records_validated == no_update.records_saved == 0
        assert storage.get_storage_stats().snapshots == 1
        assert storage.get_storage_stats().deliveries == 2


@pytest.mark.parametrize(
    ("error_type", "category", "retryable"),
    [
        (SourceUnavailableError, ErrorCategory.SOURCE_UNAVAILABLE, True),
        (RateLimitError, ErrorCategory.RATE_LIMIT, True),
        (AuthenticationError, ErrorCategory.AUTHENTICATION, False),
        (InvalidResponseError, ErrorCategory.INVALID_RESPONSE, False),
        (SchemaMismatchError, ErrorCategory.SCHEMA_MISMATCH, False),
        (UnsupportedOperationError, ErrorCategory.UNSUPPORTED_OPERATION, False),
        (ConfigurationError, ErrorCategory.CONFIGURATION, False),
    ],
)
def test_adapter_errors_are_safe_typed_reports(error_type, category, retryable, caplog) -> None:
    def failure(_: SnapshotResult) -> SnapshotResult:
        fields = {"source_id": "untrusted-token", "operation": Operation.FETCH_SNAPSHOT}
        if error_type is RateLimitError:
            fields.update(http_status=429, retry_after=timedelta(seconds=30))
        raise error_type(**fields)

    adapter = FixtureAdapter(failure)
    caplog.set_level("INFO", logger="quantcore.collector.collector")
    run = Collector(adapter, clock=_clock).collect(_request(adapter, persist=False))
    assert run.status == CollectionStatus.FAILED
    assert run.error_category == category and run.retryable is retryable
    assert run.records_received is None and run.source_response_id is None
    assert "untrusted-token" not in run.model_dump_json() + caplog.text
    if error_type is RateLimitError:
        assert run.retry_after == timedelta(seconds=30)
        assert run.http_status == 429


def test_inconsistent_counters_report_validation_without_writes(tmp_path: Path) -> None:
    adapter = FixtureAdapter(
        lambda result: result.model_copy(
            update={
                "response": result.response.model_copy(update={"records_received": 2}),
            }
        )
    )
    target = tmp_path / "never-created.duckdb"
    run = Collector(adapter, storage=DuckDBStorage(target), clock=_clock).collect(_request(adapter))
    assert run.status == CollectionStatus.FAILED and run.error_category == ErrorCategory.VALIDATION
    assert not target.exists()


@pytest.mark.parametrize("permission", [DataPermission.UNKNOWN, DataPermission.PROHIBITED])
def test_persist_is_blocked_without_archive_permission(tmp_path: Path, permission) -> None:
    adapter = FixtureAdapter(
        lambda result: _with_policy(result, historical_archive_allowed=permission)
    )
    path = tmp_path / "market.duckdb"
    with_raw = RawArchive(tmp_path / "bronze")
    collector = Collector(adapter, storage=DuckDBStorage(path), raw_archive=with_raw, clock=_clock)
    run = collector.collect(_request(adapter, archive_raw=True))
    assert run.status == CollectionStatus.POLICY_BLOCKED
    assert run.snapshot_status == SnapshotStatus.NEW
    assert run.records_validated == 3 and run.records_saved is None
    assert run.collection_mode == CollectionMode.PERSIST
    assert not list(tmp_path.iterdir())


def test_conditional_permission_with_attestation(tmp_path: Path) -> None:
    adapter = FixtureAdapter(
        lambda result: _with_policy(
            result,
            normalized_storage_allowed=DataPermission.CONDITIONAL,
        )
    )
    path = tmp_path / "market.duckdb"
    storage = DuckDBStorage(path, clock=_clock)
    collector = Collector(adapter, storage=storage, clock=_clock)
    assert collector.collect(_request(adapter)).status == CollectionStatus.POLICY_BLOCKED
    assert not path.exists()
    policy = adapter.usage_policy
    approval = ConditionEvidence(
        source_id=policy.source_id,
        usage_policy_id=policy.usage_policy_id,
        policy_version=policy.policy_version,
        dataset_scope=policy.dataset_scope,
        permission=StoragePermission.NORMALIZED,
        evidence_reference="confirmed-test-condition",
        verified_at=NOW,
    )
    try:
        assert collector.collect(_request(adapter), evidence=(approval,)).records_saved == 3
    finally:
        storage.close()


def test_expiring_policy_cannot_start_persist_mode(tmp_path: Path) -> None:
    adapter = FixtureAdapter(
        lambda result: _with_policy(
            _with_raw(result),
            allowed_retention_period=timedelta(days=10),
        )
    )
    path = tmp_path / "market.duckdb"
    collector = Collector(
        adapter,
        storage=DuckDBStorage(path),
        raw_archive=RawArchive(tmp_path / "bronze"),
        clock=_clock,
    )
    result = collector.collect(_request(adapter, archive_raw=True))
    assert result.status == CollectionStatus.POLICY_BLOCKED
    assert not list(tmp_path.iterdir())


def test_raw_error_keeps_silver_untouched(tmp_path: Path) -> None:
    adapter = FixtureAdapter(
        lambda result: result.model_copy(
            update={
                "response": result.response.model_copy(
                    update={"raw_body": b'{"Authorization":"secret"}'}
                ),
            }
        )
    )
    collector = Collector(
        adapter,
        storage=DuckDBStorage(tmp_path / "market.duckdb"),
        raw_archive=RawArchive(tmp_path / "bronze", clock=_clock),
        clock=_clock,
    )
    result = collector.collect(_request(adapter, archive_raw=True))
    assert result.status == CollectionStatus.POLICY_BLOCKED
    assert result.bronze_archive_id is None and result.records_saved is None
    assert not list(tmp_path.iterdir())


def test_i_o_error_in_raw_archive_does_not_save_silver(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fail(*args):
        raise OSError("private path")

    adapter = FixtureAdapter(_with_raw)
    archive = RawArchive(tmp_path / "bronze", clock=_clock)
    path = tmp_path / "market.duckdb"
    monkeypatch.setattr(Path, "replace", fail)
    collector = Collector(adapter, storage=DuckDBStorage(path), raw_archive=archive, clock=_clock)
    result = collector.collect(_request(adapter, archive_raw=True))
    assert result.status == CollectionStatus.FAILED
    assert result.error_category == ErrorCategory.RAW_STORAGE
    assert result.bronze_archive_id is None and result.records_saved is None
    assert not path.exists() and not list((tmp_path / "bronze").iterdir())


def test_silver_rollback_and_bronze_recovery_after_reopen(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fail(*args):
        raise duckdb.InvalidInputException("private insertion detail")

    adapter = FixtureAdapter(_with_raw)
    path = tmp_path / "market.duckdb"
    bronze_path = tmp_path / "bronze"
    archive = RawArchive(bronze_path, clock=_clock)
    with DuckDBStorage(path, clock=_clock) as storage:
        collector = Collector(adapter, storage=storage, raw_archive=archive, clock=_clock)
        with monkeypatch.context() as patch:
            patch.setattr(storage, "_insert_observations", fail)
            failed = collector.collect(_request(adapter, archive_raw=True))
        assert (
            failed.status == CollectionStatus.FAILED
            and failed.error_category == ErrorCategory.STORAGE
        )
        assert failed.raw_status == RawStatus.PENDING_SILVER and failed.bronze_archive_id
        assert failed.records_saved is None and failed.records_validated == 3
        assert storage.get_storage_stats().deliveries == 0
        assert storage.get_storage_stats().observations == 0
        assert len(list(bronze_path.iterdir())) == 1

    with DuckDBStorage(path, clock=_clock) as reopened:
        collector = Collector(
            adapter,
            storage=reopened,
            raw_archive=RawArchive(bronze_path, clock=_clock),
            clock=_clock,
        )
        pending = collector.pending_raw()
        assert len(pending) == 1 and pending[0].archive_id == failed.bronze_archive_id
        recovered = collector.collect(_request(adapter, archive_raw=True))
        assert recovered.status == CollectionStatus.SUCCESS and recovered.records_saved == 3
        assert recovered.source_response_id != failed.source_response_id
        assert recovered.raw_status == RawStatus.LINKED
        assert recovered.bronze_archive_id == failed.bronze_archive_id
        assert collector.pending_raw() == ()
        assert reopened.list_snapshots()[0].response.bronze_archive_id == pending[0].archive_id
        assert len(list(bronze_path.iterdir())) == 1


def test_umbral_dry_run_and_policy_guard_with_mock_transport(tmp_path: Path) -> None:
    calls = []

    def respond(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.path)
        return httpx.Response(
            200,
            json={
                "region": "eu",
                "house": 111,
                "set": "B",
                "faction": "alliance",
                "ts": int(ORIGIN.timestamp()),
                "fields": ["id", "minp", "qty", "n"],
                "rows": [[42, 100, 4, 1]],
            },
        )

    path = tmp_path / "market.duckdb"
    with UmbralMarketAdapter(
        UmbralSettings(_env_file=None),
        transport=httpx.MockTransport(respond),
        clock=_clock,
    ) as adapter:
        collector = Collector(adapter, storage=DuckDBStorage(path, clock=_clock), clock=_clock)
        report = collector.collect(
            CollectionRequest(
                snapshot_request=SnapshotRequest(market=adapter.market_mapping),
            )
        )
        assert (
            report.status == CollectionStatus.SUCCESS
            and report.collection_mode == CollectionMode.DRY_RUN
        )
        assert report.records_received == report.records_validated == 1
        assert report.records_rejected == 0 and report.records_saved is None
        blocked = collector.collect(_request(adapter))
        assert blocked.status == CollectionStatus.POLICY_BLOCKED
        assert calls == ["/api/forever/v1/items", "/api/forever/v1/items"]
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("fails", [False, True])
def test_development_entry_point_closes_storage(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys,
    fails: bool,
) -> None:
    import runpy

    class TrackingStorage(DuckDBStorage):
        closed = False

        def save_snapshot(self, result, **kwargs):
            if fails:
                raise StorageError("untrusted-secret")
            return super().save_snapshot(result, **kwargs)

        def close(self):
            self.closed = True
            super().close()

    from quantcore.storage.base import StorageError

    path = tmp_path / "market.duckdb"
    tracked = TrackingStorage(path)
    script_path = Path(__file__).resolve().parents[2] / "scripts" / "collect_once.py"
    main = runpy.run_path(str(script_path))["main"]
    monkeypatch.setitem(main.__globals__, "DuckDBStorage", lambda _: tracked)
    assert main(["--source", "synthetic", "--mode", "persist", "--db", str(path)]) == int(fails)
    assert tracked.closed
    outcome = CollectionRun.model_validate_json(capsys.readouterr().out)
    assert outcome.status == (CollectionStatus.FAILED if fails else CollectionStatus.SUCCESS)
    assert "untrusted-secret" not in outcome.model_dump_json()


def test_diagnostic_umbral_defaults_to_dry_run_and_closes_transport(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys,
) -> None:
    import runpy

    class TrackingTransport(httpx.MockTransport):
        closed = False

        def close(self):
            self.closed = True
            super().close()

    transport = TrackingTransport(
        lambda request: httpx.Response(
            200,
            json={
                "region": "eu",
                "house": 111,
                "set": "B",
                "faction": "alliance",
                "ts": int(ORIGIN.timestamp()),
                "fields": ["id", "minp", "qty", "n"],
                "rows": [[42, 100, 4, 1]],
            },
        )
    )
    adapter = UmbralMarketAdapter(
        UmbralSettings(_env_file=None),
        transport=transport,
        clock=_clock,
    )
    script_path = Path(__file__).resolve().parents[2] / "scripts" / "collect_once.py"
    main = runpy.run_path(str(script_path))["main"]
    monkeypatch.setitem(main.__globals__, "UmbralMarketAdapter", lambda: adapter)
    assert main(["--source", "umbral", "--db", str(tmp_path / "never.duckdb")]) == 0
    assert transport.closed
    outcome = CollectionRun.model_validate_json(capsys.readouterr().out)
    assert outcome.collection_mode == CollectionMode.DRY_RUN and outcome.records_saved is None
    assert not list(tmp_path.iterdir())
