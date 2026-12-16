from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal

import duckdb
import httpx
import pytest

from quantcore.adapters.base import HistoryRequest, MarketRequest
from quantcore.adapters.synthetic import SyntheticHistoryAdapter, SyntheticScenario
from quantcore.adapters.umbral import UmbralMarketAdapter
from quantcore.adapters.umbral.config import UmbralSettings
from quantcore.backfill.checkpoints import CheckpointStore
from quantcore.backfill.engine import BackfillEngine
from quantcore.backfill.models import (
    BackfillCode,
    BackfillRequest,
    BackfillStatus,
    GapReason,
    TimeRange,
)
from quantcore.collector.errors import ErrorCategory
from quantcore.collector.models import CollectionMode
from quantcore.core.enums import DataPermission, MarketDataType, PeriodStatus, Resolution
from quantcore.storage.base import StorageError, StorageFilter
from quantcore.storage.duckdb import DuckDBStorage
from quantcore.storage.policy import ConditionEvidence, StoragePermission
from quantcore.storage.schema import SCHEMA_VERSION

START = datetime(2026, 12, 16, 8, tzinfo=UTC)
HOUR = timedelta(hours=1)
NOW = START + 10 * HOUR


def _synthetic(**values):
    return SyntheticHistoryAdapter(observed_at=NOW - timedelta(seconds=1), **values)


def _clock():
    return NOW


def _request(adapter, **values):
    item = adapter.get_instruments(MarketRequest(market=adapter.market_mapping)).mappings[0]
    return BackfillRequest(
        **{
            "market": adapter.market_mapping,
            "instruments": (item,),
            "data_type": MarketDataType.OFFER_HISTORY,
            "resolution": Resolution.HOURLY,
            "interval": TimeRange(start=START, end=START + 6 * HOUR),
            "mode": CollectionMode.PERSIST,
            "batch_size": 2,
            "request_budget": 10,
            **values,
        }
    )


@pytest.mark.parametrize("committed", [False, True])
def test_failure_resume_matches_successful_import(tmp_path, monkeypatch, committed):
    adapter = _synthetic()
    request = _request(adapter)
    checkpoints = CheckpointStore(tmp_path / "jobs")
    db_path = tmp_path / "resumed.db"
    with DuckDBStorage(db_path, clock=_clock) as storage:
        import quantcore.storage.duckdb as storage_module

        calls = 0
        with monkeypatch.context() as patch:
            if committed:
                save = storage.save_history

                def fail_after_commit(result, *, evidence=()):
                    nonlocal calls
                    calls += 1
                    outcome = save(result, evidence=evidence)
                    if calls == 2:
                        raise StorageError("injected historical acknowledgment failure")
                    return outcome

                patch.setattr(storage, "save_history", fail_after_commit)
            else:
                write = storage_module.save_history_versions

                def fail_before_commit(*args):
                    nonlocal calls
                    calls += 1
                    outcome = write(*args)
                    if calls == 2:
                        raise StorageError("injected historical transaction failure")
                    return outcome

                patch.setattr(storage_module, "save_history_versions", fail_before_commit)
            interrupted = BackfillEngine(
                adapter, storage=storage, checkpoints=checkpoints, clock=_clock
            ).run(request)
        assert interrupted.status == BackfillStatus.INTERRUPTED
        assert interrupted.error_codes == (ErrorCategory.STORAGE,)
        assert interrupted.next_start == START + 2 * HOUR
        assert interrupted.pages_confirmed == 1 and interrupted.pages_received == 2
        assert len(storage.read_history()) == (4 if committed else 2)
        point = (checkpoints.directory / f"{interrupted.resume_id}.json").read_text()
        assert "price_metrics" not in point and "provenance" not in point

    resumed_request = request.model_copy(update={"resume_id": interrupted.resume_id})
    with DuckDBStorage(db_path, clock=_clock) as reopened:
        finished = BackfillEngine(
            _synthetic(), storage=reopened, checkpoints=checkpoints, clock=_clock
        ).run(resumed_request)
        assert finished.status == BackfillStatus.COMPLETED
        assert finished.requests_performed == 4 and finished.pages_confirmed == 3
        assert finished.duplicate_count == (2 if committed else 0)
        assert finished.stored_range == request.interval and finished.gaps == ()
        assert reopened.read_history(StorageFilter(as_of=NOW - timedelta(microseconds=1))) == ()
        result = reopened.read_history()
    with DuckDBStorage(tmp_path / "reference.db", clock=_clock) as reference:
        full = BackfillEngine(
            _synthetic(),
            storage=reference,
            checkpoints=CheckpointStore(tmp_path / "reference-jobs"),
            clock=_clock,
        ).run(request)
        assert full.observations_stored == 6 and full.status == BackfillStatus.COMPLETED
        assert [row.observation for row in reference.read_history()] == [
            row.observation for row in result
        ]
        assert all(row.available_at == NOW for row in result)

    with DuckDBStorage(tmp_path / "different.db", clock=_clock) as wrong:
        with pytest.raises(StorageError, match="другой базе"):
            BackfillEngine(adapter, storage=wrong, checkpoints=checkpoints, clock=_clock).run(
                resumed_request
            )


def test_dry_run_budget_and_checkpoint_validation(tmp_path):
    adapter = _synthetic()
    request = _request(adapter, mode=CollectionMode.DRY_RUN, request_budget=1)
    target = tmp_path / "dry.db"
    checkpoints = CheckpointStore(tmp_path / "dry-jobs")
    runner = BackfillEngine(
        adapter,
        storage=DuckDBStorage(target, clock=_clock),
        checkpoints=checkpoints,
        clock=_clock,
    )
    report = runner.run(request)
    assert report.requests_this_run == 1
    assert report.status == BackfillStatus.PARTIAL
    assert report.error_codes == (BackfillCode.REQUEST_BUDGET,)
    assert report.stored_range is report.observations_stored is None
    assert not target.exists()
    assert report.gaps[0].reason == GapReason.UNPROCESSED
    result = runner.run(
        request.model_copy(update={"resume_id": report.job_id, "request_budget": 3})
    )
    assert result.status == BackfillStatus.COMPLETED and result.requests_this_run == 2
    assert not target.exists()
    adversarial = checkpoints.directory / ("a" * 32 + ".json")
    adversarial.symlink_to(checkpoints.directory / f"{report.job_id}.json")
    with pytest.raises(StorageError):
        runner.run(request.model_copy(update={"resume_id": "a" * 32}))
    assert list(tmp_path.iterdir()) == [checkpoints.directory]


class _Paged(SyntheticHistoryAdapter):
    def __init__(self, *, repeat=False):
        super().__init__(observed_at=NOW - timedelta(seconds=1))
        self.repeat = repeat

    def history_limits(self, data_type, resolution):
        return (
            super()
            .history_limits(data_type, resolution)
            .model_copy(update={"cursor_pagination": True})
        )

    def fetch_history(self, request):
        result = super().fetch_history(request.model_copy(update={"cursor": None}))
        if request.cursor is None:
            rows, next_cursor = result.observations[:2], "next"
        elif self.repeat:
            rows, next_cursor = result.observations[:2], "next"
        else:
            rows, next_cursor = result.observations[1:], None
        return result.model_copy(
            update={
                "request": request,
                "observations": rows,
                "next_cursor": next_cursor,
                "response": result.response.model_copy(update={"records_received": len(rows)}),
            }
        )


@pytest.mark.parametrize("repeat", [False, True])
def test_overlap_and_repeated_pages(tmp_path, repeat):
    adapter = _Paged(repeat=repeat)
    request = _request(adapter, interval=TimeRange(start=START, end=START + 4 * HOUR), batch_size=4)
    with DuckDBStorage(tmp_path / "market.db", clock=_clock) as storage:
        report = BackfillEngine(
            adapter,
            storage=storage,
            checkpoints=CheckpointStore(tmp_path / "jobs"),
            clock=_clock,
        ).run(request)
        assert report.requests_performed == 2 and report.pages_received == 2
        if repeat:
            assert report.status == BackfillStatus.PARTIAL and report.resume_id
            assert report.error_codes == (BackfillCode.NO_PROGRESS,)
            assert len(storage.read_history()) == 2
        else:
            assert report.status == BackfillStatus.COMPLETED
            assert report.duplicate_count == 1 and len(storage.read_history()) == 4


@pytest.mark.parametrize(
    "scenario,status",
    [
        (SyntheticScenario.EMPTY, BackfillStatus.NO_DATA),
        (SyntheticScenario.PARTIAL, BackfillStatus.PARTIAL),
        (SyntheticScenario.PERMANENT_ERROR, BackfillStatus.FAILED),
    ],
)
def test_empty_partial_and_permanent_response(scenario, status, tmp_path):
    adapter = _synthetic(scenario=scenario)
    report = BackfillEngine(adapter, clock=_clock).run(
        _request(adapter, mode=CollectionMode.DRY_RUN)
    )
    assert report.status == status
    assert report.resume_id is None and not list(tmp_path.iterdir())
    if status != BackfillStatus.FAILED:
        assert all(gap.reason == GapReason.NO_OBSERVATION for gap in report.gaps)


@pytest.mark.parametrize(
    "permission",
    [
        DataPermission.UNKNOWN,
        DataPermission.PROHIBITED,
        DataPermission.CONDITIONAL,
    ],
)
def test_archive_policy_gate(tmp_path, permission):
    adapter = _synthetic()
    adapter.usage_policy = adapter.usage_policy.model_copy(
        update={"historical_archive_allowed": permission}
    )
    path = tmp_path / "market.db"
    storage = DuckDBStorage(path, clock=_clock)
    runner = BackfillEngine(
        adapter, storage=storage, checkpoints=CheckpointStore(tmp_path / "jobs"), clock=_clock
    )
    request = _request(adapter)
    try:
        blocked = runner.run(request)
        assert blocked.status == BackfillStatus.POLICY_BLOCKED
        assert blocked.next_start == START and not path.exists()
        if permission == DataPermission.CONDITIONAL:
            proof = ConditionEvidence(
                source_id=adapter.source.source_id,
                usage_policy_id=adapter.usage_policy.usage_policy_id,
                policy_version=adapter.usage_policy.policy_version,
                dataset_scope=adapter.usage_policy.dataset_scope,
                permission=StoragePermission.ARCHIVE,
                evidence_reference="offline-evidence",
                verified_at=NOW,
            )
            resume = request.model_copy(update={"resume_id": blocked.job_id})
            limited = runner.run(
                resume, evidence=(proof.model_copy(update={"expires_at": NOW + HOUR}),)
            )
            assert limited.status == BackfillStatus.POLICY_BLOCKED and not path.exists()
            accepted = runner.run(resume, evidence=(proof,))
            assert accepted.status == BackfillStatus.COMPLETED
            assert len(storage.read_history()) == 6
    finally:
        storage.close()


@pytest.mark.parametrize(
    "resolution,provider_period", [(Resolution.HOURLY, "7d"), (Resolution.DAILY, "30d")]
)
def test_umbral_history_fetch_and_provenance(resolution, provider_period):
    step = HOUR if resolution == Resolution.HOURLY else 24 * HOUR
    anchor = START if resolution == Resolution.HOURLY else START.replace(hour=0)
    actual_clock = anchor + 2 * step + timedelta(seconds=15)
    eastern = timezone(timedelta(hours=3))
    requests = []

    def respond(request):
        requests.append(request)
        assert request.url.path.endswith("/history/2589")
        assert dict(request.url.params) == {
            "region": "eu",
            "house": "111",
            "period": provider_period,
        }
        # Compact column order is intentionally different from the example.
        return httpx.Response(
            200,
            json={
                "item": 2589,
                "house": 111,
                "region": "eu",
                "bkey": "",
                "res": resolution.value,
                "period": provider_period,
                "fields": ["qty", "ts", "med", "minp", "mkt"],
                "points": [
                    [30, int((anchor - step).timestamp()), 105, 100, 103],
                    [25, int(anchor.timestamp()), 95, 90, 92],
                    [9, int((anchor + 2 * step).timestamp()), 76, 72, 75],
                ],
            },
        )

    with UmbralMarketAdapter(
        UmbralSettings(_env_file=None),
        transport=httpx.MockTransport(respond),
        clock=lambda: actual_clock,
    ) as adapter:
        base = HistoryRequest(
            market=adapter.market_mapping,
            instrument=adapter.historical_instrument("2589"),
            period_start=anchor.astimezone(eastern),
            period_end=anchor + 3 * step,
            resolution=resolution,
            limit=3,
        )
        result = adapter.fetch_history(base)
        assert result.response.records_received == 3 and result.response.records_rejected == 1
        assert result.observations[0].price_metrics["minimum_offer_price"] == Decimal(90)
        assert result.observations[0].quantity_metrics["listed_quantity"] == Decimal(25)
        assert result.observations[0].published_at is result.observations[0].observed_at is None
        assert result.observations[0].available_at == actual_clock
        assert result.observations[0].period_start.tzinfo == UTC
        assert result.observations[1].period_status == PeriodStatus.OPEN
        assert result.usage_policy.historical_archive_allowed == DataPermission.UNKNOWN
        assert len(requests) == 1


def test_v4_backfill_migration_preserves_existing_snapshot(tmp_path):
    path = tmp_path / "v4.db"
    adapter = _synthetic()
    with DuckDBStorage(path, clock=_clock) as storage:
        from quantcore.adapters.base import SnapshotRequest

        storage.save_snapshot(
            adapter.fetch_snapshot(SnapshotRequest(market=adapter.market_mapping))
        )
        baseline = storage.read_observations()
    with duckdb.connect(str(path)) as old:
        old.execute("""
            DROP TABLE history_deliveries;
            DROP TABLE market_offer_history;
            UPDATE schema_metadata SET version = 4;
        """)
    with DuckDBStorage(path, clock=_clock) as storage:
        assert storage.read_observations() == baseline
        assert storage.read_history() == ()
    with duckdb.connect(str(path), read_only=True) as db:
        assert db.execute("SELECT version FROM schema_metadata").fetchone() == (SCHEMA_VERSION,)


def test_rate_limit_retry_after_saved_without_advancing(tmp_path):
    moments = [NOW]
    requests = []

    def respond(request):
        requests.append(request.url)
        return httpx.Response(429, headers={"Retry-After": "7200"})

    with UmbralMarketAdapter(
        UmbralSettings(_env_file=None),
        transport=httpx.MockTransport(respond),
        clock=lambda: moments[0],
    ) as adapter:
        request = BackfillRequest(
            market=adapter.market_mapping,
            instruments=(adapter.historical_instrument("2589"),),
            data_type=MarketDataType.OFFER_HISTORY,
            resolution=Resolution.HOURLY,
            interval=TimeRange(start=START, end=START + HOUR),
            batch_size=4,
            request_budget=2,
        )
        runner = BackfillEngine(
            adapter, checkpoints=CheckpointStore(tmp_path / "jobs"), clock=lambda: moments[0]
        )
        failure = runner.run(request)
        assert failure.status == BackfillStatus.INTERRUPTED
        assert failure.error_codes == (ErrorCategory.RATE_LIMIT,)
        assert failure.next_start == START and failure.retry_at == NOW + 2 * HOUR
        retry = runner.run(request.model_copy(update={"resume_id": failure.job_id}))
        assert retry.error_codes == (BackfillCode.RATE_WAIT,)
        assert retry.requests_this_run == 0 and len(requests) == 1
        moments[0] += 2 * HOUR
        second = runner.run(request.model_copy(update={"resume_id": failure.job_id}))
        assert second.error_codes == (ErrorCategory.RATE_LIMIT,)
        assert second.requests_this_run == 1
        assert len(requests) == 2


def test_history_revision_and_as_of(tmp_path, monkeypatch):
    adapter = _synthetic()
    request = _request(adapter, interval=TimeRange(start=START, end=START + HOUR))
    original = adapter.fetch_history
    now = [NOW]
    with DuckDBStorage(tmp_path / "market.db", clock=lambda: now[0]) as storage:
        runner = BackfillEngine(
            adapter,
            storage=storage,
            checkpoints=CheckpointStore(tmp_path / "jobs"),
            clock=lambda: now[0],
        )
        first = runner.run(request)
        assert first.observations_stored == 1
        row = storage.read_history()[0]
        price = row.observation.price_metrics["minimum_offer_price"]
        now[0] += HOUR

        def corrected(spec):
            result = original(spec)
            observation = result.observations[0].model_copy(
                update={
                    "price_metrics": {
                        "minimum_offer_price": price + Decimal("0.000000000000000001")
                    }
                }
            )
            return result.model_copy(update={"observations": (observation,)})

        monkeypatch.setattr(adapter, "fetch_history", corrected)
        revision = runner.run(request)
        assert revision.revision_count == 1
        assert storage.read_history()[0].observation.revision == 2
        assert storage.read_history(StorageFilter(as_of=NOW)) == (row,)
        assert storage.read_history()[0].observation.price_metrics["minimum_offer_price"] == (
            price + Decimal("0.000000000000000001")
        )


def test_expired_history_is_invisible_and_replay_cannot_recreate_it(tmp_path):
    from quantcore.storage.retention import RetentionMode

    adapter = _synthetic()
    request = _request(adapter, interval=TimeRange(start=START, end=START + HOUR))
    path = tmp_path / "market.db"
    job_path = CheckpointStore(tmp_path / "jobs")
    moment = [NOW]
    with DuckDBStorage(path, clock=lambda: moment[0]) as storage:
        assert (
            BackfillEngine(adapter, storage=storage, checkpoints=job_path, clock=_clock)
            .run(request)
            .observations_stored
            == 1
        )
        (stored,) = storage.read_history()
    # An inherited deadline is present on the delivery, while the history key did not carry one.
    receipt = stored.provenance
    with duckdb.connect(str(path)) as db:
        db.execute(
            "INSERT INTO retention_deadlines VALUES (sha256(to_json(?::VARCHAR[])), ?)",
            [["response", receipt.source_id, receipt.response_id], NOW + HOUR],
        )
    moment[0] += HOUR
    with DuckDBStorage(path, clock=lambda: moment[0]) as storage:
        assert storage.read_history(StorageFilter(as_of=NOW)) == ()
        assert storage.retain(RetentionMode.EXECUTE).deleted_records == 3
        replay = BackfillEngine(
            adapter, storage=storage, checkpoints=job_path, clock=lambda: moment[0]
        ).run(request)
        assert replay.status == BackfillStatus.POLICY_BLOCKED
        assert storage.read_history() == ()
