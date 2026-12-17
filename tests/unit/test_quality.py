from datetime import UTC, datetime, timedelta
from decimal import Decimal

import duckdb

from quantcore.adapters.base import HistoryRequest, MarketRequest, SnapshotRequest
from quantcore.adapters.synthetic import (
    SyntheticAdapter,
    SyntheticHistoryAdapter,
    SyntheticScenario,
)
from quantcore.backfill.checkpoints import CheckpointStore
from quantcore.backfill.engine import BackfillEngine
from quantcore.backfill.models import BackfillRequest, BackfillStatus, TimeRange
from quantcore.collector.collector import Collector
from quantcore.collector.models import CollectionMode, CollectionRequest, CollectionStatus
from quantcore.core.enums import Completeness, DataPermission, MarketDataType, Resolution
from quantcore.quality.engine import QualityEngine
from quantcore.quality.models import (
    AnnotationStatus,
    ClosedSession,
    Freshness,
    QualityCode,
    QualityDecision,
    QualitySettings,
)
from quantcore.storage import duckdb as storage_module
from quantcore.storage.duckdb import DuckDBStorage
from quantcore.storage.retention import RetentionMode

START = datetime(2026, 12, 16, 8, tzinfo=UTC)
HOUR = timedelta(hours=1)


class Feed(SyntheticAdapter):
    price = Decimal("100")
    malformed = False
    scale_error = False

    def move(self, at, price, *, invalid=False):
        self._observed_at = self._requested_at = at
        self._received_at = at + timedelta(seconds=1)
        self.price = Decimal(price)
        self.malformed = invalid

    def fetch_snapshot(self, request):
        result = super().fetch_snapshot(request)
        if not result.observations:
            return result
        row = result.observations[0].model_copy(
            update={
                "minimum_offer_price": Decimal("1e-19") if self.scale_error else self.price,
                "listed_quantity": Decimal(-1) if self.malformed else Decimal(10),
            }
        )
        return result.model_copy(update={"observations": (row, *result.observations[1:])})


def _request(adapter, *, persist=True, run_id=None):
    return CollectionRequest(
        snapshot_request=SnapshotRequest(market=adapter.market_mapping, run_id=run_id),
        mode=CollectionMode.PERSIST if persist else CollectionMode.DRY_RUN,
    )


def codes(report):
    return {finding.code for finding in report.findings}


def test_normal_sequence_jump_invalid_record_and_continuation(tmp_path):
    adapter = Feed(observed_at=START)
    now = [START + timedelta(seconds=1)]

    def clock():
        return now[0]

    with DuckDBStorage(tmp_path / "market.db", clock=clock) as storage:
        collector = Collector(adapter, storage=storage, clock=clock)
        request = _request(adapter)
        for index, price in enumerate((100, 101, 100, 102, 101, 102, 300, 301, 303)):
            at = START + index * HOUR
            now[0] = at + timedelta(seconds=1)
            adapter.move(at, price, invalid=index == 7)
            report = collector.collect(request)
            if index == 0:
                assert QualityCode.INSUFFICIENT_HISTORY in codes(report.quality)
            elif index == 6:
                assert report.status == CollectionStatus.SUCCESS
                assert report.quality.decision == QualityDecision.ACCEPTED_WITH_WARNINGS
                assert report.quality.accepted_with_warnings == 1
                assert report.quality.annotation_status == AnnotationStatus.STORED
                (saved,) = storage.read_quality(response_id=report.source_response_id)
                assert QualityCode.STATISTICAL_DEVIATION in codes(saved)
                assert any(f.observation_revision == 1 for f in saved.findings if f.observation_id)
                assert all(
                    set(finding.model_dump())
                    == {
                        "finding_id",
                        "rule",
                        "rule_version",
                        "dimension",
                        "severity",
                        "code",
                        "observation_id",
                        "observation_revision",
                        "observation_at",
                        "count",
                    }
                    for finding in saved.findings
                )
            elif index == 7:
                assert report.status == CollectionStatus.FAILED
                assert report.quality.decision == QualityDecision.REJECTED
                assert QualityCode.INVALID_STRUCTURE in codes(report.quality)
                assert report.records_saved is None
            else:
                assert report.status == CollectionStatus.SUCCESS
        assert storage.get_storage_stats().observations == 24
        assert Decimal(300) in {row.minimum_offer_price for row in storage.read_observations()}
        assert Decimal(301) not in {row.minimum_offer_price for row in storage.read_observations()}


def test_precision_partial_freshness_missing_and_irregular(tmp_path):
    now = START + 6 * HOUR
    adapter = Feed(observed_at=START, scenario=SyntheticScenario.PARTIAL)
    config = QualitySettings(stale_after=HOUR, required_instruments={"absent"})
    runner = Collector(adapter, clock=lambda: now, quality=QualityEngine(config))
    result = runner.collect(_request(adapter, persist=False))
    assert result.quality.completeness == Completeness.PARTIAL
    assert result.quality.freshness == Freshness.STALE
    assert result.quality.missing_intervals is None
    assert QualityCode.MISSING_REQUIRED_INSTRUMENT in codes(result.quality)
    assert QualityCode.PARTIAL_COVERAGE in codes(result.quality)
    adapter.scale_error = True
    precise = runner.collect(_request(adapter, persist=False))
    assert precise.status == CollectionStatus.FAILED
    assert QualityCode.INVALID_PRECISION in codes(precise.quality)

    adapter.scale_error = False
    closed = QualityEngine(
        QualitySettings(
            closed_sessions=(ClosedSession(start=now, end=now + HOUR),),
        )
    )
    assertion = Collector(adapter, clock=lambda: now, quality=closed).collect(
        _request(adapter, persist=False)
    )
    assert assertion.quality.freshness == Freshness.NO_UPDATE_EXPECTED
    assert not list(tmp_path.iterdir())


def test_history_gaps_with_closed_windows_and_backfill_summary(tmp_path):
    source = SyntheticHistoryAdapter(
        observed_at=START + 7 * HOUR, scenario=SyntheticScenario.PARTIAL
    )
    item = source.get_instruments(MarketRequest(market=source.market_mapping)).mappings[0]
    now = START + 7 * HOUR + timedelta(seconds=1)
    settings = QualitySettings(
        closed_sessions=(ClosedSession(start=START + HOUR, end=START + 2 * HOUR),)
    )
    collection = Collector(source, clock=lambda: now, quality=QualityEngine(settings))
    report = collection.collect(
        CollectionRequest(
            history_request=HistoryRequest(
                market=source.market_mapping,
                instrument=item,
                resolution=Resolution.HOURLY,
                period_start=START,
                period_end=START + 4 * HOUR,
            ),
        )
    )
    assert report.quality.missing_intervals == report.quality.expected_gaps == 1
    assert {QualityCode.MISSING_INTERVAL, QualityCode.EXPECTED_GAP} <= codes(report.quality)
    with DuckDBStorage(tmp_path / "history.db", clock=lambda: now) as storage:
        backfill = BackfillEngine(
            source,
            storage=storage,
            checkpoints=CheckpointStore(tmp_path / "jobs"),
            clock=lambda: now,
            quality=QualityEngine(settings),
        ).run(
            BackfillRequest(
                market=source.market_mapping,
                instruments=(item,),
                data_type=MarketDataType.OFFER_HISTORY,
                resolution=Resolution.HOURLY,
                interval=TimeRange(start=START, end=START + 4 * HOUR),
                mode=CollectionMode.PERSIST,
                batch_size=4,
                request_budget=2,
            )
        )
        assert backfill.status == BackfillStatus.PARTIAL
        assert backfill.observations_stored == 2 and len(backfill.gaps) == 2
        assert len(storage.read_quality()) == 1


def test_order_duplicate_revision_and_collision(tmp_path, monkeypatch):
    adapter = Feed(observed_at=START)
    now = [START + timedelta(seconds=1)]
    with DuckDBStorage(tmp_path / "market.db", clock=lambda: now[0]) as storage:
        runner = Collector(adapter, storage=storage, clock=lambda: now[0])
        request = _request(adapter, run_id="stable-run")
        sample = adapter.fetch_snapshot(request.snapshot_request)
        with monkeypatch.context() as patch:
            patch.setattr(adapter, "fetch_snapshot", lambda _: sample)
            original = runner.collect(request)
            duplicate = runner.collect(request)
            assert duplicate.quality.duplicate_deliveries == 1
            assert QualityCode.DUPLICATE_DELIVERY in codes(duplicate.quality)
            changed = sample.observations[0].model_copy(
                update={"minimum_offer_price": Decimal(500)}
            )
            conflict = sample.model_copy(
                update={"observations": (changed, *sample.observations[1:])}
            )
            patch.setattr(adapter, "fetch_snapshot", lambda _: conflict)
            rejected = runner.collect(request)
            assert rejected.status == CollectionStatus.FAILED
            assert QualityCode.IDENTITY_CONFLICT in codes(rejected.quality)
        adapter.move(START, 300)
        revised = runner.collect(request)
        assert revised.quality.valid_revisions == 1
        assert QualityCode.VALID_REVISION in codes(revised.quality)
        adapter.move(START - HOUR, 100)
        older = runner.collect(request)
        assert older.status == CollectionStatus.SUCCESS
        assert QualityCode.OUT_OF_ORDER in codes(older.quality)
        assert original.quality.decision == QualityDecision.ACCEPTED


def test_annotation_versions_retention_and_policy(tmp_path, monkeypatch):
    adapter = Feed(observed_at=START)
    now = [START + timedelta(seconds=1)]
    path = tmp_path / "market.db"
    with DuckDBStorage(path, clock=lambda: now[0]) as storage:
        request = _request(adapter, run_id="versioned")
        sample = adapter.fetch_snapshot(request.snapshot_request)
        monkeypatch.setattr(adapter, "fetch_snapshot", lambda _: sample)
        for version in ("profile-1", "profile-2"):
            collected = Collector(
                adapter,
                storage=storage,
                clock=lambda: now[0],
                quality=QualityEngine(QualitySettings(version=version)),
            ).collect(request)
            assert collected.quality.annotation_status == AnnotationStatus.STORED
        before = now[0]
        assert {item.configuration_version for item in storage.read_quality()} == {
            "profile-1",
            "profile-2",
        }
        assert storage.get_storage_stats().revisions == 1
        restricted = sample.model_copy(
            update={
                "response": sample.response.model_copy(update={"response_id": "limited"}),
                "provenance": sample.provenance.model_copy(
                    update={
                        "response_id": "limited",
                        "usage_policy_id": "no-derived",
                    }
                ),
                "usage_policy": sample.usage_policy.model_copy(
                    update={
                        "usage_policy_id": "no-derived",
                        "derived_data_allowed": DataPermission.UNKNOWN,
                    }
                ),
            }
        )
        monkeypatch.setattr(adapter, "fetch_snapshot", lambda _: restricted)
        allowed_market = Collector(adapter, storage=storage, clock=lambda: now[0]).collect(request)
        assert allowed_market.status == CollectionStatus.SUCCESS
        assert allowed_market.quality.annotation_status == AnnotationStatus.POLICY_BLOCKED
        assert storage.read_quality(response_id="limited") == ()
    with duckdb.connect(str(path)) as db:
        db.execute(
            "INSERT INTO retention_deadlines VALUES (sha256(to_json(?::VARCHAR[])), ?)",
            [["response", sample.market.source_id, sample.response.response_id], START + HOUR],
        )
    now[0] = START + HOUR
    with DuckDBStorage(path, clock=lambda: now[0]) as storage:
        assert storage.read_quality(as_of=before) == ()
        storage.retain(RetentionMode.EXECUTE)
    with duckdb.connect(str(path), read_only=True) as db:
        assert db.execute("SELECT COUNT(*) FROM quality_assessments").fetchone() == (0,)


def test_failed_annotation_rolls_back_observations(tmp_path, monkeypatch):
    path = tmp_path / "market.db"
    source = Feed(observed_at=START)

    def now():
        return START + timedelta(seconds=5)

    def fail(*args):
        raise duckdb.IOException("synthetic quality write error")

    with DuckDBStorage(path, clock=now) as storage:
        runner = Collector(source, storage=storage, clock=now)
        with monkeypatch.context() as patch:
            patch.setattr(storage_module, "save_annotation", fail)
            failed = runner.collect(_request(source))
        assert failed.status == CollectionStatus.FAILED and failed.records_saved is None
        assert storage.get_storage_stats().observations == 0 and storage.read_quality() == ()
        assert runner.collect(_request(source)).records_saved == 3


def test_late_versions_do_not_enter_point_in_time_history():
    adapter = Feed(observed_at=START)
    engine = QualityEngine(QualitySettings(minimum_returns=2))
    start = START + 10 * HOUR
    for index in range(3):
        at = START + index * HOUR
        adapter.move(at, 100)
        result = adapter.fetch_snapshot(SnapshotRequest(market=adapter.market_mapping))
        assessment = engine.begin(
            str(index),
            adapter.source.source_id,
            adapter.market_mapping.market_segment_id,
            MarketDataType.OFFER_SNAPSHOT,
            "DRY_RUN",
            start,
        )
        late = result.response.model_copy(update={"received_at": start})
        adjusted = result.model_copy(update={"response": late})
        engine.assess(
            assessment,
            adjusted,
            SnapshotRequest(market=adapter.market_mapping),
            adapter.source,
            start,
        )
        engine.confirm(assessment)
    adapter.move(START + 4 * HOUR, 300)
    request = SnapshotRequest(market=adapter.market_mapping)
    result = adapter.fetch_snapshot(request)
    assessment = engine.begin(
        "early",
        adapter.source.source_id,
        adapter.market_mapping.market_segment_id,
        MarketDataType.OFFER_SNAPSHOT,
        "DRY_RUN",
        start,
    )
    engine.assess(
        assessment,
        result,
        request,
        adapter.source,
        start,
        as_of=START + 4 * HOUR + timedelta(seconds=1),
    )
    outcome = assessment.finish(start)
    assert QualityCode.INSUFFICIENT_HISTORY in codes(outcome)
    assert QualityCode.STATISTICAL_DEVIATION not in codes(outcome)


def test_backfill_counts_observations_with_statistical_warnings(tmp_path, monkeypatch):
    source = SyntheticHistoryAdapter(observed_at=START + 10 * HOUR)
    market = source.market_mapping
    item = source.get_instruments(MarketRequest(market=market)).mappings[0]
    healthy = source.fetch_history

    def jump(request):
        result = healthy(request)
        rows = tuple(
            row.model_copy(
                update={
                    "price_metrics": {"minimum_offer_price": Decimal(5000)},
                }
            )
            if row.period_start == START + 4 * HOUR
            else row
            for row in result.observations
        )
        return result.model_copy(update={"observations": rows})

    monkeypatch.setattr(source, "fetch_history", jump)

    def now():
        return START + 10 * HOUR + timedelta(seconds=1)

    with DuckDBStorage(tmp_path / "market.db", clock=now) as storage:
        report = BackfillEngine(
            source,
            storage=storage,
            checkpoints=CheckpointStore(tmp_path / "jobs"),
            clock=now,
            quality=QualityEngine(QualitySettings(minimum_returns=2)),
        ).run(
            BackfillRequest(
                market=market,
                instruments=(item,),
                data_type=MarketDataType.OFFER_HISTORY,
                resolution=Resolution.HOURLY,
                interval=TimeRange(start=START, end=START + 6 * HOUR),
                mode=CollectionMode.PERSIST,
                batch_size=3,
                request_budget=2,
            )
        )
        assert report.status == BackfillStatus.COMPLETED
        assert report.observations_stored == 6 and report.observations_with_warnings >= 1
        assert report.observations_rejected == report.quality_rejected_on_failed_pages == 0
        assert len(storage.read_history()) == 6
        assert any(
            QualityCode.STATISTICAL_DEVIATION in codes(item) for item in storage.read_quality()
        )


def test_capacity_limits_statistical_coverage_without_dropping_the_snapshot():
    now = START + timedelta(seconds=1)
    count = QualitySettings().max_series + 1

    class LargeFeed(Feed):
        def fetch_snapshot(self, spec):
            payload = super().fetch_snapshot(spec)
            rows = tuple(
                payload.observations[0].model_copy(
                    update={
                        "instrument_id": f"item-{index}",
                        "source_instrument_mapping_id": f"map-{index}",
                    }
                )
                for index in range(count)
            )
            return payload.model_copy(
                update={
                    "catalog": None,
                    "observations": rows,
                    "response": payload.response.model_copy(update={"records_received": count}),
                }
            )

    quality = QualityEngine()
    feed = LargeFeed(observed_at=START)
    report = Collector(feed, clock=lambda: now, quality=quality).collect(
        _request(feed, persist=False)
    )
    assert report.status == CollectionStatus.SUCCESS
    assert report.quality.accepted == count
    assert report.quality.findings_by_rule
    assert QualityCode.INSUFFICIENT_HISTORY in codes(report.quality)
    assert len(quality._history) == count - 1
