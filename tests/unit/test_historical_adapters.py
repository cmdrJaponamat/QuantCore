"""Synthetic release formats and OHLCVT fixtures, including storage and resume."""

from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from hashlib import sha256

import httpx
import pytest

from quantcore.adapters.base import HistoryRequest, MarketBarRequest, MarketRequest
from quantcore.adapters.crypto.fixtures import (
    KrakenCSVFixture,
    KrakenFixtureAdapter,
    KrakenFixtureLimits,
)
from quantcore.adapters.h10 import H10Adapter, H10Release, H10Settings
from quantcore.backfill.checkpoints import CheckpointStore
from quantcore.backfill.engine import BackfillEngine
from quantcore.backfill.models import BackfillRequest, BackfillStatus, GapReason, TimeRange
from quantcore.collector.collector import Collector
from quantcore.collector.models import CollectionMode, CollectionRequest, CollectionStatus
from quantcore.core.enums import (
    AvailabilityBasis,
    DataPermission,
    MarketDataType,
    ObservationState,
    Resolution,
    VerificationStatus,
)
from quantcore.core.errors import InvalidResponseError, RateLimitError, SchemaMismatchError
from quantcore.core.models import DataUsagePolicy
from quantcore.research.analysis import analyze
from quantcore.research.models import ResearchPlan, SeriesSpec
from quantcore.research.reference import reference_series
from quantcore.storage.base import StorageError, StorageFilter, StoragePolicyError
from quantcore.storage.duckdb import DuckDBStorage

DAY = timedelta(days=1)
START = datetime(2025, 12, 22, tzinfo=UTC)
NOW = datetime(2026, 1, 20, tzinfo=UTC)
ROWS = (
    ("*EMU MEMBERS", "EURO", "1.25"),
    ("*UNITED KINGDOM", "POUND", "1.6"),
    ("JAPAN", "YEN", "150.321"),
    ("SWITZERLAND", "FRANC", "0.91"),
    ("*AUSTRALIA", "DOLLAR", "0.65"),
    ("CANADA", "DOLLAR", "1.37"),
)


def clock():
    return NOW


def release(date_value=date(2025, 12, 29), *, eur="1.25", exact=False):
    cells = ["Dec. 22", "Dec. 23", "Dec. 24", "Dec. 25", "Dec. 26"]
    header = "".join(f"<th>{cell}</th>" for cell in ("COUNTRY", "CURRENCY", *cells))
    lines = []
    for country, unit, value in ROWS:
        if country == "*EMU MEMBERS":
            value = eur
        line = "".join(f"<td>{cell}</td>" for cell in (unit, value, value, value, "ND", value))
        lines.append(f"<tr><th>{country}</th>{line}</tr>")
    body = (
        f"<p>Release Date: {date_value:%B %d, %Y}</p>"
        f"<table><tr>{header}</tr>{''.join(lines)}</table>"
    ).encode()
    return H10Release(
        release_date=date_value,
        observation_dates=tuple((START + DAY * i).date() for i in range(5)),
        sha256=sha256(body).hexdigest(),
        evidence_reference="synthetic-edition-evidence",
        published_at=(
            datetime.combine(date_value, datetime.min.time(), tzinfo=UTC)
            + timedelta(hours=21, minutes=15)
            if exact
            else None
        ),
    ), body


def h10(*editions, policy=None, symbols=None, settings=None):
    rows = {item.url: body for item, body in editions}
    return H10Adapter(
        tuple(item for item, _ in editions),
        policy=policy,
        settings=settings
        or H10Settings(
            **({"symbols": symbols} if symbols else {}),
            min_request_interval=timedelta(0),
        ),
        transport=httpx.MockTransport(
            lambda request: httpx.Response(200, content=rows[str(request.url)])
        ),
        clock=clock,
    )


def h10_query(adapter, symbol="EUR/USD", **changes):
    catalog = adapter.get_instruments(MarketRequest(market=adapter.market_mapping))
    index = tuple(i.symbol for i in catalog.instruments).index(symbol)
    values = dict(
        market=adapter.market_mapping,
        data_type=MarketDataType.REFERENCE_HISTORY,
        instrument=catalog.mappings[index],
        resolution=Resolution.DAILY,
        period_start=START,
        period_end=START + 7 * DAY,
        limit=7,
    )
    return HistoryRequest(**(values | changes))


def research_policy(**changes):
    fields = dict(
        usage_policy_id="verified-synthetic-h10",
        source_id="federal-reserve:h10",
        dataset_scope="h10:board-weekly-bilateral-rates",
        policy_version="1",
        valid_from=START,
        verified_at=START,
        verification_status=VerificationStatus.VERIFIED,
        evidence_reference=("synthetic-test-only",),
        normalized_storage_allowed=DataPermission.ALLOWED,
        historical_archive_allowed=DataPermission.ALLOWED,
        statistical_analysis_allowed=DataPermission.ALLOWED,
    )
    return DataUsagePolicy(**(fields | changes))


def backfill_query(adapter, *, request_budget=2, mode=CollectionMode.PERSIST, days=7):
    return BackfillRequest(
        market=adapter.market_mapping,
        instruments=(h10_query(adapter).instrument,),
        data_type=MarketDataType.REFERENCE_HISTORY,
        resolution=Resolution.DAILY,
        interval=TimeRange(start=START, end=START + days * DAY),
        mode=mode,
        batch_size=days,
        request_budget=request_budget,
    )


@pytest.mark.parametrize(
    ("symbol", "expected", "currency"),
    [
        ("EUR/USD", "1.25", "USD"),
        ("GBP/USD", "1.6", "USD"),
        ("USD/JPY", "150.321", "JPY"),
        ("USD/CHF", "0.91", "CHF"),
        ("AUD/USD", "0.65", "USD"),
        ("USD/CAD", "1.37", "CAD"),
    ],
)
def test_h10_six_currency_directions_and_nd(symbol, expected, currency):
    with h10(release()) as adapter:
        result = adapter.fetch_history(h10_query(adapter, symbol))
    assert len(result.observations) == 5
    first = result.observations[0]
    assert first.observed_at == START + timedelta(hours=17)
    assert first.price_metrics == {"reference_rate": Decimal(expected)}
    assert first.quantity_metrics == {}
    assert first.currency == currency
    assert first.published_at is None
    assert first.available_at == datetime(2025, 12, 30, 5, tzinfo=UTC)
    assert first.availability_basis == AvailabilityBasis.SOURCE_VERSION_DATE_BOUND
    assert first.version_evidence == "synthetic-edition-evidence"
    assert result.observations[3].observation_state == ObservationState.MISSING
    assert result.observations[3].price_metrics["reference_rate"] is None
    assert result.response.raw_body is None


def test_h10_inverse_is_explicit_and_version_time_is_not_receipt():
    edition = release(exact=True)
    with h10(edition, symbols=("USD/EUR", "JPY/USD")) as adapter:
        usd = adapter.fetch_history(h10_query(adapter, "USD/EUR")).observations[0]
        yen = adapter.fetch_history(h10_query(adapter, "JPY/USD")).observations[0]
    assert usd.price_metrics["reference_rate"] == Decimal("0.8")
    assert yen.price_metrics["reference_rate"] == Decimal("0.006652430465470560")
    assert "reciprocal" in yen.aggregation_method["reference_rate"]
    assert yen.available_at == yen.published_at == edition[0].published_at
    assert yen.available_at < NOW


def test_legacy_fixed_columns_preserve_interior_and_trailing_missing_data():
    date_value = date(2026, 1, 5)
    columns = ("Dec. 29", "Dec. 30", "Dec. 31", "Jan. 1", "Jan. 2")
    header = "   COUNTRY         UNIT" + "".join(f"{column:>14}" for column in columns)
    line = " *EMU MEMBERS    EURO  " + "".join(
        f"{value:>14}" for value in ("1.02", "", "1.04", "1.05", "")
    )
    payload = f"<p>Release Date: January 5, 2026</p><pre>{header}\n{line}</pre>".encode()
    edition = H10Release(
        release_date=date_value,
        observation_dates=tuple(date(2025, 12, 29) + DAY * i for i in range(5)),
        sha256=sha256(payload).hexdigest(),
        evidence_reference="synthetic-legacy-columns",
    )
    with h10((edition, payload)) as adapter:
        result = adapter.fetch_history(
            h10_query(
                adapter,
                period_start=START + DAY * 7,
                period_end=START + DAY * 14,
            )
        )
    assert [row.price_metrics["reference_rate"] for row in result.observations] == [
        Decimal("1.02"),
        None,
        Decimal("1.04"),
        Decimal("1.05"),
        None,
    ]


def test_h10_integrity_release_date_and_retry_after():
    version, payload = release()
    with h10((version, payload + b"\n")) as adapter:
        with pytest.raises(InvalidResponseError):
            adapter.fetch_history(h10_query(adapter))
    altered = payload.replace(b"December 29", b"December 28")
    with h10(
        (version.model_copy(update={"sha256": sha256(altered).hexdigest()}), altered)
    ) as adapter:
        with pytest.raises(SchemaMismatchError):
            adapter.fetch_history(h10_query(adapter))
    with H10Adapter(
        (version,),
        clock=clock,
        transport=httpx.MockTransport(lambda _: httpx.Response(429, headers={"Retry-After": "30"})),
    ) as adapter:
        with pytest.raises(RateLimitError) as error:
            adapter.fetch_history(h10_query(adapter))
    assert error.value.retry_after == timedelta(seconds=30)


def test_h10_backfill_resumes_revisions_replays_and_keeps_source_time(tmp_path):
    old = release(exact=True)
    correction = release(date(2026, 1, 5), eur="1.29", exact=True)
    storage_path = tmp_path / "market.duckdb"
    checkpoint = CheckpointStore(tmp_path / "checkpoints")
    with (
        h10(old, correction, policy=research_policy()) as adapter,
        DuckDBStorage(storage_path, clock=clock) as storage,
    ):
        engine = BackfillEngine(adapter, storage=storage, checkpoints=checkpoint, clock=clock)
        request = backfill_query(adapter, request_budget=1)
        first = engine.run(request)
        assert first.status == BackfillStatus.PARTIAL
        assert first.resume_id is not None
        assert first.observations_stored == 5
    with (
        h10(old, correction, policy=research_policy()) as adapter,
        DuckDBStorage(storage_path, clock=clock) as storage,
    ):
        storage.initialize()
        engine = BackfillEngine(adapter, storage=storage, checkpoints=checkpoint, clock=clock)
        resumed = engine.run(
            request.model_copy(update={"resume_id": first.resume_id, "request_budget": 4})
        )
        assert resumed.requests_performed == 2
        assert resumed.observations_stored == 10
        assert resumed.revision_count == 5
        assert {gap.reason for gap in resumed.gaps} == {
            GapReason.NO_OBSERVATION,
            GapReason.EXPECTED_CLOSURE,
        }
        replay = engine.run(backfill_query(adapter))
        assert replay.duplicate_count == 10
        assert not storage.read_history()
        assert len(storage.read_reference_history()) == 10
        assert storage.read_reference_history(StorageFilter(as_of=START)) == ()
        stored = storage.read_reference_history()
        assert stored[0].available_at == NOW
        assert stored[0].observation.available_at == old[0].published_at
        spec = SeriesSpec(
            series_id="h10-eur-test",
            market_class="fx",
            market_id="h10",
            market_segment_id=adapter.market_mapping.market_segment_id,
            instrument_id=request.instruments[0].instrument_id,
            source_id=adapter.source.source_id,
            price_semantics="REFERENCE",
            price_metric="reference_rate",
            price_unit="EUR",
            quote_currency="USD",
            timeframe="1d",
            aggregation_method="h10-noon-ny",
            calendar_id="weekly",
            max_age=15 * DAY,
        )
        projected = reference_series(spec, stored, as_of=NOW)
        assert len(projected.observations) == 10
        report = analyze(
            (projected,),
            ResearchPlan(
                cutoffs=(
                    old[0].published_at - timedelta(seconds=1),
                    old[0].published_at,
                    correction[0].published_at,
                    NOW,
                ),
                holdout_start=NOW,
                as_of=NOW,
            ),
        ).instruments[0]
        assert report.samples[0].observation is None
        assert report.samples[1].observation.price == Decimal("1.25")
        assert report.samples[2].observation is None  # revision ≠ new market observation
        denied = tuple(
            row.model_copy(
                update={
                    "usage_policy": row.usage_policy.model_copy(
                        update={
                            "statistical_analysis_allowed": DataPermission.UNKNOWN,
                        }
                    ),
                }
            )
            for row in stored
        )
        with pytest.raises(StoragePolicyError):
            reference_series(spec, denied, as_of=NOW)


@pytest.mark.parametrize(
    "policy",
    [
        None,
        research_policy(allowed_retention_period=60 * DAY),
    ],
)
def test_h10_backfill_does_not_persist_without_policy_or_ttl_support(tmp_path, policy):
    with (
        h10(release(), policy=policy) as adapter,
        DuckDBStorage(
            tmp_path / "market.duckdb",
            clock=clock,
        ) as storage,
    ):
        engine = BackfillEngine(
            adapter, storage=storage, checkpoints=CheckpointStore(tmp_path / "jobs"), clock=clock
        )
        outcome = engine.run(backfill_query(adapter))
        assert outcome.status == BackfillStatus.POLICY_BLOCKED
        assert outcome.observations_stored is None
        storage.initialize()
        assert storage.read_reference_history() == ()


def test_h10_checkpoint_requires_same_manifest(tmp_path):
    edition, body = release()
    checkpoints = CheckpointStore(tmp_path / "jobs")
    with h10((edition, body)) as adapter:
        engine = BackfillEngine(adapter, checkpoints=checkpoints, clock=clock)
        job = backfill_query(adapter, mode=CollectionMode.DRY_RUN, request_budget=1, days=20)
        job = job.model_copy(update={"batch_size": 5})
        first = engine.run(job)
        assert first.resume_id
    changed = edition.model_copy(update={"evidence_reference": "different-manifest"})
    with h10((changed, body)) as adapter:
        engine = BackfillEngine(adapter, checkpoints=checkpoints, clock=clock)
        with pytest.raises(StorageError, match="Контрольная точка"):
            engine.run(job.model_copy(update={"resume_id": first.resume_id}))


def csv_fixture(tmp_path, symbol, resolution, body=None):
    name = {"BTC/USD": "XBTUSD", "ETH/USD": "ETHUSD", "SOL/USD": "SOLUSD"}[symbol]
    minutes = {Resolution.MINUTE: 1, Resolution.HOURLY: 60, Resolution.DAILY: 1440}[resolution]
    path = tmp_path / f"{name}_{minutes}.csv"
    start = int(START.timestamp())
    data = (
        body
        or (
            f"{start},100.01,105,98,104.125,2.1,10\n"
            f"{start + minutes * 120},104.125,106,100,101.12,3,7\n"
        ).encode()
    )
    path.write_bytes(data)
    return KrakenCSVFixture(
        symbol=symbol,
        resolution=resolution,
        path=path,
        sha256=sha256(data).hexdigest(),
        synthetic=True,
    )


def test_kraken_selected_csv_intervals_enter_existing_pipeline(tmp_path):
    fixtures = (
        csv_fixture(tmp_path, "BTC/USD", Resolution.MINUTE),
        csv_fixture(tmp_path, "ETH/USD", Resolution.HOURLY),
        csv_fixture(tmp_path, "SOL/USD", Resolution.DAILY),
    )
    adapter = KrakenFixtureAdapter(fixtures, clock=clock)
    with DuckDBStorage(tmp_path / "candles.duckdb", clock=clock) as storage:
        for i, (fixture, period) in enumerate(
            zip(
                fixtures,
                (timedelta(minutes=1), timedelta(hours=1), DAY),
                strict=True,
            )
        ):
            job = BackfillRequest(
                market=adapter.market_mapping,
                instruments=(fixture.symbol,),
                data_type=MarketDataType.MARKET_BAR,
                resolution=fixture.resolution,
                interval=TimeRange(start=START, end=START + period * 3),
                mode=CollectionMode.PERSIST,
                request_budget=4,
                batch_size=3,
            )
            engine = BackfillEngine(
                adapter,
                storage=storage,
                checkpoints=CheckpointStore(tmp_path / f"jobs-{i}"),
                clock=clock,
            )
            outcome = engine.run(job)
            assert outcome.observations_stored == 2
            assert outcome.status == BackfillStatus.PARTIAL
            assert outcome.gaps[0].interval.start == START + period
            assert engine.run(job).duplicate_count == 2
        rows = storage.read_bars()
        assert {bar.timeframe for bar in rows} == set(Resolution)
        assert all(bar.available_at == NOW for bar in rows)
        assert len(rows) == 6


def test_kraken_hash_size_and_conflicting_duplicates(tmp_path):
    start = int(START.timestamp())
    conflicting = (f"{start},1,2,1,2,3,1\n{start},1,2,1,1,3,1\n").encode()
    fixture = csv_fixture(tmp_path, "BTC/USD", Resolution.MINUTE, conflicting)
    adapter = KrakenFixtureAdapter((fixture,), clock=clock)
    request = MarketBarRequest(
        market=adapter.market_mapping,
        symbol=fixture.symbol,
        timeframe=fixture.resolution,
        start=START,
        end=START + timedelta(minutes=2),
        limit=2,
    )
    with pytest.raises(SchemaMismatchError):
        adapter.fetch_bars(request)
    bounded = KrakenFixtureAdapter(
        (fixture,), limits=KrakenFixtureLimits(max_file_bytes=1), clock=clock
    )
    with pytest.raises(InvalidResponseError):
        bounded.fetch_bars(request)
    fixture.path.write_bytes(b"changed")
    result = Collector(adapter, clock=clock).collect(CollectionRequest(bar_request=request))
    assert result.status == CollectionStatus.FAILED
