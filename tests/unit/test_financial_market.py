"""Offline checks for public spot market data and mixed-market Silver storage."""

from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal

import ccxt
import duckdb
import pytest
from pydantic import ValidationError

from quantcore.adapters.base import (
    MarketBarRequest,
    MarketDataAdapter,
    MarketRequest,
    SnapshotRequest,
)
from quantcore.adapters.crypto.adapter import CCXTMarketAdapter
from quantcore.adapters.crypto.config import CCXTSettings
from quantcore.adapters.crypto.kraken import KrakenExact
from quantcore.adapters.synthetic import SyntheticAdapter
from quantcore.collector.collector import Collector
from quantcore.collector.errors import ErrorCategory
from quantcore.collector.models import CollectionMode, CollectionRequest, CollectionStatus
from quantcore.core.bars import MarketBar
from quantcore.core.enums import DataPermission, Resolution, SnapshotStatus, SourceType
from quantcore.core.errors import SchemaMismatchError
from quantcore.storage.base import (
    SaveStatus,
    StorageError,
    StorageFilter,
    StoragePolicyError,
    StoragePrecisionError,
)
from quantcore.storage.duckdb import DuckDBStorage

OPEN = datetime(2026, 12, 15, 12, tzinfo=UTC)
HOUR = timedelta(hours=1)
PRICE = "1234.123456789012345678"
SYMBOL = "MOCK/USD"


def row(open_time=OPEN, close=PRICE):
    return [int(open_time.timestamp()) * 1000, PRICE, "1500", "1200", close, "0.000000000000000001"]


class MockExchange:
    id = "kraken"
    has = {"fetchOHLCV": True}
    timeframes = {"1h": 60, "1d": 1440}
    last_response_headers = None

    def __init__(self) -> None:
        self.catalog_calls = 0
        self.calls = []
        self.rows = [row()]
        self.error = None
        self.closed = False

    def load_markets(self):
        self.catalog_calls += 1
        return {SYMBOL: {"id": "MOCKUSD", "base": "MOCK", "quote": "USD", "spot": True}}

    def fetch_ohlcv(self, symbol, timeframe, since, limit):
        self.calls.append((symbol, timeframe, since, limit))
        if self.error:
            raise self.error
        return self.rows

    def fetch_status(self):
        return {"status": "ok"}

    def close(self):
        self.closed = True


@pytest.fixture
def market():
    moments = [OPEN + timedelta(minutes=5)]
    exchange = MockExchange()
    adapter = CCXTMarketAdapter(
        CCXTSettings(_env_file=None, symbols=(SYMBOL,), timeframes=("1h", "1d")),
        exchange=exchange,
        clock=lambda: moments[0],
    )
    return adapter, exchange, moments


def request(adapter, **values):
    return MarketBarRequest(
        **{
            "market": adapter.market_mapping,
            "symbol": SYMBOL,
            "timeframe": "1h",
            "limit": 4,
            **values,
        }
    )


def test_catalog_normalization_and_clock(market):
    adapter, exchange, times = market
    catalog = adapter.get_instruments(MarketRequest(market=adapter.market_mapping))
    instrument = catalog.instruments[0]
    assert (instrument.base_asset, instrument.quote_asset, instrument.symbol) == (
        "MOCK",
        "USD",
        SYMBOL,
    )
    assert catalog.mappings[0].source_instrument_id == "MOCKUSD"
    assert adapter.health_check().available
    assert adapter.get_capabilities().bar_resolutions == {Resolution.HOURLY, Resolution.DAILY}
    result = adapter.fetch_bars(request(adapter))
    (bar,) = result.observations
    assert exchange.catalog_calls == 1
    assert bar.open == Decimal(PRICE) and bar.volume == Decimal("1e-18")
    assert bar.received_at == bar.available_at == times[0]
    assert bar.open_time == OPEN and bar.close_time == OPEN + HOUR and not bar.is_closed
    assert bar.revision is None
    eastern = times[0].astimezone(timezone(timedelta(hours=3)))
    assert (
        MarketBar.model_validate({**dict(bar), "available_at": eastern}).available_at.tzinfo == UTC
    )
    times[0] += HOUR
    assert adapter.fetch_bars(request(adapter)).observations[0].is_closed
    adapter.close()
    assert not exchange.closed  # A caller-injected exchange retains its own lifetime.


def test_kraken_precision_hook_and_owned_transport_close(monkeypatch, market):
    timestamp = int(OPEN.timestamp())
    data = [timestamp, PRICE, PRICE, PRICE, PRICE, "unused-vwap", "0.01", 1]
    normalizer = KrakenExact()
    try:
        assert normalizer.parse_ohlcv(data) == [
            timestamp * 1000,
            PRICE,
            PRICE,
            PRICE,
            PRICE,
            "0.01",
        ]
        next_bar = [timestamp + 3600, *data[1:]]
        assert normalizer.parse_ohlcvs([data, next_bar], limit=2)[1][-1] is False
        assert (
            normalizer.parse_ohlcvs([data, next_bar], since=timestamp * 1000, limit=1)[0][-1]
            is True
        )
        with pytest.raises(ccxt.BadResponse):
            normalizer.parse_ohlcv([*data[:1], 0.1, *data[2:]])
    finally:
        normalizer.close()
    _, exchange, _ = market
    monkeypatch.setattr("quantcore.adapters.crypto.adapter.KrakenExact", lambda _: exchange)
    with CCXTMarketAdapter(CCXTSettings(_env_file=None, symbols=(SYMBOL,))):
        assert not exchange.closed
    assert exchange.closed


@pytest.mark.parametrize(
    "bad_row",
    [
        [int(OPEN.timestamp()) * 1000, 1234.1, "1500", "1200", PRICE, "1"],
        [int(OPEN.timestamp()) * 1000, PRICE, "1100", "1200", PRICE, "1"],
        [int(OPEN.timestamp()) * 1000, PRICE, "1500", "1200", PRICE, "-1"],
        [int((OPEN + timedelta(minutes=1)).timestamp()) * 1000, PRICE, "1500", "1200", PRICE, "1"],
    ],
)
def test_invalid_ohlcv(market, bad_row):
    adapter, exchange, _ = market
    exchange.rows = [bad_row]
    with pytest.raises(SchemaMismatchError):
        adapter.fetch_bars(request(adapter))


def test_history_gaps_ranges_and_empty(market):
    adapter, exchange, moments = market
    moments[0] = OPEN + HOUR * 5
    exchange.rows = [row(OPEN), row(OPEN + HOUR * 2), row(OPEN + HOUR * 3)]
    result = adapter.fetch_bars(request(adapter, start=OPEN, end=OPEN + HOUR * 3))
    assert result.status == SnapshotStatus.PARTIAL
    assert [bar.open_time for bar in result.observations] == [OPEN, OPEN + HOUR * 2]
    assert result.quality_issues[0].issue_type == "OHLCV_COVERAGE_GAP"
    assert result.response.records_received == 3 and result.response.records_rejected == 1
    assert exchange.calls == [(SYMBOL, "1h", int(OPEN.timestamp()) * 1000, 4)]
    exchange.rows = []
    assert adapter.fetch_bars(request(adapter)).status == SnapshotStatus.EMPTY
    expired = adapter.fetch_bars(request(adapter, start=OPEN - HOUR, end=OPEN))
    assert expired.status == SnapshotStatus.PARTIAL and not expired.observations
    with pytest.raises(ValidationError):
        request(adapter, start=OPEN + timedelta(minutes=1), end=OPEN + HOUR)


@pytest.mark.parametrize(
    ("error", "category", "retryable"),
    [
        (ccxt.RateLimitExceeded, ErrorCategory.RATE_LIMIT, True),
        (ccxt.RequestTimeout, ErrorCategory.SOURCE_UNAVAILABLE, True),
        (ccxt.AuthenticationError, ErrorCategory.AUTHENTICATION, False),
    ],
)
def test_network_errors_are_safe(market, error, category, retryable, caplog):
    adapter, exchange, times = market
    exchange.error = error("sensitive exception payload")
    exchange.last_response_headers = {"Retry-After": "17"}
    run = Collector(adapter, clock=lambda: times[0]).collect(
        CollectionRequest(bar_request=request(adapter))
    )
    assert run.status == CollectionStatus.FAILED
    assert run.error_category == category and run.retryable == retryable
    assert run.retry_after == (timedelta(seconds=17) if error == ccxt.RateLimitExceeded else None)
    assert "sensitive" not in run.model_dump_json() + caplog.text


def test_real_source_is_memory_only_under_unknown_policy(market, tmp_path):
    adapter, _, times = market

    def clock():
        return times[0]

    path = tmp_path / "market.duckdb"
    storage = DuckDBStorage(path, clock=clock)
    ctx = Collector(adapter, storage=storage, clock=clock)
    spec = request(adapter)
    dry = ctx.collect(CollectionRequest(bar_request=spec))
    assert dry.status == CollectionStatus.SUCCESS and dry.records_validated == dry.bars_open == 1
    assert dry.records_saved is None
    blocked = ctx.collect(CollectionRequest(bar_request=spec, mode=CollectionMode.PERSIST))
    assert blocked.status == CollectionStatus.POLICY_BLOCKED and not path.exists()
    with DuckDBStorage(path, clock=clock) as storage:
        with pytest.raises(StoragePolicyError):
            storage.save_bars(adapter.fetch_bars(spec))
        assert not storage.read_bars()


class SyntheticBars(MarketDataAdapter):
    """Reuse the normalized test feed with a separate synthetic identity and explicit policy."""

    def __init__(self, adapter):
        self.adapter = adapter
        self._source = adapter.source.model_copy(
            update={
                "source_id": "synthetic-spot",
                "source_key": "synthetic-spot",
                "source_type": SourceType.SYNTHETIC,
                "name": "Synthetic spot",
            }
        )
        self.market_mapping = adapter.market_mapping.model_copy(
            update={
                "source_id": self.source.source_id,
                "source_market_mapping_id": "synthetic-spot",
            }
        )
        self.policy = adapter.usage_policy.model_copy(
            update={
                "source_id": self.source.source_id,
                "usage_policy_id": "synthetic-spot-allowed",
                "normalized_storage_allowed": DataPermission.ALLOWED,
                "historical_archive_allowed": DataPermission.ALLOWED,
                "export_allowed": DataPermission.ALLOWED,
                "evidence_reference": ("SYNTHETIC",),
            }
        )

    @property
    def source(self):
        return self._source

    def fetch_bars(self, spec):
        original = self.adapter.fetch_bars(
            spec.model_copy(update={"market": self.adapter.market_mapping})
        )
        provenance = original.provenance.model_copy(
            update={
                "source_id": self.source.source_id,
                "source_type": SourceType.SYNTHETIC,
                "source_market_mapping_id": self.market_mapping.source_market_mapping_id,
                "usage_policy_id": self.policy.usage_policy_id,
            }
        )
        market_mapping_id = self.market_mapping.source_market_mapping_id
        catalog = original.catalog.model_copy(
            update={
                "market": self.market_mapping,
                "source_type": SourceType.SYNTHETIC,
                "mappings": tuple(
                    mapping.model_copy(
                        update={
                            "source_id": self.source.source_id,
                            "source_market_mapping_id": market_mapping_id,
                        }
                    )
                    for mapping in original.catalog.mappings
                ),
            }
        )
        return original.model_copy(
            update={
                "market": self.market_mapping,
                "source_type": SourceType.SYNTHETIC,
                "usage_policy": self.policy,
                "provenance": provenance,
                "catalog": catalog,
                "observations": tuple(
                    bar.model_copy(
                        update={
                            "source_id": self.source.source_id,
                            "provenance": provenance,
                        }
                    )
                    for bar in original.observations
                ),
            }
        )


def test_mixed_markets_versions_migration_and_parquet(tmp_path, market):
    crypto, exchange, times = market
    synthetic = SyntheticBars(crypto)
    path = tmp_path / "market.duckdb"
    auction = SyntheticAdapter(observed_at=OPEN)

    def clock():
        return times[0]

    with DuckDBStorage(path, clock=clock) as storage:
        written = Collector(auction, storage=storage, clock=clock).collect(
            CollectionRequest(
                snapshot_request=SnapshotRequest(market=auction.market_mapping),
                mode=CollectionMode.PERSIST,
            )
        )
        assert written.records_saved == 3
    # Reconstruct a populated v1 file by removing only the two additive v2 tables.
    with duckdb.connect(str(path)) as old:
        old.execute("DROP TABLE bar_deliveries; DROP TABLE market_bars")
        old.execute("UPDATE schema_metadata SET version = 1")
    spec = request(synthetic)
    run_spec = CollectionRequest(bar_request=spec, mode=CollectionMode.PERSIST)
    before_close = times[0]
    with DuckDBStorage(path, clock=clock) as storage:
        ctx = Collector(synthetic, storage=storage, clock=clock)
        assert len(storage.read_observations()) == 3
        first = ctx.collect(run_spec)
        assert first.records_saved == first.bars_open == 1
        (initial_version,) = storage.read_bars()
        assert initial_version.provenance.run_id == first.run_id
        assert initial_version.open == Decimal(PRICE) and initial_version.revision == 1
        duplicate = ctx.collect(run_spec)
        assert duplicate.save_status == SaveStatus.DUPLICATE and duplicate.duplicate_count == 1
        times[0] += HOUR
        closed = ctx.collect(run_spec)
        assert closed.records_saved == closed.revision_count == closed.bars_closed == 1
        assert storage.read_bars()[0].revision == 2 and storage.read_bars()[0].is_closed
        assert storage.read_bars(StorageFilter(as_of=before_close)) == (initial_version,)
        times[0] += timedelta(minutes=1)
        exchange.rows = [row(close="1300")]
        assert ctx.collect(run_spec).revision_count == 1
        export = tmp_path / "bars.parquet"
        assert storage.export_bars_parquet(export) == 1
        assert storage.read_bars(StorageFilter(source_id=auction.source.source_id)) == ()
        assert storage.read_observations(StorageFilter(source_id=synthetic.source.source_id)) == ()
    with DuckDBStorage(path, clock=clock) as reopened:
        (current,) = reopened.read_bars()
        assert current.revision == 3 and current.close == Decimal("1300")
        assert len(reopened.read_observations()) == 3
    with duckdb.connect() as verify:
        assert verify.execute(
            "SELECT open, volume, revision, open_time = ?::TIMESTAMPTZ FROM read_parquet(?)",
            [OPEN, str(export)],
        ).fetchone() == (Decimal(PRICE), Decimal("1e-18"), 3, True)
    with duckdb.connect(str(path), read_only=True) as db:
        assert db.execute("SELECT version FROM schema_metadata").fetchone() == (2,)
        assert db.execute("SELECT count(*) FROM market_bars").fetchone() == (3,)


def test_same_delivery_replay_and_policy_applies_to_parquet(tmp_path, market):
    adapter, _, times = market
    synthetic = SyntheticBars(adapter)
    spec = request(synthetic)
    first = synthetic.fetch_bars(spec)
    with DuckDBStorage(tmp_path / "market.duckdb", clock=lambda: times[0]) as storage:
        assert storage.save_bars(first).observations_written == 1
        assert storage.save_bars(first).duplicates == 1
        synthetic.policy = synthetic.policy.model_copy(
            update={
                "usage_policy_id": "synthetic-local-only",
                "export_allowed": DataPermission.PROHIBITED,
            }
        )
        assert storage.save_bars(synthetic.fetch_bars(spec)).duplicates == 1
        path = tmp_path / "blocked.parquet"
        with pytest.raises(StoragePolicyError):
            storage.export_bars_parquet(path)
        assert not path.exists()


def test_precision_failure_keeps_previous_versions(tmp_path, market):
    adapter, exchange, times = market
    synthetic = SyntheticBars(adapter)
    spec = request(synthetic)
    with DuckDBStorage(tmp_path / "market.duckdb", clock=lambda: times[0]) as storage:
        storage.save_bars(synthetic.fetch_bars(spec))
        exchange.rows = [row(close="1234.1234567890123456789")]
        with pytest.raises(StoragePrecisionError):
            storage.save_bars(synthetic.fetch_bars(spec))
        assert storage.read_bars()[0].revision == 1


def test_bar_transaction_rolls_back_after_writing_then_retries(tmp_path, market, monkeypatch):
    from quantcore.storage import duckdb as storage_module

    adapter, exchange, times = market
    synthetic = SyntheticBars(adapter)
    spec = request(synthetic)
    write_versions = storage_module.save_bar_versions

    def fail_after_write(*args):
        write_versions(*args)
        raise duckdb.TransactionException("synthetic transaction failure")

    with DuckDBStorage(tmp_path / "market.duckdb", clock=lambda: times[0]) as storage:
        storage.save_bars(synthetic.fetch_bars(spec))
        exchange.rows = [row(close="1300")]
        candidate = synthetic.fetch_bars(spec)
        with monkeypatch.context() as patch:
            patch.setattr(storage_module, "save_bar_versions", fail_after_write)
            with pytest.raises(StorageError):
                storage.save_bars(candidate)
        assert storage.read_bars()[0].revision == 1
        assert storage.save_bars(candidate).new_revisions == 1
        assert storage.read_bars()[0].revision == 2


def test_daily_bars_are_separate_series(tmp_path, market):
    adapter, exchange, times = market
    times[0] = OPEN + HOUR * 2
    exchange.rows = [row(OPEN.replace(hour=0))]
    synthetic = SyntheticBars(adapter)
    with DuckDBStorage(tmp_path / "market.duckdb", clock=lambda: times[0]) as storage:
        storage.save_bars(synthetic.fetch_bars(request(synthetic, timeframe="1d")))
        storage.save_bars(synthetic.fetch_bars(request(synthetic, timeframe="1h")))
        hourly, daily = sorted(storage.read_bars(), key=lambda bar: bar.close_time)
    assert hourly.timeframe == Resolution.HOURLY and hourly.is_closed
    assert daily.timeframe == Resolution.DAILY and not daily.is_closed
    assert hourly.open_time == daily.open_time
    assert hourly.revision == daily.revision == 1
