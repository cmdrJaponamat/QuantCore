"""Offline checks for public spot market data and mixed-market Silver storage."""

from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal
from hashlib import sha256
from json import dumps, loads
from pathlib import Path

import ccxt
import duckdb
import pytest
from pydantic import ValidationError

from quantcore.adapters.base import (
    MarketBarRequest,
    MarketBarResult,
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
from quantcore.core.bars import (
    BarInput,
    BarInputKind,
    BarOrigin,
    MarketBar,
    PriceSemantics,
    StandardPriceMetric,
)
from quantcore.core.enums import (
    Completeness,
    DataPermission,
    InstrumentType,
    Resolution,
    SnapshotStatus,
    SourceType,
)
from quantcore.core.errors import SchemaMismatchError
from quantcore.core.models import Instrument, InstrumentVariant
from quantcore.storage import bar_migration
from quantcore.storage.base import (
    BarFilter,
    SaveStatus,
    StorageConflictError,
    StorageError,
    StorageFilter,
    StoragePolicyError,
    StoragePrecisionError,
)
from quantcore.storage.duckdb import DuckDBStorage
from quantcore.storage.schema import SCHEMA_VERSION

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
        assert db.execute("SELECT version FROM schema_metadata").fetchone() == (SCHEMA_VERSION,)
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


def synthetic_series(feed, symbol, **updates):
    result = feed.fetch_bars(request(feed))
    base, quote = symbol.split("/")
    item = Instrument(
        instrument_id=f"synthetic:{symbol}",
        instrument_type=InstrumentType.SPOT_PAIR if base != "ITEM" else InstrumentType.GAME_ITEM,
        namespace="synthetic",
        instrument_key=symbol,
        unit_of_measure=base,
        symbol=symbol,
        base_asset=base,
        quote_asset=quote,
        price_domain=updates.get("price_domain", "POSITIVE"),
    )
    variant_id = updates.get("instrument_variant_id")
    variants = (
        (
            InstrumentVariant(
                instrument_variant_id=variant_id,
                instrument_id=item.instrument_id,
                variant_namespace=item.namespace,
                variant_key=variant_id,
            ),
        )
        if variant_id
        else ()
    )
    catalog = result.catalog.model_copy(
        update={"instruments": (item,), "variants": variants, "mappings": ()}
    )
    bar = MarketBar.model_validate(
        {
            **dict(result.observations[0]),
            "instrument_id": item.instrument_id,
            "quote_currency": quote,
            "volume_unit": item.unit_of_measure,
            **updates,
        }
    )
    return MarketBarResult.model_validate(
        {**dict(result), "symbol": symbol, "catalog": catalog, "observations": (bar,)}
    )


def bar_input(bar, policy):
    return BarInput(
        observation_id=bar.observation_id,
        revision=bar.revision,
        provenance=bar.provenance,
        available_at=bar.available_at,
        usage_policy=policy,
    )


def test_independent_price_series_and_exact_parquet(tmp_path, market):
    crypto, _, times = market
    feed = SyntheticBars(crypto)
    feed.policy = feed.policy.model_copy(update={"derived_data_allowed": DataPermission.ALLOWED})
    times[0] = OPEN + HOUR
    trade = synthetic_series(feed, "BTC/USD", volume=Decimal("1e-18"))
    zero = synthetic_series(feed, "ETH/EUR", volume=Decimal(0))
    offer = {
        "price_semantics": PriceSemantics.OFFER_BASED,
        "volume": None,
        "volume_unit": None,
        "aggregation_method": "observed_ohlc",
        "aggregation_version": "1",
    }
    minimum = synthetic_series(
        feed,
        "ITEM/COPPER",
        **offer,
        price_metric=StandardPriceMetric.MINIMUM_OFFER,
        coverage=Decimal("0.5"),
        completeness=Completeness.PARTIAL,
        observation_count=3,
    )
    median = synthetic_series(
        feed, "ITEM/COPPER", **offer, price_metric=StandardPriceMetric.MEDIAN_OFFER
    )
    one = synthetic_series(
        feed,
        "ITEM/COPPER",
        **offer,
        price_metric="auction.custom-price",
        instrument_variant_id="item:variant-a",
        observation_count=1,
        open="25",
        high="25",
        low="25",
        close="25",
    )
    calculated = synthetic_series(
        feed,
        "ITEM/COPPER",
        **{**offer, "aggregation_method": "provider_ohlc"},
        price_metric=StandardPriceMetric.MINIMUM_OFFER,
    )
    item_trade = synthetic_series(
        feed,
        "ITEM/COPPER",
        price_metric="auction.custom-price",
        instrument_variant_id="item:variant-a",
        aggregation_method="observed_ohlc",
        aggregation_version="1",
    )
    spec = BarFilter(
        price_metric=StandardPriceMetric.MINIMUM_OFFER, aggregation_method="observed_ohlc"
    )
    export = tmp_path / "series.parquet"
    with DuckDBStorage(tmp_path / "series.db", clock=lambda: times[0]) as storage:
        for result in (trade, zero, minimum, median, one, calculated, item_trade):
            assert storage.save_bars(result).observations_written == 1
        assert storage.save_bars(minimum).status == SaveStatus.DUPLICATE
        before = times[0]
        times[0] += timedelta(seconds=1)
        revised = synthetic_series(
            feed,
            "ITEM/COPPER",
            **{**offer, "aggregation_version": "2"},
            price_metric=StandardPriceMetric.MINIMUM_OFFER,
            coverage=Decimal("0.75"),
            completeness=Completeness.PARTIAL,
            observation_count=4,
        )
        assert storage.save_bars(revised).new_revisions == 1
        rows = storage.read_bars()
        assert len(rows) == 7 and all(bar.is_closed for bar in rows)
        (old,) = storage.read_bars(BarFilter(**spec.model_dump(exclude={"as_of"}), as_of=before))
        (current,) = storage.read_bars(spec)
        assert old.coverage == Decimal("0.5") and old.revision == 1
        assert current.coverage == Decimal("0.75") and current.revision == 2
        variants = storage.read_bars(BarFilter(instrument_variant_id="item:variant-a"))
        assert {bar.price_semantics for bar in variants} == {
            PriceSemantics.OFFER_BASED,
            PriceSemantics.TRADE_BASED,
        }
        (offer_variant,) = (
            bar for bar in variants if bar.price_semantics == PriceSemantics.OFFER_BASED
        )
        assert offer_variant.low == offer_variant.high == Decimal(25)
        assert storage.export_bars_parquet(export) == 7
    with duckdb.connect() as verify:
        assert verify.execute(
            """
            SELECT volume, volume_unit, open, observation_count, completeness
            FROM read_parquet(?) WHERE quote_currency = 'USD'
            """,
            [str(export)],
        ).fetchone() == (Decimal("1e-18"), "BTC", Decimal(PRICE), None, "UNKNOWN")
        assert verify.execute(
            "SELECT count(*) FILTER (WHERE volume IS NULL), count(*) FILTER (WHERE volume = 0), "
            "count(DISTINCT bar_id) FROM read_parquet(?)",
            [str(export)],
        ).fetchone() == (4, 1, 7)
        assert verify.execute(
            "SELECT coverage, completeness FROM read_parquet(?) WHERE revision = 2", [str(export)]
        ).fetchone() == (Decimal("0.75"), "PARTIAL")


@pytest.mark.parametrize(
    "updates",
    [
        {"observation_count": 1},
        {"observation_count": 0},
        {"coverage": "1.1"},
        {"price_metric": StandardPriceMetric.MINIMUM_OFFER},
        {"volume_unit": None},
        {"open_time": OPEN + timedelta(seconds=1)},
        {"available_at": OPEN},
        {"close_time": datetime(2026, 12, 15, 13)},
        {"aggregation_version": "1"},
    ],
)
def test_inconsistent_bar_metadata_rejected(market, updates):
    crypto, _, _ = market
    bar = crypto.fetch_bars(request(crypto)).observations[0]
    with pytest.raises(ValidationError):
        MarketBar.model_validate({**dict(bar), **updates})


def test_adapter_result_rejects_mixed_price_series(market):
    crypto, _, _ = market
    feed = SyntheticBars(crypto)
    result = synthetic_series(feed, "BTC/USD")
    bar = result.observations[0]
    other = bar.model_copy(
        update={
            "open_time": bar.open_time - HOUR,
            "close_time": bar.close_time - HOUR,
            "price_metric": "venue.other-execution-metric",
        }
    )
    with pytest.raises(ValidationError):
        MarketBarResult.model_validate({**dict(result), "observations": (bar, other)})


def test_derived_bar_inherits_input_permissions_and_expiry(monkeypatch, tmp_path, market):
    crypto, _, times = market
    feed = SyntheticBars(crypto)
    original = feed.fetch_bars(request(feed))
    feed.policy = feed.policy.model_copy(update={"derived_data_allowed": DataPermission.ALLOWED})
    upstream = original.usage_policy.__class__.model_validate(
        {
            **original.usage_policy.model_dump(),
            "usage_policy_id": "permitted-input",
            "verification_status": "VERIFIED",
            "verified_at": times[0],
            "derived_data_allowed": DataPermission.ALLOWED,
            "export_allowed": DataPermission.PROHIBITED,
        }
    )
    origin = original.provenance.model_copy(
        update={"usage_policy_id": upstream.usage_policy_id, "response_id": "permitted-input"}
    )
    input_ref = BarInput(
        observation_id="observed-price-1",
        kind=BarInputKind.EXTERNAL,
        revision=2,
        provenance=origin,
        available_at=origin.received_at,
        usage_policy=upstream,
    )

    def derived(item):
        return synthetic_series(
            feed,
            "ITEM/COPPER",
            price_semantics=PriceSemantics.OFFER_BASED,
            price_metric=StandardPriceMetric.MINIMUM_OFFER,
            volume=None,
            volume_unit=None,
            aggregation_method="observed_ohlc",
            aggregation_version="1",
            inputs=(item,),
        )

    def with_policy(key, **updates):
        policy = upstream.model_copy(update={"usage_policy_id": key, **updates})
        return input_ref.model_copy(
            update={
                "usage_policy": policy,
                "provenance": origin.model_copy(
                    update={"usage_policy_id": key, "response_id": key}
                ),
            }
        )

    allowed = derived(with_policy("exportable-input", export_allowed=DataPermission.ALLOWED))
    restricted = derived(input_ref)
    denied = derived(with_policy("unknown-derivation", derived_data_allowed=DataPermission.UNKNOWN))
    limited = derived(with_policy("bounded-input", allowed_retention_period=HOUR))
    path = tmp_path / "export.parquet"
    with DuckDBStorage(tmp_path / "derived.db", clock=lambda: times[0]) as storage:
        with pytest.raises(StoragePolicyError, match="не зарегистрировано"):
            storage.save_bars(allowed)
        storage.register_external_bar_input(allowed.observations[0].inputs[0])
        storage.register_external_bar_input(input_ref)
        storage.register_external_bar_input(input_ref)
        with pytest.raises(StoragePolicyError):
            storage.register_external_bar_input(limited.observations[0].inputs[0])
        assert storage.save_bars(allowed).observations_written == 1
        assert storage.export_bars_parquet(path) == 1
        with duckdb.connect() as verify:
            policies, lineage = verify.execute(
                "SELECT applicable_policies, inputs FROM read_parquet(?)", [str(path)]
            ).fetchone()
        assert {policy["usage_policy_id"] for policy in loads(policies)} == {
            feed.policy.usage_policy_id,
            "exportable-input",
        }
        assert loads(lineage)[0]["observation_id"] == input_ref.observation_id
        for rejected in (denied, limited):
            with pytest.raises(StoragePolicyError):
                storage.save_bars(rejected)

        def fetch_denied(spec):
            provenance = denied.provenance.model_copy(update={"run_id": spec.run_id})
            bar = denied.observations[0].model_copy(update={"provenance": provenance})
            return denied.model_copy(update={"observations": (bar,), "provenance": provenance})

        monkeypatch.setattr(feed, "fetch_bars", fetch_denied)
        runner = Collector(feed, storage=storage, clock=lambda: times[0])
        for mode in (CollectionMode.DRY_RUN, CollectionMode.PERSIST):
            rejected = runner.collect(
                CollectionRequest(bar_request=request(feed, symbol="ITEM/COPPER"), mode=mode)
            )
            assert rejected.status == CollectionStatus.POLICY_BLOCKED
        assert storage.save_bars(restricted).new_revisions == 1
        (bar,) = storage.read_bars()
        assert bar.inputs == (input_ref,) and bar.calculation_origin == BarOrigin.QUANTCORE
        nested = derived(bar_input(bar, feed.policy))
        # Isolate the next hop in a new series so that it does not depend on its own identity.
        nested_bar = nested.observations[0].model_copy(update={"aggregation_method": "nested"})
        nested = nested.model_copy(update={"observations": (nested_bar,)})
        assert storage.save_bars(nested).observations_written == 1
        with pytest.raises(StoragePolicyError):
            storage.export_bars_parquet(
                tmp_path / "nested-blocked.parquet", BarFilter(aggregation_method="nested")
            )
        with pytest.raises(StoragePolicyError):
            storage.export_bars_parquet(tmp_path / "blocked.parquet")
        assert not (tmp_path / "blocked.parquet").exists()
        future_input = input_ref.model_copy(update={"available_at": times[0] + HOUR})
        with pytest.raises(ValidationError):
            derived(future_input)


def test_registered_bar_input_cannot_be_relabelled_with_a_permissive_policy(tmp_path, market):
    crypto, _, times = market
    feed = SyntheticBars(crypto)
    original = feed.fetch_bars(request(feed))
    with DuckDBStorage(tmp_path / "lineage.duckdb", clock=lambda: times[0]) as storage:
        storage.save_bars(original)
        assert original.usage_policy.derived_data_allowed != DataPermission.ALLOWED
        feed.policy = feed.policy.model_copy(
            update={
                "usage_policy_id": "permissive-override",
                "derived_data_allowed": DataPermission.ALLOWED,
            }
        )
        (stored,) = storage.read_bars()
        item = bar_input(stored, original.usage_policy).model_copy(
            update={
                "provenance": stored.provenance.model_copy(
                    update={"usage_policy_id": feed.policy.usage_policy_id}
                ),
                "usage_policy": feed.policy,
            }
        )
        derived = synthetic_series(
            feed,
            "ITEM/COPPER",
            price_semantics=PriceSemantics.OFFER_BASED,
            price_metric=StandardPriceMetric.MINIMUM_OFFER,
            volume=None,
            volume_unit=None,
            aggregation_method="observed_ohlc",
            aggregation_version="1",
            inputs=(item,),
        )
        with pytest.raises(StoragePolicyError, match="политикой доставки"):
            storage.save_bars(derived)
        assert len(storage.read_bars()) == 1


def v2_hash(value, *, encode_dates=False):
    default = str if encode_dates else None
    return sha256(
        dumps(value, ensure_ascii=False, sort_keys=True, default=default).encode()
    ).hexdigest()


def make_legacy_bars(path, results):
    """Project the TEST-012 fixture into its original schema and delivery identities."""
    ddl = (Path(__file__).parents[1] / "fixtures" / "market_bars_v2.sql").read_text()
    with duckdb.connect(str(path)) as db:
        db.execute("""
            CREATE TEMP TABLE bars_v3 AS FROM market_bars;
            CREATE TEMP TABLE deliveries_v3 AS FROM bar_deliveries;
            DROP TABLE bar_deliveries;
            DROP TABLE market_bars;
        """)
        db.execute(ddl)
        for result in results:
            bar = result.observations[0]
            m = result.market
            response = result.response
            legacy_id = v2_hash(
                (
                    bar.source_id,
                    m.source_market_namespace,
                    m.source_region,
                    m.source_market_id,
                    bar.instrument_id,
                    bar.timeframe,
                    bar.open_time,
                ),
                encode_dates=True,
            )
            link = db.execute(
                "SELECT bar_id, revision FROM deliveries_v3 "
                "WHERE source_id = ? AND response_id = ?",
                [bar.source_id, response.response_id],
            ).fetchone()
            version_fingerprint = db.execute(
                "SELECT content_fingerprint FROM bars_v3 WHERE bar_id = ? AND revision = ?", link
            ).fetchone()[0]
            delivery = v2_hash(
                (
                    "MARKET_BAR",
                    [(legacy_id, version_fingerprint, bar.available_at.isoformat())],
                    result.model_dump(
                        mode="json", exclude={"observations", "response", "provenance"}
                    ),
                    response.model_dump_json(
                        exclude={"raw_body", "raw_reference", "raw_checksum", "bronze_archive_id"}
                    ),
                    result.provenance.model_dump_json(exclude={"raw_checksum"}),
                )
            )
            db.execute(
                """
                INSERT INTO market_bars
                SELECT ? AS bar_id, revision, source_id, market_segment_id,
                       source_market_mapping_id, instrument_id, timeframe,
                       open_time, close_time, open, high, low, close,
                       volume, quote_currency, volume_unit, is_closed, first_response_id,
                       available_at, content_fingerprint
                FROM bars_v3 WHERE bar_id = ? AND revision = ?
                ON CONFLICT DO NOTHING
            """,
                [legacy_id, *link],
            )
            db.execute(
                "INSERT INTO bar_deliveries VALUES (?, ?, ?, ?)",
                [bar.source_id, response.response_id, legacy_id, link[1]],
            )
            db.execute(
                "UPDATE source_responses SET delivery_fingerprint = ? "
                "WHERE source_id = ? AND response_id = ?",
                [delivery, bar.source_id, response.response_id],
            )
        db.execute("UPDATE schema_metadata SET version = 2")
        return db.execute(
            "SELECT bar_id, revision, source_id, available_at FROM market_bars ORDER BY 1, 2"
        ).fetchall()


def test_v2_migration_rollback_replay_and_new_revision(monkeypatch, tmp_path, market):
    crypto, exchange, times = market
    # Explicit fixture rights apply only to the injected synthetic exchange.
    crypto.usage_policy = crypto.usage_policy.model_copy(
        update={
            "usage_policy_id": "kraken-migration-test-only",
            "normalized_storage_allowed": DataPermission.ALLOWED,
            "historical_archive_allowed": DataPermission.ALLOWED,
            "export_allowed": DataPermission.ALLOWED,
        }
    )
    path = tmp_path / "v2.duckdb"
    before = times[0]
    auction = SyntheticAdapter(observed_at=OPEN)
    unknown_feed = SyntheticBars(crypto)
    with DuckDBStorage(path, clock=lambda: times[0]) as storage:
        storage.save_snapshot(
            auction.fetch_snapshot(SnapshotRequest(market=auction.market_mapping))
        )
        first = crypto.fetch_bars(request(crypto))
        unknown = unknown_feed.fetch_bars(request(unknown_feed))
        storage.save_bars(first)
        storage.save_bars(unknown)
        times[0] += HOUR
        closed = crypto.fetch_bars(request(crypto))
        storage.save_bars(closed)
        observations = storage.read_observations()
    old_rows = make_legacy_bars(path, [first, unknown, closed])

    with monkeypatch.context() as patch:
        patch.setattr(bar_migration, "BARS_DDL", "CREATE TABLE invalid (broken TYPE_NOT_FOUND)")
        with pytest.raises(StorageError):
            DuckDBStorage(path, clock=lambda: times[0]).initialize()
    with duckdb.connect(str(path), read_only=True) as db:
        assert db.execute("SELECT version FROM schema_metadata").fetchone() == (2,)
        assert db.execute("SELECT count(*) FROM bar_deliveries").fetchone() == (3,)

    with DuckDBStorage(path, clock=lambda: times[0]) as storage:
        (historical,) = storage.read_bars(
            StorageFilter(source_id=crypto.source.source_id, as_of=before)
        )
        assert historical.open == Decimal(PRICE) and historical.volume == Decimal("1e-18")
        assert historical.provenance == first.provenance
        assert historical.price_semantics == PriceSemantics.TRADE_BASED
        assert (
            historical.observation_count
            is historical.coverage
            is historical.aggregation_method
            is None
        )
        assert historical.completeness == Completeness.UNKNOWN
        (unclassified,) = storage.read_bars(StorageFilter(source_id=unknown_feed.source.source_id))
        assert unclassified.price_semantics is unclassified.price_metric is None
        assert storage.read_observations() == observations
        assert storage.save_bars(first).status == SaveStatus.DUPLICATE
        with pytest.raises(StorageConflictError):
            storage.save_bars(unknown)
        assert storage.save_bars(crypto.fetch_bars(request(crypto))).status == SaveStatus.DUPLICATE
        times[0] += timedelta(seconds=1)
        exchange.rows = [row(close="1300")]
        assert storage.save_bars(crypto.fetch_bars(request(crypto))).new_revisions == 1
        export = tmp_path / "migrated.parquet"
        assert storage.export_bars_parquet(export) == 2
        with duckdb.connect() as verify:
            assert verify.execute(
                "SELECT policy_id FROM read_parquet(?) WHERE source_id = ?",
                [str(export), crypto.source.source_id],
            ).fetchone() == (crypto.usage_policy.usage_policy_id,)

    with DuckDBStorage(path, clock=lambda: times[0]) as storage:
        assert (
            storage.read_bars(BarFilter(price_semantics=PriceSemantics.TRADE_BASED))[0].revision
            == 3
        )
    with duckdb.connect(str(path), read_only=True) as db:
        assert (
            db.execute(
                "SELECT bar_id, revision, source_id, available_at FROM market_bars "
                "WHERE revision <= 2 ORDER BY 1, 2"
            ).fetchall()
            == old_rows
        )


def test_bar_retention_revisions_and_inherited_response_deadline(tmp_path, market):
    from quantcore.storage.retention import RetentionMode, RetentionStatus

    crypto, exchange, times = market
    feed = SyntheticBars(crypto)
    feed.policy = feed.policy.model_copy(
        update={
            "allowed_retention_period": 2 * HOUR,
            "derived_data_allowed": DataPermission.ALLOWED,
        }
    )
    first = feed.fetch_bars(request(feed))
    now = times[0]
    export = tmp_path / "finite.parquet"
    with DuckDBStorage(
        tmp_path / "bars.db", clock=lambda: times[0], allow_bounded_bars=True
    ) as storage:
        storage.save_bars(first)
        (stored_first,) = storage.read_bars()
        times[0] += timedelta(minutes=10)
        exchange.rows = [row(close="1300")]
        assert storage.save_bars(feed.fetch_bars(request(feed))).new_revisions == 1
        upstream = bar_input(stored_first, first.usage_policy)
        feed.policy = feed.policy.model_copy(
            update={"usage_policy_id": "unbounded-derived-output", "allowed_retention_period": None}
        )
        derived = synthetic_series(
            feed,
            "ITEM/COPPER",
            price_semantics=PriceSemantics.OFFER_BASED,
            price_metric=StandardPriceMetric.MINIMUM_OFFER,
            aggregation_method="observed-ohlc",
            aggregation_version="1",
            volume=None,
            volume_unit=None,
            inputs=(upstream,),
        )
        storage.save_bars(derived)
        assert {bar.expires_at for bar in storage.read_bars()} == {now + 2 * HOUR}
        assert storage.export_bars_parquet(export) == 2
        times[0] = now + 2 * HOUR
        assert storage.read_bars(BarFilter(as_of=now)) == ()
        assert storage.export_bars_parquet(tmp_path / "expired.parquet") == 0
        with pytest.raises(StoragePolicyError):
            storage.get_managed_export(export.name)
        assert storage.retain().expired_records == 9
        cleanup = storage.retain(RetentionMode.EXECUTE)
        assert cleanup.status == RetentionStatus.COMPLETE
        assert cleanup.deleted_records == 9 and cleanup.deleted_files == 1
        with pytest.raises(StoragePolicyError):
            storage.save_bars(feed.fetch_bars(request(feed)))


def test_late_upstream_bound_hides_managed_export(tmp_path, market):
    from quantcore.storage.retention import RetentionMode, RetentionStatus

    crypto, _, times = market
    feed = SyntheticBars(crypto)
    feed.policy = feed.policy.model_copy(update={"derived_data_allowed": DataPermission.ALLOWED})
    export = tmp_path / "derived-late-policy.parquet"
    with DuckDBStorage(
        tmp_path / "bars.db", clock=lambda: times[0], allow_bounded_bars=True
    ) as storage:
        first = feed.fetch_bars(request(feed))
        storage.save_bars(first)
        (stored_first,) = storage.read_bars()
        upstream = bar_input(stored_first, first.usage_policy)
        derived = synthetic_series(
            feed,
            "ITEM/COPPER",
            price_semantics=PriceSemantics.OFFER_BASED,
            price_metric=StandardPriceMetric.MINIMUM_OFFER,
            volume=None,
            volume_unit=None,
            aggregation_method="observed-ohlc",
            aggregation_version="1",
            inputs=(upstream,),
        )
        storage.save_bars(derived)
        (stored_derived,) = storage.read_bars(BarFilter(price_semantics=PriceSemantics.OFFER_BASED))
        next_hop = bar_input(stored_derived, derived.usage_policy)
        transitive = synthetic_series(
            feed,
            "OTHER-ITEM/COPPER",
            price_semantics=PriceSemantics.OFFER_BASED,
            price_metric=StandardPriceMetric.MEDIAN_OFFER,
            volume=None,
            volume_unit=None,
            aggregation_method="observed-ohlc",
            aggregation_version="1",
            inputs=(next_hop,),
        )
        storage.save_bars(transitive)
        assert (
            storage.export_bars_parquet(
                export, BarFilter(price_semantics=PriceSemantics.OFFER_BASED)
            )
            == 2
        )
        feed.policy = feed.policy.model_copy(
            update={"usage_policy_id": "limited-retry", "allowed_retention_period": HOUR}
        )
        assert storage.save_bars(feed.fetch_bars(request(feed))).status == SaveStatus.DUPLICATE
        times[0] += HOUR
        assert storage.read_bars() == ()
        with pytest.raises(StoragePolicyError):
            storage.get_managed_export(export.name)
        assert storage.retain(RetentionMode.EXECUTE).status == RetentionStatus.COMPLETE
        assert not export.exists()


def test_kraken_backfill_clips_window_and_preserves_open_bar(tmp_path, market):
    from quantcore.backfill.checkpoints import CheckpointStore
    from quantcore.backfill.engine import BackfillEngine
    from quantcore.backfill.models import BackfillRequest, BackfillStatus, GapReason, TimeRange
    from quantcore.core.enums import MarketDataType

    crypto, exchange, times = market
    old = OPEN - 722 * HOUR
    spec = BackfillRequest(
        market=crypto.market_mapping,
        instruments=(SYMBOL,),
        data_type=MarketDataType.MARKET_BAR,
        resolution=Resolution.HOURLY,
        interval=TimeRange(start=old, end=OPEN + HOUR),
        mode=CollectionMode.DRY_RUN,
        batch_size=720,
        request_budget=4,
    )

    def rows_in_window(symbol, timeframe, since, limit):
        original_calls.append((symbol, timeframe, since, limit))
        current_start_ms = int(OPEN.timestamp() * 1000)
        if since < current_start_ms:
            # One known older candle and no records for the other intervals.
            return [row(OPEN - HOUR)]
        return [[*row(), False]]

    original_calls = []
    exchange.fetch_ohlcv = rows_in_window
    runner = BackfillEngine(
        crypto, checkpoints=CheckpointStore(tmp_path / "jobs"), clock=lambda: times[0]
    )
    report = runner.run(spec)
    assert report.status == BackfillStatus.PARTIAL
    assert report.requests_performed == 2 and report.provisional_intervals == 1
    assert report.available_range.start == OPEN - HOUR
    assert report.source_window.start == OPEN - 720 * HOUR
    assert report.gaps[0].reason == GapReason.OUTSIDE_SOURCE_WINDOW
    assert original_calls[0][2] == int((OPEN - 720 * HOUR).timestamp() * 1000)

    synthetic = SyntheticBars(crypto)
    synthetic.history_limits = crypto.history_limits
    exchange.fetch_ohlcv = lambda *_: [[*row(), False]]
    with DuckDBStorage(tmp_path / "bars.db", clock=lambda: times[0]) as storage:
        persisted = BackfillEngine(
            synthetic,
            storage=storage,
            checkpoints=CheckpointStore(tmp_path / "synthetic-jobs"),
            clock=lambda: times[0],
        ).run(
            spec.model_copy(
                update={
                    "market": synthetic.market_mapping,
                    "interval": TimeRange(start=OPEN, end=OPEN + HOUR),
                    "mode": CollectionMode.PERSIST,
                    "batch_size": 1,
                }
            )
        )
        assert persisted.status == BackfillStatus.PARTIAL and persisted.observations_stored == 1
        (stored,) = storage.read_bars()
        assert not stored.is_closed and stored.open == Decimal(PRICE)
        assert stored.available_at == times[0]


@pytest.mark.parametrize(
    "domain, price", [("SIGNED", Decimal("-12.500000000000000001")), ("NON_NEGATIVE", Decimal(0))]
)
def test_quality_price_domain_controls_ohlc_without_changing_quantity(
    tmp_path, market, domain, price
):
    from quantcore.core.enums import PriceDomain
    from quantcore.quality.engine import QualityEngine
    from quantcore.quality.models import QualityCode, QualityDecision

    crypto, _, times = market
    feed = SyntheticBars(crypto)
    result = synthetic_series(
        feed,
        "BTC/USD",
        price_domain=PriceDomain(domain),
        open=price,
        high=price,
        low=price,
        close=price,
        volume=Decimal(0),
    )
    bar = result.observations[0]
    with DuckDBStorage(tmp_path / "signed.db", clock=lambda: times[0]) as storage:
        assert storage.save_bars(result).observations_written == 1
        (stored,) = storage.read_bars()
        assert stored.close == price and stored.volume == 0 and stored.price_domain == domain
    legacy = bar.model_copy(update={"price_semantics": None, "price_metric": None, "volume": None})
    assessment = QualityEngine().assess_stored_bar(legacy, times[0])
    assert assessment.decision == QualityDecision.ACCEPTED
    assert QualityCode.UNKNOWN_PRICE_SEMANTICS in {item.code for item in assessment.findings}
    invalid = bar.model_copy(update={"high": bar.low - 1})
    assert QualityEngine().assess_stored_bar(invalid, times[0]).decision == QualityDecision.REJECTED
    with pytest.raises(ValidationError):
        MarketBar.model_validate({**dict(bar), "volume": Decimal(-1)})


def test_v5_quality_migration_preserves_bars_and_observations(tmp_path, market):
    from quantcore.core.enums import PriceDomain

    crypto, _, times = market
    feed = SyntheticBars(crypto)
    path = tmp_path / "v5.db"
    with DuckDBStorage(path, clock=lambda: times[0]) as storage:
        storage.save_bars(feed.fetch_bars(request(feed)))
        before = storage.read_bars()
    with duckdb.connect(str(path)) as old:
        old.execute("""
            DROP TABLE quality_assessments;
            ALTER TABLE market_bars DROP COLUMN price_domain;
            UPDATE schema_metadata SET version = 5;
        """)
    with DuckDBStorage(path, clock=lambda: times[0]) as storage:
        assert storage.read_bars() == before
        assert storage.read_bars()[0].price_domain == PriceDomain.POSITIVE
        assert storage.read_quality() == ()


def test_scheduled_auction_trade_bars_retry_and_retention_share_duckdb(
    tmp_path, market, capsys, caplog
):
    from os import environ
    from resource import RUSAGE_SELF, getrusage
    from time import perf_counter

    from quantcore.adapters.base import SnapshotRequest
    from quantcore.adapters.synthetic import SyntheticHistoryAdapter
    from quantcore.backfill.checkpoints import CheckpointStore
    from quantcore.backfill.engine import BackfillEngine
    from quantcore.backfill.models import BackfillRequest, BackfillStatus, TimeRange
    from quantcore.cli.main import main
    from quantcore.config import Settings
    from quantcore.core.enums import MarketDataType
    from quantcore.core.errors import Operation, RateLimitError
    from quantcore.observability.inspection import Inspector
    from quantcore.observability.logging import OperationalFormatter
    from quantcore.scheduler.engine import Scheduler
    from quantcore.scheduler.models import (
        CollectionJob,
        JobDefinition,
        JobSchedule,
        JobStatus,
        ProviderBudget,
        RateLimit,
        RetentionJob,
        RetryPolicy,
        SchedulerSettings,
    )
    from quantcore.scheduler.operations import collection_executor, retention_executor
    from quantcore.scheduler.state import StateStore
    from quantcore.storage.raw import RawArchive

    crypto, _, moments = market
    moments[0] = OPEN
    finance = SyntheticBars(crypto)
    count = int(environ.get("QUANTCORE_PHASE1_BENCHMARK_ROWS", "12"))
    started = perf_counter()
    usage_start = getrusage(RUSAGE_SELF)
    elapsed = {}
    diagnostics = {}
    write_seconds = []
    schedule_delays = []
    observed = OPEN - timedelta(seconds=2)

    class AuctionFeed(SyntheticHistoryAdapter):
        outage = False
        price_offset = 0

        def fetch_snapshot(self, spec):
            if self.outage:
                raise RateLimitError(
                    source_id=self.source.source_id,
                    operation=Operation.FETCH_SNAPSHOT,
                    retry_after=timedelta(hours=1.5),
                )
            self._requested_at = self._received_at = clock()
            result = super().fetch_snapshot(spec.model_copy(update={"known_snapshot": None}))
            template = result.observations[0]
            rows = tuple(
                template.model_copy(
                    update={
                        "instrument_id": f"phase1-item-{index}",
                        "source_instrument_mapping_id": f"phase1-map-{index}",
                        "minimum_offer_price": Decimal(1000 + index + self.price_offset),
                    }
                )
                for index in range(count)
            )
            response = result.response.model_copy(
                update={
                    "records_received": count,
                    "raw_body": dumps({"SYNTHETIC": True, "count": count}).encode(),
                }
            )
            return result.model_copy(
                update={"catalog": None, "observations": rows, "response": response}
            )

    auction = AuctionFeed(observed_at=observed)
    offers = CollectionJob(source_id=auction.source.source_id, mode="PERSIST", archive_raw=True)
    bars = CollectionJob(
        source_id=finance.source.source_id,
        mode="PERSIST",
        symbol=SYMBOL,
        timeframe="1h",
        limit=1,
    )
    cleanup = RetentionJob()
    config = SchedulerSettings(
        providers={
            provider: ProviderBudget(rate=RateLimit(requests=1, window_seconds=1))
            for provider in ("auction", "spot")
        },
        jobs=(
            JobDefinition(
                job_id="offers",
                execution=offers,
                provider="auction",
                request_limit=1,
                schedule=JobSchedule(interval_seconds=3 * 3600),
                timeout_seconds=30,
                retry=RetryPolicy(
                    max_attempts=2,
                    initial_delay_seconds=5400,
                    max_delay_seconds=5400,
                    budget_seconds=7200,
                ),
            ),
            JobDefinition(
                job_id="trade-bars",
                execution=bars,
                provider="spot",
                request_limit=1,
                schedule=JobSchedule(interval_seconds=2 * 3600),
                timeout_seconds=30,
            ),
            JobDefinition(
                job_id="retention",
                execution=cleanup,
                priority=10,
                schedule=JobSchedule(interval_seconds=3600),
                timeout_seconds=30,
            ),
        ),
    )

    def clock():
        return moments[0]

    state_path = tmp_path / "ops.sqlite"
    database = tmp_path / "shared.duckdb"
    cli_config = tmp_path / "synthetic-inspection.json"
    cli_config.write_text(dumps({"state_path": str(state_path), "storage_path": str(database)}))

    def json_command(*command):
        before = perf_counter()
        assert main(["--config", str(cli_config), "--format", "json", *command]) == 0
        diagnostics[" ".join(command)] = perf_counter() - before
        return loads(capsys.readouterr().out)["data"]

    assert json_command("config", "validate")["state_path"] == str(state_path)
    archive_root = tmp_path / "bronze"
    raw = RawArchive(archive_root, clock=clock)
    target = tmp_path / "expiring.parquet"
    sentinel = tmp_path / "unmanaged.parquet"
    sentinel.write_bytes(b"untouched")

    class TimedStorage(DuckDBStorage):
        def save_snapshot(self, result, **kwargs):
            before = perf_counter()
            try:
                return super().save_snapshot(result, **kwargs)
            finally:
                write_seconds.append(perf_counter() - before)

    def initialize_scheduler(store, state):
        return Scheduler(
            config,
            state,
            {
                "offers": collection_executor(
                    offers, auction, auction.market_mapping, clock=clock, storage=store, raw=raw
                ),
                "trade-bars": collection_executor(
                    bars, finance, finance.market_mapping, clock=clock, storage=store
                ),
                "retention": retention_executor(cleanup, store, raw=raw),
            },
            clock=clock,
            steady=lambda: (clock() - OPEN).total_seconds(),
        )

    def finish(scheduler, label):
        before = perf_counter()
        reports = list(scheduler.tick())
        while scheduler.in_flight:
            assert scheduler.wait_for_progress(60)
            reports.extend(scheduler.tick())
        elapsed[label] = perf_counter() - before
        schedule_delays.extend(
            (report.started_at - report.scheduled_at).total_seconds() for report in reports
        )
        return {report.job_id: report for report in reports}

    with (
        StateStore(state_path) as state,
        TimedStorage(database, clock=clock) as storage,
    ):
        expiring_adapter = SyntheticAdapter(observed_at=OPEN - HOUR)
        stale = expiring_adapter.fetch_snapshot(
            SnapshotRequest(market=expiring_adapter.market_mapping)
        )
        policy = stale.usage_policy.model_copy(
            update={
                "usage_policy_id": "synthetic-scheduler-expiry",
                "allowed_retention_period": 2 * HOUR,
            }
        )
        stale = stale.model_copy(
            update={
                "usage_policy": policy,
                "provenance": stale.provenance.model_copy(
                    update={"usage_policy_id": policy.usage_policy_id}
                ),
            }
        )
        # Seed an explicitly authorized fixture through Storage, behind Collector's TTL guard.
        response = stale.response.model_copy(
            update={"raw_body": b'{"SYNTHETIC":"expiry fixture: no logging"}'}
        )
        stale = stale.model_copy(update={"response": response})
        receipt = raw.save(stale)
        storage.save_snapshot(
            stale.model_copy(
                update={
                    "response": response.model_copy(
                        update={"bronze_archive_id": receipt.archive_id}
                    )
                }
            )
        )
        expired_range = StorageFilter(end=observed, as_of=OPEN)
        assert storage.export_parquet(target, expired_range) == 3
        with duckdb.connect() as verify:
            assert verify.execute(
                "SELECT count(*) FROM read_parquet(?)", [str(target)]
            ).fetchone() == (3,)
        scheduler = initialize_scheduler(storage, state)
        try:
            initial = finish(scheduler, "initial_cycle")
            assert initial["offers"].outcome.records_saved == count
            assert len(list(archive_root.glob("*.json.gz"))) == 2
            auction._requested_at = auction._received_at = clock()
            item = auction.get_instruments(MarketRequest(market=auction.market_mapping)).mappings[0]
            before = perf_counter()
            history = BackfillEngine(
                auction,
                storage=storage,
                checkpoints=CheckpointStore(tmp_path / "checkpoints"),
                clock=clock,
            ).run(
                BackfillRequest(
                    market=auction.market_mapping,
                    instruments=(item,),
                    data_type=MarketDataType.OFFER_HISTORY,
                    resolution=Resolution.HOURLY,
                    interval=TimeRange(start=OPEN - 5 * HOUR, end=OPEN - HOUR),
                    mode=CollectionMode.PERSIST,
                    batch_size=2,
                    request_budget=2,
                )
            )
            elapsed["backfill"] = perf_counter() - before
            assert history.status == BackfillStatus.COMPLETED
            assert history.pages_confirmed == 2 and len(storage.read_history()) == 4
            assert initial["trade-bars"].outcome.records_saved == 1
            assert initial["retention"].status == JobStatus.SUCCESS
            moments[0] = OPEN + 2 * HOUR
            assert storage.read_observations(expired_range) == ()
            with pytest.raises(StoragePolicyError):
                raw.read(receipt.archive_id)
            with pytest.raises(StoragePolicyError):
                storage.get_managed_export(target.name)
            second = finish(scheduler, "expiry_cycle")
            assert set(second) == {"trade-bars", "retention"}
            assert second["trade-bars"].outcome.records_saved == 1
            assert second["retention"].outcome.records_deleted >= 5
            assert second["retention"].outcome.files_deleted == 2
            assert not target.exists() and sentinel.read_bytes() == b"untouched"
            assert len(list(archive_root.glob("*.json.gz"))) == 1
            assert storage.read_bars(StorageFilter(as_of=OPEN))[0].is_closed is False
            (closed,) = storage.read_bars()
            assert closed.is_closed and closed.revision == 2
            assert closed.price_semantics == PriceSemantics.TRADE_BASED
            auction.outage = True
            moments[0] = OPEN + 3 * HOUR
            outage = finish(scheduler, "rate_limit_cycle")
            assert outage["offers"].status == JobStatus.RETRY_WAIT
            assert outage["offers"].next_attempt_at == OPEN + timedelta(hours=4.5)
            assert outage["retention"].status == JobStatus.SUCCESS
            live = Inspector(Settings(), database, state_path, now=clock()).status()
            assert live.supervisor.responsive and live.storage.status == "BUSY"
            assert {job.job_id: job.phase for job in live.jobs}["offers"] == "RETRY_WAIT"
            health = json_command("health")
            assert {row["job_id"]: row["health"] for row in health["sources"]}[
                "offers"
            ] == "RATE_LIMITED"
            snapshot = json_command("status")
            assert {row["job_id"]: row["phase"] for row in snapshot["jobs"]}[
                "offers"
            ] == "RETRY_WAIT"
            counts = {
                row["job_id"]: row["metrics"]
                for row in json_command("metrics")["counters_and_durations"]
            }
            assert counts["offers"]["failed"] == 1
            assert counts["trade-bars"]["successful"] == 2
            moments[0] = OPEN + 4 * HOUR
            during_backoff = finish(scheduler, "independent_cycle")
            assert during_backoff["trade-bars"].outcome.duplicates == 1
            assert during_backoff["retention"].status == JobStatus.SUCCESS
        finally:
            scheduler.shutdown()

    bytes_before_restart = database.stat().st_size
    restart = perf_counter()
    with StateStore(state_path) as state, TimedStorage(database, clock=clock) as storage:
        scheduler = initialize_scheduler(storage, state)
        try:
            auction.outage = False
            moments[0] = OPEN + timedelta(hours=4.5)
            recovered = finish(scheduler, "recovery_cycle")["offers"]
            elapsed["restart_and_recovery"] = perf_counter() - restart
            assert recovered.status == JobStatus.SUCCESS and recovered.attempt == 2
            assert recovered.run_id == outage["offers"].run_id
            assert recovered.outcome.duplicates == count
            assert storage.get_storage_stats().observations == count

            moments[0] = OPEN + 6 * HOUR
            auction.price_offset = 1
            revised = finish(scheduler, "revision_cycle")["offers"]
            assert revised.outcome.records_saved == count
            assert revised.outcome.quality.revisions == 1
            item_range = StorageFilter(instrument_id="phase1-item-0")
            (latest,) = storage.read_observations(item_range)
            (previous,) = storage.read_observations(item_range.model_copy(update={"as_of": OPEN}))
            assert latest.minimum_offer_price == Decimal("1001")
            assert previous.minimum_offer_price == Decimal("1000")
            assert storage.get_storage_stats().observations == count * 2
            assert len(storage.read_bars()) == 1 and len(storage.read_history()) == 4
            assert storage.read_quality()
        finally:
            scheduler.shutdown()

    formatter = OperationalFormatter("json")
    log_entries = [
        loads(formatter.format(record))
        for record in caplog.records
        if getattr(record, "event_code", None) == "COLLECTION_FINISHED"
    ]
    assert log_entries and all(entry["event"] == "COLLECTION_FINISHED" for entry in log_entries)
    assert "expiry fixture" not in dumps(log_entries)
    before = sha256(database.read_bytes()).digest()
    final = json_command("status")
    assert final["supervisor"]["heartbeat"]["phase"] == "STOPPED"
    outputs = {row["job_id"]: row for row in final["sources"]}
    assert outputs["offers"]["last_observation_at"] == observed.isoformat().replace("+00:00", "Z")
    json_command("health")
    json_command("metrics")
    json_command("doctor")
    assert sha256(database.read_bytes()).digest() == before

    if "QUANTCORE_PHASE1_BENCHMARK_ROWS" in environ:
        usage = getrusage(RUSAGE_SELF)
        print(
            dumps(
                {
                    "rows_per_snapshot": count,
                    "offer_rows_written": count * 2,
                    "offer_rows_replayed": count,
                    "elapsed_seconds": elapsed,
                    "diagnostic_seconds": diagnostics,
                    "peak_rss_kib": usage.ru_maxrss,
                    "cpu_user_seconds": usage.ru_utime - usage_start.ru_utime,
                    "cpu_system_seconds": usage.ru_stime - usage_start.ru_stime,
                    "wall_seconds": perf_counter() - started,
                    "offer_rows_per_second": count
                    * 2
                    / (elapsed["initial_cycle"] + elapsed["revision_cycle"]),
                    "db_bytes_before_restart": bytes_before_restart,
                    "db_bytes_final": database.stat().st_size,
                    "state_bytes_final": state_path.stat().st_size,
                    "raw_bytes_final": sum(
                        file.stat().st_size for file in archive_root.glob("*.json.gz")
                    ),
                    "snapshot_write_wall_seconds": write_seconds,
                    "max_schedule_delay_virtual_seconds": max(schedule_delays),
                },
                indent=2,
            )
        )


@pytest.mark.parametrize("with_input", [False, True])
def test_unverified_aggregation_cannot_be_stored(tmp_path, market, with_input):
    crypto, _, times = market
    feed = SyntheticBars(crypto)
    feed.policy = feed.policy.model_copy(
        update={
            "derived_data_allowed": DataPermission.ALLOWED if with_input else DataPermission.UNKNOWN
        }
    )
    unregistered = feed.fetch_bars(request(feed))
    inputs = (
        (
            BarInput(
                observation_id="unregistered",
                revision=1,
                provenance=unregistered.provenance,
                available_at=unregistered.provenance.received_at,
                usage_policy=feed.policy,
            ),
        )
        if with_input
        else ()
    )
    result = synthetic_series(
        feed,
        SYMBOL,
        aggregation_method="observed-ohlc",
        aggregation_version="1",
        inputs=inputs,
    )
    with DuckDBStorage(tmp_path / "policy.duckdb", clock=lambda: times[0]) as storage:
        with pytest.raises(StoragePolicyError):
            storage.save_bars(result)
        assert not storage.read_bars()


@pytest.mark.parametrize("forgery", ["observation", "revision", "provenance", "availability"])
def test_derived_bar_checks_the_exact_stored_input(tmp_path, market, forgery):
    crypto, _, times = market
    feed = SyntheticBars(crypto)
    feed.policy = feed.policy.model_copy(update={"derived_data_allowed": DataPermission.ALLOWED})
    raw = feed.fetch_bars(request(feed))
    with DuckDBStorage(tmp_path / "inputs.duckdb", clock=lambda: times[0]) as storage:
        storage.save_bars(raw)
        (stored,) = storage.read_bars()
        candidate = bar_input(stored, feed.policy)
        update = {
            "observation": {"observation_id": "not-in-delivery"},
            "revision": {"revision": 2},
            "provenance": {"provenance": stored.provenance.model_copy(update={"run_id": "fake"})},
            "availability": {"available_at": stored.available_at + timedelta(seconds=1)},
        }[forgery]
        times[0] += timedelta(seconds=2)
        result = synthetic_series(
            feed,
            "OTHER/USD",
            origin=BarOrigin.QUANTCORE,
            aggregation_method="observed-ohlc",
            aggregation_version="1",
            inputs=(candidate.model_copy(update=update),),
        )
        with pytest.raises(StoragePolicyError):
            storage.save_bars(result)
        assert storage.read_bars() == (stored,)


def test_quantcore_origin_requires_lineage_and_provider_keeps_its_origin(market):
    feed = SyntheticBars(market[0])
    with pytest.raises(ValidationError, match="агрегации"):
        synthetic_series(feed, SYMBOL, origin=BarOrigin.QUANTCORE)
    bar = synthetic_series(
        feed, SYMBOL, origin=BarOrigin.EXTERNAL, aggregation_method="provider-ohlc"
    ).observations[0]
    assert bar.calculation_origin == BarOrigin.EXTERNAL and bar.requires_derived_permission


def test_v6_aggregation_requires_reverification_after_upgrade(tmp_path, market):
    crypto, _, times = market
    feed = SyntheticBars(crypto)
    feed.policy = feed.policy.model_copy(update={"derived_data_allowed": DataPermission.ALLOWED})
    ordinary = feed.fetch_bars(request(feed))
    aggregate = synthetic_series(feed, SYMBOL, aggregation_method="provider")
    path = tmp_path / "v6.duckdb"
    with DuckDBStorage(path, clock=lambda: times[0]) as storage:
        storage.save_bars(ordinary)
        storage.save_bars(aggregate)
    with duckdb.connect(str(path)) as db:
        db.execute("DROP TABLE verified_bar_versions; DROP TABLE verified_external_bar_inputs")
        db.execute("UPDATE schema_metadata SET version = 6")
    with DuckDBStorage(path, clock=lambda: times[0]) as storage:
        (ordinary_stored,) = storage.read_bars()
        assert ordinary_stored.aggregation_method is None
        assert storage.export_bars_parquet(tmp_path / "valid.parquet") == 1
        assert storage.save_bars(aggregate).delivery_replayed
        assert len(storage.read_bars()) == 2


def test_offer_and_history_inputs_resolve_through_silver(tmp_path, market):
    from quantcore.adapters.base import HistoryRequest
    from quantcore.adapters.synthetic import SyntheticHistoryAdapter

    crypto, _, times = market
    output = SyntheticBars(crypto)
    output.policy = output.policy.model_copy(
        update={"derived_data_allowed": DataPermission.ALLOWED}
    )
    auction = SyntheticHistoryAdapter(observed_at=times[0] - timedelta(seconds=2))
    snapshot = auction.fetch_snapshot(SnapshotRequest(market=auction.market_mapping))
    history = auction.fetch_history(
        HistoryRequest(
            market=auction.market_mapping,
            instrument=snapshot.catalog.mappings[0],
            resolution=Resolution.HOURLY,
            period_start=OPEN - 2 * HOUR,
            period_end=OPEN - HOUR,
        )
    )
    with DuckDBStorage(tmp_path / "both.duckdb", clock=lambda: times[0]) as storage:
        storage.save_snapshot(snapshot)
        storage.save_history(history)
        (stored_snapshot,) = storage.list_snapshots()
        (stored_history,) = storage.read_history()
        quote = BarInput(
            observation_id=snapshot.observations[0].source_instrument_mapping_id,
            revision=stored_snapshot.snapshot.revision,
            provenance=stored_snapshot.provenance,
            available_at=stored_snapshot.available_at,
            usage_policy=stored_snapshot.usage_policy,
            kind=BarInputKind.OFFER,
        )
        past = BarInput(
            observation_id=stored_history.observation_id,
            revision=stored_history.observation.revision,
            provenance=stored_history.provenance,
            available_at=stored_history.available_at,
            usage_policy=stored_history.usage_policy,
            kind=BarInputKind.OFFER_HISTORY,
        )
        result = synthetic_series(
            output,
            SYMBOL,
            aggregation_method="observed-ohlc",
            aggregation_version="1",
            inputs=(quote, past),
        )
        assert storage.save_bars(result).observations_written == 1


def test_local_derivation_cannot_bypass_silver_through_bronze(tmp_path, market):
    from quantcore.storage.raw import RawArchive

    crypto, _, times = market
    feed = SyntheticBars(crypto)
    feed.policy = feed.policy.model_copy(
        update={
            "raw_storage_allowed": DataPermission.ALLOWED,
            "derived_data_allowed": DataPermission.ALLOWED,
        }
    )
    unregistered = feed.fetch_bars(request(feed))
    result = synthetic_series(
        feed,
        SYMBOL,
        aggregation_method="observed-ohlc",
        aggregation_version="1",
        inputs=(
            BarInput(
                observation_id="unregistered",
                revision=1,
                provenance=unregistered.provenance,
                available_at=unregistered.provenance.received_at,
                usage_policy=feed.policy,
            ),
        ),
    )
    root = tmp_path / "bronze"
    archive = RawArchive(root, clock=lambda: times[0])
    result = result.model_copy(
        update={
            "response": result.response.model_copy(update={"raw_body": b'{"test":"synthetic"}'})
        }
    )
    with pytest.raises(StoragePolicyError, match="Silver"):
        archive.save(result)
    assert not root.exists()
