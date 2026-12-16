"""Shared checks for enabled adapter operations.

Add another market_adapter fixture parameter to apply these checks to an adapter
backed by an offline fixture or stub transport.
"""

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta

import httpx
import pytest

from quantcore.adapters.base import (
    HistoryRequest,
    MarketDataAdapter,
    MarketRequest,
    SnapshotRequest,
)
from quantcore.adapters.synthetic import SyntheticAdapter
from quantcore.adapters.umbral import UmbralMarketAdapter, UmbralSettings
from quantcore.core.enums import Resolution, SnapshotStatus
from quantcore.core.errors import ConfigurationError, UnsupportedOperationError
from quantcore.core.models import SourceInstrumentMapping, SourceMarketMapping


def _synthetic_case() -> tuple[MarketDataAdapter, SourceMarketMapping]:
    adapter = SyntheticAdapter()
    return adapter, adapter.market_mapping


def _umbral_case() -> tuple[MarketDataAdapter, SourceMarketMapping]:
    observed = datetime(2026, 12, 16, 13, tzinfo=UTC)
    payload = {
        "region": "eu",
        "house": 111,
        "set": "B",
        "faction": "alliance",
        "ts": int(observed.timestamp()),
        "fields": ["id", "minp", "qty", "n"],
        "rows": [[42, 100, 4, 1]],
    }
    transport = httpx.MockTransport(lambda request: httpx.Response(200, json=payload))
    adapter = UmbralMarketAdapter(
        UmbralSettings(_env_file=None),
        transport=transport,
        clock=lambda: observed + timedelta(minutes=5),
    )
    return adapter, adapter.market_mapping


@pytest.fixture(params=[_synthetic_case, _umbral_case], ids=["synthetic", "umbral-mock"])
def market_adapter(
    request: pytest.FixtureRequest,
) -> Iterator[tuple[MarketDataAdapter, SourceMarketMapping]]:
    adapter, market = request.param()
    try:
        yield adapter, market
    finally:
        if isinstance(adapter, UmbralMarketAdapter):
            adapter.close()


def test_catalog_contract(
    market_adapter: tuple[MarketDataAdapter, SourceMarketMapping],
) -> None:
    adapter, market = market_adapter
    assert adapter.get_capabilities() == adapter.source.capabilities
    request = MarketRequest(market=market)
    if not adapter.get_capabilities().supports_catalog:
        with pytest.raises(UnsupportedOperationError):
            adapter.get_instruments(request)
        return
    catalog = adapter.get_instruments(request)
    assert catalog.market == market
    assert catalog.source_type == adapter.source.source_type
    assert all(mapping.source_id == adapter.source.source_id for mapping in catalog.mappings)
    assert catalog == type(catalog).model_validate_json(catalog.model_dump_json())


def test_snapshot_contract(
    market_adapter: tuple[MarketDataAdapter, SourceMarketMapping],
) -> None:
    adapter, market = market_adapter
    request = SnapshotRequest(market=market, run_id="contract-test")
    if not adapter.get_capabilities().supports_snapshot:
        with pytest.raises(UnsupportedOperationError):
            adapter.fetch_snapshot(request)
        return
    result = adapter.fetch_snapshot(request)
    assert result.snapshot is not None
    assert result.status in (SnapshotStatus.NEW, SnapshotStatus.EMPTY, SnapshotStatus.PARTIAL)
    assert result.market == market
    assert result.source_type == adapter.source.source_type
    assert result.provenance.run_id == request.run_id
    assert result.provenance.source_id == adapter.source.source_id
    assert result.provenance.response_id == result.response.response_id
    assert result == type(result).model_validate_json(result.model_dump_json())


def test_unsupported_history_contract(
    market_adapter: tuple[MarketDataAdapter, SourceMarketMapping],
) -> None:
    adapter, market = market_adapter
    instrument = SourceInstrumentMapping(
        source_instrument_mapping_id="test-item",
        source_id=market.source_id,
        source_instrument_namespace="fixture",
        source_instrument_id="fixture-id",
        source_variant_scope="UNKNOWN",
        mapping_status="UNVERIFIED",
        valid_from=market.valid_from,
    )
    request = HistoryRequest(
        market=market,
        instrument=instrument,
        period_start=market.valid_from,
        period_end=market.valid_from + timedelta(days=1),
        resolution=Resolution.DAILY,
    )
    expected = (
        ConfigurationError
        if adapter.get_capabilities().supports_history
        else UnsupportedOperationError
    )
    with pytest.raises(expected) as error:
        adapter.fetch_history(request)
    assert not error.value.retryable
    assert error.value.source_id == adapter.source.source_id
