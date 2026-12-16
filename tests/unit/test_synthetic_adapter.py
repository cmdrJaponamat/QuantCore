from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal

import pytest

from quantcore.adapters.base import MarketDataAdapter, MarketRequest, SnapshotRequest
from quantcore.adapters.synthetic import SyntheticAdapter, SyntheticScenario
from quantcore.core.enums import Completeness, Operation, SnapshotStatus, SourceType, VariantScope
from quantcore.core.errors import (
    AdapterError,
    AuthenticationError,
    ConfigurationError,
    SourceUnavailableError,
    UnsupportedOperationError,
)
from quantcore.core.models import (
    AdapterCapabilities,
    DataSource,
    SnapshotIdentity,
    SourceMarketMapping,
)


def test_catalog_and_capabilities() -> None:
    adapter = SyntheticAdapter()
    caps = adapter.get_capabilities()
    catalog = adapter.get_instruments(MarketRequest(market=adapter.market_mapping))
    assert caps.supports_catalog and caps.supports_snapshot
    assert not caps.requires_authentication
    assert not caps.supports_history and caps.history_resolutions == frozenset()
    assert not caps.supports_listings and not caps.supports_offer_depth
    assert catalog.source_type == SourceType.SYNTHETIC
    assert len(catalog.instruments) == 2
    assert {v.bonus_key for v in catalog.variants} == {"", "blue"}
    assert len({v.instrument_variant_id for v in catalog.variants}) == 2
    assert adapter.health_check().available is True


def test_snapshot_delivery_and_update_identity() -> None:
    start = datetime(2026, 12, 16, 8, tzinfo=UTC)
    first_adapter = SyntheticAdapter(observed_at=start, received_at=start + timedelta(seconds=5))
    request = SnapshotRequest(market=first_adapter.market_mapping, run_id="first-run")
    first = first_adapter.fetch_snapshot(request)
    repeat = first_adapter.fetch_snapshot(request)
    assert first.snapshot is not None and repeat.snapshot is not None
    assert first.status == repeat.status == SnapshotStatus.NEW
    assert first.snapshot.snapshot_id == repeat.snapshot.snapshot_id
    assert first.snapshot.revision == repeat.snapshot.revision
    assert first.response.response_id != repeat.response.response_id
    assert first.snapshot.observed_at == start
    assert first.snapshot.published_at is None
    assert first.response.received_at == start + timedelta(seconds=5)
    assert {row.variant_scope for row in first.observations} == {
        VariantScope.PLAIN,
        VariantScope.SPECIFIC,
        VariantScope.UNKNOWN,
    }
    assert {row.minimum_offer_price for row in first.observations} == {
        Decimal("12"),
        Decimal("104"),
        Decimal("125"),
    }
    assert len({row.listed_quantity for row in first.observations}) == 3

    identity = SnapshotIdentity(snapshot_id=first.snapshot.snapshot_id, revision=1)
    unchanged = first_adapter.fetch_snapshot(
        SnapshotRequest(market=first_adapter.market_mapping, known_snapshot=identity)
    )
    assert unchanged.status == SnapshotStatus.NO_UPDATE
    assert unchanged.observations == ()
    assert unchanged.snapshot is None
    assert unchanged.previous_snapshot == identity

    next_adapter = SyntheticAdapter(observed_at=start + timedelta(hours=1))
    next_result = next_adapter.fetch_snapshot(
        SnapshotRequest(market=next_adapter.market_mapping, known_snapshot=identity)
    )
    assert next_result.snapshot is not None
    assert next_result.snapshot.observed_at == start + timedelta(hours=1)
    assert next_result.snapshot.snapshot_id != first.snapshot.snapshot_id
    assert [row.minimum_offer_price for row in next_result.observations] == [
        row.minimum_offer_price for row in first.observations
    ]

    same_instant = SyntheticAdapter(observed_at=start.astimezone(timezone(timedelta(hours=3))))
    again = same_instant.fetch_snapshot(SnapshotRequest(market=same_instant.market_mapping))
    assert again.snapshot is not None
    assert again.snapshot.snapshot_id == first.snapshot.snapshot_id


@pytest.mark.parametrize(
    ("scenario", "status", "completeness", "count", "issues"),
    [
        (SyntheticScenario.FULL, SnapshotStatus.NEW, Completeness.COMPLETE, 3, 0),
        (SyntheticScenario.EMPTY, SnapshotStatus.EMPTY, Completeness.COMPLETE, 0, 0),
        (SyntheticScenario.PARTIAL, SnapshotStatus.PARTIAL, Completeness.PARTIAL, 1, 1),
    ],
)
def test_successful_scenarios(
    scenario: SyntheticScenario,
    status: SnapshotStatus,
    completeness: Completeness,
    count: int,
    issues: int,
) -> None:
    adapter = SyntheticAdapter(scenario=scenario)
    request = SnapshotRequest(market=adapter.market_mapping)
    result = adapter.fetch_snapshot(request)
    assert result.status == status
    assert result.snapshot is not None and result.snapshot.completeness == completeness
    assert len(result.observations) == count
    assert len(result.quality_issues) == issues
    assert result.provenance.source_type == SourceType.SYNTHETIC
    assert result.response.http_status is None


@pytest.mark.parametrize(
    ("scenario", "exception", "retryable"),
    [
        (SyntheticScenario.TEMPORARY_ERROR, SourceUnavailableError, True),
        (SyntheticScenario.PERMANENT_ERROR, AuthenticationError, False),
    ],
)
def test_failure_scenarios(
    scenario: SyntheticScenario, exception: type[AdapterError], retryable: bool
) -> None:
    adapter = SyntheticAdapter(scenario=scenario)
    with pytest.raises(exception) as error:
        adapter.fetch_snapshot(SnapshotRequest(market=adapter.market_mapping))
    assert error.value.retryable is retryable
    assert error.value.operation == Operation.FETCH_SNAPSHOT
    assert not adapter.health_check().available


def test_unknown_market_is_permanent_configuration_error() -> None:
    adapter = SyntheticAdapter()
    attrs = adapter.market_mapping.model_dump()
    attrs["source_market_id"] = "outside-fixture"
    request = SnapshotRequest(market=SourceMarketMapping.model_validate(attrs))

    with pytest.raises(ConfigurationError) as error:
        adapter.fetch_snapshot(request)
    assert not error.value.retryable


def test_adapter_can_omit_optional_operations() -> None:
    class MetadataOnlyAdapter(MarketDataAdapter):
        @property
        def source(self) -> DataSource:
            source = SyntheticAdapter().source.model_dump()
            source["capabilities"] = AdapterCapabilities(
                data_types=frozenset(),
                supports_snapshot=False,
                supports_catalog=False,
                requires_authentication=False,
            )
            return DataSource.model_validate(source)

    adapter = MetadataOnlyAdapter()
    market = SyntheticAdapter().market_mapping
    with pytest.raises(UnsupportedOperationError):
        adapter.get_instruments(MarketRequest(market=market))
    with pytest.raises(UnsupportedOperationError):
        adapter.fetch_snapshot(SnapshotRequest(market=market))
    with pytest.raises(UnsupportedOperationError):
        adapter.health_check()
