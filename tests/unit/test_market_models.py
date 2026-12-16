from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from pydantic import ValidationError

from quantcore.adapters.base import HistoricalPriceObservation, SnapshotRequest, SnapshotResult
from quantcore.adapters.synthetic import SyntheticAdapter
from quantcore.core.enums import DataPermission, Operation, PriceBasis
from quantcore.core.errors import (
    AuthenticationError,
    ConfigurationError,
    InvalidResponseError,
    RateLimitError,
    SchemaMismatchError,
    SourceUnavailableError,
    UnsupportedOperationError,
)
from quantcore.core.models import (
    AdapterCapabilities,
    DataUsagePolicy,
    Instrument,
    Market,
    MarketOfferSnapshot,
    MarketSegment,
    Price,
    SourceInstrumentMapping,
    SourceMarketMapping,
)


@pytest.fixture
def snapshot() -> SnapshotResult:
    adapter = SyntheticAdapter()
    return adapter.fetch_snapshot(SnapshotRequest(market=adapter.market_mapping))


@pytest.mark.parametrize("value", [0.1, True, "-1", "NaN", "Infinity", "", [], None])
def test_invalid_money(value: object) -> None:
    with pytest.raises(ValidationError):
        Price.model_validate({"amount": value, "currency": "demo:USD", "basis": "PER_UNIT"})


def test_decimal_round_trip_and_price_basis() -> None:
    exact = Decimal("123456789012345678901234.0000000000000001234")
    price = Price(amount=exact, currency="demo:USD", basis=PriceBasis.PER_LOT)
    restored = Price.model_validate_json(price.model_dump_json())
    assert restored.amount.as_tuple() == exact.as_tuple()
    assert restored.basis == PriceBasis.PER_LOT
    with pytest.raises(ValidationError):
        Price.model_validate({"amount": "3", "currency": "demo:USD", "basis": "UNKNOWN"})


@pytest.mark.parametrize("value", ["2026-12-16T12:00:00", 1797410000, "1797410000", True])
def test_rejects_naive_or_implicit_time(value: object, snapshot: SnapshotResult) -> None:
    fields = snapshot.observations[0].model_dump()
    fields["received_at"] = value
    with pytest.raises(ValidationError):
        MarketOfferSnapshot.model_validate(fields)


def test_normalizes_explicit_offset_to_utc(snapshot: SnapshotResult) -> None:
    fields = snapshot.observations[0].model_dump()
    fields["received_at"] = "2026-12-16T15:00:00+03:00"
    offer = MarketOfferSnapshot.model_validate(fields)
    assert offer.received_at == datetime(2026, 12, 16, 12, tzinfo=UTC)
    assert offer.received_at.tzinfo is UTC


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("source_id", " "),
        ("source_id", 12),
        ("snapshot_revision", 0),
        ("active_listings_count", True),
        ("active_listings_count", "4"),
        ("active_listings_count", -1),
        ("listed_quantity", "-0.1"),
        ("listed_quantity", 0.1),
        ("price_basis", "PER_LOT"),
        ("variant_scope", "UNKNOWN"),
        ("provider_market_price", "12"),
    ],
)
def test_offer_semantics_reject_invalid_values(
    key: str, value: object, snapshot: SnapshotResult
) -> None:
    fields = snapshot.observations[1].model_dump()
    fields[key] = value
    with pytest.raises(ValidationError):
        MarketOfferSnapshot.model_validate(fields)


def test_missing_is_distinct_from_known_empty(snapshot: SnapshotResult) -> None:
    fields = snapshot.observations[0].model_dump()
    fields.update(
        minimum_offer_price=None,
        listed_quantity=None,
        active_listings_count=None,
        observation_state="MISSING",
    )
    missing = MarketOfferSnapshot.model_validate(fields)
    assert missing.listed_quantity is None
    assert missing.active_listings_count is None
    fields.update(observation_state="NO_ACTIVE_OFFERS", listed_quantity=0, active_listings_count=0)
    empty = MarketOfferSnapshot.model_validate(fields)
    assert empty.listed_quantity == 0
    assert empty.minimum_offer_price is None
    fields["minimum_offer_price"] = 0
    with pytest.raises(ValidationError):
        MarketOfferSnapshot.model_validate(fields)


def test_source_variant_identity() -> None:
    adapter = SyntheticAdapter()
    result = adapter.fetch_snapshot(SnapshotRequest(market=adapter.market_mapping))
    assert result.catalog is not None
    unknown, plain, specific = result.catalog.mappings
    assert unknown.source_bonus_key is None and unknown.instrument_variant_id is None
    assert plain.source_bonus_key == ""
    assert specific.source_bonus_key == "blue"
    assert plain.instrument_id == specific.instrument_id
    assert plain.instrument_variant_id != specific.instrument_variant_id
    for mapping, value in ((plain, None), (specific, ""), (unknown, "blue")):
        fields = mapping.model_dump()
        fields["source_bonus_key"] = value
        with pytest.raises(ValidationError):
            SourceInstrumentMapping.model_validate(fields)


def test_registry_validation() -> None:
    adapter = SyntheticAdapter()
    assert adapter.market == Market.model_validate_json(adapter.market.model_dump_json())
    assert adapter.segment == MarketSegment.model_validate_json(adapter.segment.model_dump_json())
    for remove in ("verified_at", "evidence_reference", "market_segment_id"):
        fields = adapter.market_mapping.model_dump()
        del fields[remove]
        with pytest.raises(ValidationError):
            SourceMarketMapping.model_validate(fields)
    with pytest.raises(ValidationError):
        Instrument.model_validate(
            {
                "instrument_id": "pair",
                "instrument_type": "SPOT_PAIR",
                "namespace": "example",
                "instrument_key": "BTC-USDT",
                "unit_of_measure": "BTC",
                "base_asset": "BTC",
            }
        )


def test_snapshot_requires_consistent_relations(snapshot: SnapshotResult) -> None:
    fields = snapshot.model_dump()
    fields["observations"][0]["snapshot_revision"] = 2
    with pytest.raises(ValidationError):
        SnapshotResult.model_validate(fields)

    fields = snapshot.model_dump()
    fields["snapshot"]["observed_at"] = None
    fields["snapshot"]["external_snapshot_id"] = None
    fields["snapshot"]["observation_time_basis"] = None
    fields["snapshot"]["anchor_basis"] = "RESPONSE"
    fields["snapshot"]["snapshot_id"] = snapshot.response.response_id
    for offer in fields["observations"]:
        offer["snapshot_id"] = snapshot.response.response_id
        offer["observed_at"] = None
    anchored = SnapshotResult.model_validate(fields)
    assert anchored.snapshot is not None and anchored.snapshot.observed_at is None


def test_response_status_and_completeness_validation(snapshot: SnapshotResult) -> None:
    for status in ("NO_UPDATE", "EMPTY", "PARTIAL"):
        fields = snapshot.model_dump()
        fields["status"] = status
        with pytest.raises(ValidationError):
            SnapshotResult.model_validate(fields)
    fields = snapshot.model_dump()
    fields["response"]["received_at"] = snapshot.response.requested_at - timedelta(seconds=1)
    with pytest.raises(ValidationError):
        SnapshotResult.model_validate(fields)


def test_policy_does_not_infer_permissions_from_capabilities() -> None:
    adapter = SyntheticAdapter()
    policy = DataUsagePolicy(
        usage_policy_id="unreviewed-policy",
        source_id="unreviewed",
        dataset_scope="offers",
        policy_version="1",
        valid_from=adapter.market_mapping.valid_from,
    )
    caps = AdapterCapabilities.model_validate(
        {
            "data_types": ["OFFER_HISTORY"],
            "supports_snapshot": False,
            "supports_catalog": False,
            "requires_authentication": True,
            "history_resolutions": ["1h", "1d"],
        }
    )
    assert caps.supports_history
    assert policy.historical_archive_allowed == DataPermission.UNKNOWN
    assert policy.ml_training_allowed == DataPermission.UNKNOWN
    assert policy.allowed_retention_period is None
    assert adapter.usage_policy.ml_training_allowed == DataPermission.ALLOWED


@pytest.mark.parametrize(
    "state", [DataPermission.UNKNOWN, DataPermission.PROHIBITED, DataPermission.CONDITIONAL]
)
def test_raw_data_requires_explicit_permission(
    state: DataPermission, snapshot: SnapshotResult
) -> None:
    fields = snapshot.model_dump()
    fields["response"]["raw_body"] = b"\x00\xff"
    allowed = SnapshotResult.model_validate(fields)
    assert allowed == SnapshotResult.model_validate_json(allowed.model_dump_json())
    assert allowed.response.raw_body == b"\x00\xff"

    fields["usage_policy"]["raw_storage_allowed"] = state
    with pytest.raises(ValidationError):
        SnapshotResult.model_validate(fields)


def test_closed_history_is_not_available_before_period_end(snapshot: SnapshotResult) -> None:
    assert snapshot.catalog is not None
    start = snapshot.response.requested_at
    fields = {
        "instrument": snapshot.catalog.mappings[0],
        "period_start": start,
        "period_end": start + timedelta(hours=1),
        "resolution": "1h",
        "currency": "synthetic:COPPER",
        "price_metrics": {"minimum_offer_price": "10.1"},
        "aggregation_method": {"minimum_offer_price": "PROVIDER_MINIMUM"},
        "observation_state": "OBSERVED",
        "period_status": "CLOSED",
        "revision": 1,
    }
    assert HistoricalPriceObservation.model_validate(fields).available_at is None
    fields["available_at"] = start
    fields["availability_basis"] = "CONSERVATIVE_RECEIPT"
    with pytest.raises(ValidationError):
        HistoricalPriceObservation.model_validate(fields)


def test_error_taxonomy_and_safe_messages() -> None:
    rate = RateLimitError(
        source_id="source",
        operation=Operation.FETCH_SNAPSHOT,
        http_status=429,
        retry_after=timedelta(seconds=30),
    )
    assert rate.retryable and rate.http_status == 429
    assert rate.retry_after == timedelta(seconds=30)
    assert SourceUnavailableError.retryable
    for error_type in (
        AuthenticationError,
        InvalidResponseError,
        SchemaMismatchError,
        UnsupportedOperationError,
        ConfigurationError,
    ):
        error = error_type(source_id="sensitive-value", operation=Operation.FETCH_SNAPSHOT)
        assert not error.retryable
        assert "sensitive-value" not in str(error)
        assert "sensitive-value" not in repr(error)
