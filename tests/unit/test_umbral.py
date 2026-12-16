import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from email.utils import format_datetime

import httpx
import pytest
from pydantic import ValidationError

from quantcore.adapters.base import MarketRequest, SnapshotRequest
from quantcore.adapters.umbral import UmbralMarketAdapter, UmbralSettings
from quantcore.core.enums import (
    Completeness,
    DataPermission,
    Operation,
    SnapshotStatus,
    VariantScope,
)
from quantcore.core.errors import (
    AuthenticationError,
    ConfigurationError,
    InvalidResponseError,
    RateLimitError,
    SchemaMismatchError,
    SourceUnavailableError,
)

NOW = datetime(2026, 12, 16, 15, 30, tzinfo=UTC)
_FIELDS = ["id", "bkey", "sfx", "name", "minp", "mkt", "med", "qty", "n"]


def _items() -> dict:
    return {
        "region": "eu",
        "house": 111,
        "set": "B",
        "faction": "alliance",
        "ts": int((NOW - timedelta(minutes=30)).timestamp()),
        "scanned": int((NOW - timedelta(minutes=26)).timestamp()),
        "fields": _FIELDS.copy(),
        "rows": [
            [42, "", "", "Synthetic cloth", 100, 100, 110, 40, 4],
            [42, "blue", "Rare", "Synthetic cloth", 200, 202, None, 2, 1],
            [777, None, None, "Synthetic ring", 1200, None, 1300, 3, None],
        ],
    }


def _adapter(data: dict, status: int = 200) -> UmbralMarketAdapter:
    return UmbralMarketAdapter(
        UmbralSettings(_env_file=None),
        transport=httpx.MockTransport(lambda request: httpx.Response(status, json=data)),
        clock=lambda: NOW,
    )


def test_configured_market_receives_expected_routes_and_settings() -> None:
    config = UmbralSettings(
        _env_file=None,
        base_url="https://mirror.example/api/",
        region="us",
        house_id=14,
        source_set="A",
        faction="horde",
        ruleset="pvp",
        connect_timeout=3,
        read_timeout=9,
        user_agent="QuantCore Test",
    )
    paths = []

    def respond(request: httpx.Request) -> httpx.Response:
        paths.append(request.url.path)
        assert request.url.host == "mirror.example"
        assert request.headers["User-Agent"] == "QuantCore Test"
        assert request.extensions["timeout"]["connect"] == 3
        assert request.extensions["timeout"]["read"] == 9
        if request.url.path == "/api/houses":
            assert dict(request.url.params) == {"region": "us"}
            return httpx.Response(
                200,
                json={
                    "region": "us",
                    "sets": [{"set": "A", "ruleset": "pvp", "houses": {"horde": 14}}],
                },
            )
        assert dict(request.url.params) == {"region": "us", "set": "A", "faction": "horde"}
        return httpx.Response(
            200,
            json=_items()
            | {
                "region": "us",
                "house": 14,
                "set": "A",
                "faction": "horde",
            },
        )

    with UmbralMarketAdapter(
        config, transport=httpx.MockTransport(respond), clock=lambda: NOW
    ) as adapter:
        assert adapter.health_check().available
        catalog = adapter.get_instruments(MarketRequest(market=adapter.market_mapping))
        result = adapter.fetch_snapshot(SnapshotRequest(market=adapter.market_mapping))
        assert result.market.source_market_id == "14"
        assert len(catalog.instruments) == 2
        assert len(catalog.variants) == 2
        assert catalog.mappings[2].source_variant_scope == VariantScope.UNKNOWN
        assert not adapter.get_capabilities().supports_history
    assert paths == ["/api/houses", "/api/items", "/api/items"]
    with pytest.raises(ConfigurationError):
        adapter.health_check()


def test_precise_normalization_and_provenance() -> None:
    data = _items()
    # Decimal literal on the wire, avoiding the test encoder's binary float.
    body = json.dumps(data).replace(
        '"Synthetic cloth", 100, 100,', '"Synthetic cloth", 100, 100.1234567890123456789,'
    )
    with UmbralMarketAdapter(
        UmbralSettings(_env_file=None),
        transport=httpx.MockTransport(
            lambda request: httpx.Response(
                200,
                content=body,
                headers={"Content-Type": "application/json", "ETag": '"observe-only"'},
            )
        ),
        clock=lambda: NOW,
    ) as adapter:
        result = adapter.fetch_snapshot(
            SnapshotRequest(market=adapter.market_mapping, run_id="run")
        )
        first, second, third = result.observations
        assert result.status == SnapshotStatus.NEW
        assert first.provider_market_price == Decimal("100.1234567890123456789")
        assert first.minimum_offer_price == Decimal(100)
        assert first.listed_quantity == Decimal(40) and first.active_listings_count == 4
        assert first.average_offer_price is None
        assert first.instrument_id == second.instrument_id
        assert first.instrument_variant_id != second.instrument_variant_id
        assert third.active_listings_count is None and third.provider_market_price is None
        assert result.response.source_snapshot_at == NOW - timedelta(minutes=30)
        assert result.response.received_at == NOW
        assert result.response.etag == '"observe-only"'
        assert result.provenance.run_id == "run"
        assert result.provenance.provider_processed_at == NOW - timedelta(minutes=26)
        assert result.snapshot is not None and result.snapshot.published_at is None
        assert result.usage_policy.historical_archive_allowed == DataPermission.UNKNOWN
        assert result.usage_policy.ml_training_allowed == DataPermission.UNKNOWN
        assert result.response.raw_body is result.response.raw_reference is None


def test_reordered_unknown_and_missing_optional_columns() -> None:
    data = _items()
    rows = [dict(zip(data["fields"], row, strict=True)) for row in data["rows"]]
    data["fields"] = ["qty", "id", "unmapped", "n", "minp", "mkt"]
    data["rows"] = [[row.get(field) for field in data["fields"]] for row in rows[::2]]
    with _adapter(data) as adapter:
        result = adapter.fetch_snapshot(SnapshotRequest(market=adapter.market_mapping))
    first = result.observations[0]
    assert first.minimum_offer_price == 100
    assert first.listed_quantity == 40
    assert first.active_listings_count == 4
    assert first.median_offer_price is None
    assert first.variant_scope == VariantScope.UNKNOWN
    assert result.response.source_fields[2] == "unmapped"


@pytest.mark.parametrize(
    "defect", ["missing_id", "duplicate_fields", "wrong_envelope", "missing_ts"]
)
def test_schema_changes_fail_predictably(defect: str) -> None:
    data = _items()
    if defect == "missing_id":
        data["fields"].remove("id")
    elif defect == "duplicate_fields":
        data["fields"].append("id")
    elif defect == "wrong_envelope":
        data["rows"] = {}
    else:
        del data["ts"]
    with _adapter(data) as adapter, pytest.raises(SchemaMismatchError) as error:
        adapter.fetch_snapshot(SnapshotRequest(market=adapter.market_mapping))
    assert error.value.http_status == 200
    assert not error.value.retryable


@pytest.mark.parametrize(
    ("position", "value"),
    [(0, "42"), (0, 0), (4, -1), (4, "120"), (4, True), (7, 1.5), (8, -1), (8, False)],
)
def test_invalid_rows_are_rejected_with_partial_result(position: int, value: object) -> None:
    data = _items()
    data["rows"][0][position] = value
    with _adapter(data) as adapter:
        result = adapter.fetch_snapshot(SnapshotRequest(market=adapter.market_mapping))
    assert result.status == SnapshotStatus.PARTIAL
    assert result.snapshot is not None and result.snapshot.completeness == Completeness.PARTIAL
    assert result.response.records_received == 3 and result.response.records_rejected == 1
    assert len(result.observations) == 2
    assert result.quality_issues[0].issue_type == "PARTIAL_PAYLOAD"


def test_invalid_width_and_conflicting_rows() -> None:
    data = _items()
    short = data["rows"][2][:-1]
    conflict = data["rows"][0].copy()
    conflict[4] = 123
    data["rows"] = [*data["rows"][:2], short, conflict]
    with _adapter(data) as adapter:
        result = adapter.fetch_snapshot(SnapshotRequest(market=adapter.market_mapping))
    assert result.status == SnapshotStatus.PARTIAL
    assert result.response.records_rejected == 3
    assert result.observations[0].minimum_offer_price == 200


def test_all_rows_malformed_is_an_error_not_an_empty_market() -> None:
    with _adapter(_items() | {"rows": [[1]]}) as adapter, pytest.raises(InvalidResponseError):
        adapter.fetch_snapshot(SnapshotRequest(market=adapter.market_mapping))


@pytest.mark.parametrize(
    ("http_status", "status"), [(200, SnapshotStatus.EMPTY), (206, SnapshotStatus.PARTIAL)]
)
def test_empty_and_transport_partial(http_status: int, status: SnapshotStatus) -> None:
    with _adapter(_items() | {"rows": []}, http_status) as adapter:
        result = adapter.fetch_snapshot(SnapshotRequest(market=adapter.market_mapping))
    assert result.status == status
    assert result.observations == ()
    assert result.response.records_received == 0


def test_replay_no_update_times_and_revisions() -> None:
    data = _items()
    transport = httpx.MockTransport(lambda request: httpx.Response(200, json=data))
    with UmbralMarketAdapter(
        UmbralSettings(_env_file=None), transport=transport, clock=lambda: NOW
    ) as adapter:
        request = SnapshotRequest(market=adapter.market_mapping)
        initial = adapter.fetch_snapshot(request)
        duplicate = adapter.fetch_snapshot(request)
        assert initial.snapshot is not None and duplicate.snapshot is not None
        assert initial.snapshot.snapshot_id == duplicate.snapshot.snapshot_id
        assert initial.snapshot.content_fingerprint == duplicate.snapshot.content_fingerprint
        assert initial.response.response_id != duplicate.response.response_id

        known = SnapshotRequest(market=adapter.market_mapping, known_snapshot=initial.snapshot)
        data["rows"].reverse()
        data["scanned"] += 1
        unchanged = adapter.fetch_snapshot(known)
        assert unchanged.status == SnapshotStatus.NO_UPDATE
        assert unchanged.snapshot is None and unchanged.observations == ()

        data["ts"] += 3600
        new = adapter.fetch_snapshot(known)
        assert new.snapshot is not None
        assert new.snapshot.snapshot_id != initial.snapshot.snapshot_id
        assert new.snapshot.content_fingerprint == initial.snapshot.content_fingerprint

        data["rows"][0][4] += 1
        revision = adapter.fetch_snapshot(
            SnapshotRequest(
                market=adapter.market_mapping,
                known_snapshot=new.snapshot,
            )
        )
        assert revision.snapshot is not None
        assert revision.snapshot.snapshot_id == new.snapshot.snapshot_id
        assert revision.snapshot.revision == new.snapshot.revision + 1


@pytest.mark.parametrize(
    ("status", "exception"),
    [
        (401, AuthenticationError),
        (403, AuthenticationError),
        (500, SourceUnavailableError),
        (503, SourceUnavailableError),
        (304, InvalidResponseError),
        (302, InvalidResponseError),
        (404, InvalidResponseError),
    ],
)
def test_http_errors(status: int, exception: type[Exception]) -> None:
    with _adapter(_items(), status) as adapter, pytest.raises(exception) as error:
        adapter.fetch_snapshot(SnapshotRequest(market=adapter.market_mapping))
    assert error.value.http_status == status


@pytest.mark.parametrize(
    ("header", "seconds"),
    [
        ("17", 17),
        (format_datetime(NOW + timedelta(seconds=17), usegmt=True), 17),
        ("bad", None),
        ("-1", None),
    ],
)
def test_retry_after_is_metadata_without_automatic_retry(header: str, seconds: int | None) -> None:
    calls = []

    def respond(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        return httpx.Response(429, headers={"Retry-After": header})

    with (
        UmbralMarketAdapter(
            UmbralSettings(_env_file=None),
            transport=httpx.MockTransport(respond),
            clock=lambda: NOW,
        ) as adapter,
        pytest.raises(RateLimitError) as error,
    ):
        adapter.fetch_snapshot(SnapshotRequest(market=adapter.market_mapping))
    assert len(calls) == 1
    assert error.value.retry_after == (timedelta(seconds=seconds) if seconds is not None else None)
    assert error.value.retryable


@pytest.mark.parametrize(
    ("content", "content_type"),
    [(b"broken", "application/json"), (b'{"x": NaN}', "application/json"), (b"{}", "text/html")],
)
def test_invalid_json_and_media_type(content: bytes, content_type: str) -> None:
    with (
        UmbralMarketAdapter(
            UmbralSettings(_env_file=None),
            transport=httpx.MockTransport(
                lambda request: httpx.Response(
                    200, content=content, headers={"Content-Type": content_type}
                )
            ),
        ) as adapter,
        pytest.raises(InvalidResponseError) as error,
    ):
        adapter.fetch_snapshot(SnapshotRequest(market=adapter.market_mapping))
    assert type(error.value) is InvalidResponseError


def test_network_timeout_is_safe_and_retryable() -> None:
    def respond(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("secret-value", request=request)

    with (
        UmbralMarketAdapter(
            UmbralSettings(_env_file=None),
            transport=httpx.MockTransport(respond),
        ) as adapter,
        pytest.raises(SourceUnavailableError) as error,
    ):
        adapter.fetch_snapshot(SnapshotRequest(market=adapter.market_mapping))
    assert error.value.operation == Operation.FETCH_SNAPSHOT
    assert error.value.retryable and "secret-value" not in str(error.value)
    assert error.value.__suppress_context__


def test_source_route_mismatch_rejected() -> None:
    with _adapter(_items() | {"house": 14}) as adapter, pytest.raises(ConfigurationError):
        adapter.fetch_snapshot(SnapshotRequest(market=adapter.market_mapping))


def test_config_env_and_secure_base_url(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("QUANTCORE_UMBRAL_HOUSE_ID", "114")
    assert UmbralSettings(_env_file=None).house_id == 114
    with pytest.raises(ValidationError):
        UmbralSettings(_env_file=None, base_url="https://user:token@example.org/api/")


def test_http_partial_version_cannot_hide_complete_delivery() -> None:
    statuses = iter((206, 200))
    transport = httpx.MockTransport(lambda request: httpx.Response(next(statuses), json=_items()))
    with UmbralMarketAdapter(
        UmbralSettings(_env_file=None), transport=transport, clock=lambda: NOW
    ) as adapter:
        partial = adapter.fetch_snapshot(SnapshotRequest(market=adapter.market_mapping))
        assert partial.snapshot is not None and partial.status == SnapshotStatus.PARTIAL
        complete = adapter.fetch_snapshot(
            SnapshotRequest(
                market=adapter.market_mapping,
                known_snapshot=partial.snapshot,
            )
        )
    assert complete.status == SnapshotStatus.NEW
    assert complete.snapshot is not None and complete.snapshot.revision == 2


def test_equal_decimal_representations_have_one_fingerprint() -> None:
    plain = json.dumps(_items())
    decimal = plain.replace('"Synthetic cloth", 100, 100,', '"Synthetic cloth", 100.00, 1.00e2,')
    assert plain != decimal
    payloads = iter((plain, decimal))
    transport = httpx.MockTransport(
        lambda request: httpx.Response(
            200,
            content=next(payloads),
            headers={"Content-Type": "application/json"},
        )
    )
    with UmbralMarketAdapter(
        UmbralSettings(_env_file=None), transport=transport, clock=lambda: NOW
    ) as adapter:
        first = adapter.fetch_snapshot(SnapshotRequest(market=adapter.market_mapping))
        assert first.snapshot is not None
        repeat = adapter.fetch_snapshot(
            SnapshotRequest(
                market=adapter.market_mapping,
                known_snapshot=first.snapshot,
            )
        )
    assert repeat.status == SnapshotStatus.NO_UPDATE


def test_health_check_rejects_mismatched_house_mapping() -> None:
    data = {
        "region": "eu",
        "sets": [{"set": "B", "ruleset": "normal", "houses": {"alliance": 112}}],
    }
    with _adapter(data) as adapter, pytest.raises(ConfigurationError) as error:
        adapter.health_check()
    assert error.value.operation == Operation.HEALTH_CHECK
