"""Physical Silver schema and forward migration and exact Decimal encoding."""

from decimal import Decimal

from quantcore.storage.base import StoragePrecisionError

SCHEMA_VERSION = 7
PRECISION = 38
SCALE = 18
DECIMAL_TYPE = f"DECIMAL({PRECISION}, {SCALE})"

DDL = f"""
CREATE TABLE data_usage_policies (
    source_id VARCHAR NOT NULL,
    policy_id VARCHAR NOT NULL,
    policy_json JSON NOT NULL,
    PRIMARY KEY (source_id, policy_id)
);
CREATE TABLE source_responses (
    source_id VARCHAR NOT NULL,
    response_id VARCHAR NOT NULL,
    policy_id VARCHAR NOT NULL,
    market_key VARCHAR NOT NULL,
    snapshot_id VARCHAR,
    revision BIGINT,
    status VARCHAR NOT NULL,
    received_at TIMESTAMPTZ NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL,
    expires_at TIMESTAMPTZ,
    response_json JSON NOT NULL,
    provenance_json JSON NOT NULL,
    delivery_fingerprint VARCHAR NOT NULL,
    PRIMARY KEY (source_id, response_id),
    FOREIGN KEY (source_id, policy_id) REFERENCES data_usage_policies (source_id, policy_id)
);
CREATE TABLE market_snapshots (
    source_id VARCHAR NOT NULL,
    market_key VARCHAR NOT NULL,
    snapshot_id VARCHAR NOT NULL,
    revision BIGINT NOT NULL CHECK (revision > 0),
    source_market_mapping_id VARCHAR NOT NULL,
    market_segment_id VARCHAR,
    first_response_id VARCHAR NOT NULL,
    observed_at TIMESTAMPTZ,
    published_at TIMESTAMPTZ,
    available_at TIMESTAMPTZ NOT NULL,
    expires_at TIMESTAMPTZ,
    completeness VARCHAR NOT NULL,
    normalizer_version VARCHAR NOT NULL,
    domain_schema_version VARCHAR NOT NULL,
    content_fingerprint VARCHAR NOT NULL,
    provider_fingerprint VARCHAR,
    snapshot_json JSON NOT NULL,
    market_json JSON NOT NULL,
    catalog_json JSON,
    quality_issues_json JSON NOT NULL,
    PRIMARY KEY (source_id, market_key, snapshot_id, revision)
);
CREATE TABLE market_offer_observations (
    source_id VARCHAR NOT NULL,
    market_key VARCHAR NOT NULL,
    snapshot_id VARCHAR NOT NULL,
    revision BIGINT NOT NULL,
    source_instrument_mapping_id VARCHAR NOT NULL,
    instrument_id VARCHAR,
    instrument_variant_id VARCHAR,
    variant_scope VARCHAR NOT NULL,
    currency VARCHAR NOT NULL,
    minimum_offer_price {DECIMAL_TYPE},
    median_offer_price {DECIMAL_TYPE},
    average_offer_price {DECIMAL_TYPE},
    provider_market_price {DECIMAL_TYPE},
    provider_market_price_definition VARCHAR,
    listed_quantity {DECIMAL_TYPE},
    active_listings_count BIGINT CHECK (active_listings_count >= 0),
    observation_state VARCHAR NOT NULL,
    data_quality_status VARCHAR NOT NULL,
    PRIMARY KEY (source_id, market_key, snapshot_id, revision, source_instrument_mapping_id)
);
"""

BARS_DDL = f"""
CREATE TABLE market_bars (
    bar_id VARCHAR NOT NULL,
    revision BIGINT NOT NULL CHECK (revision > 0),
    source_id VARCHAR NOT NULL,
    market_segment_id VARCHAR NOT NULL,
    source_market_mapping_id VARCHAR NOT NULL,
    instrument_id VARCHAR NOT NULL,
    timeframe VARCHAR NOT NULL,
    open_time TIMESTAMPTZ NOT NULL,
    close_time TIMESTAMPTZ NOT NULL,
    open {DECIMAL_TYPE} NOT NULL,
    high {DECIMAL_TYPE} NOT NULL,
    low {DECIMAL_TYPE} NOT NULL,
    close {DECIMAL_TYPE} NOT NULL,
    volume {DECIMAL_TYPE},
    quote_currency VARCHAR NOT NULL,
    volume_unit VARCHAR,
    is_closed BOOLEAN NOT NULL,
    first_response_id VARCHAR NOT NULL,
    available_at TIMESTAMPTZ NOT NULL,
    content_fingerprint VARCHAR NOT NULL,
    identity_key VARCHAR NOT NULL,
    instrument_variant_id VARCHAR,
    price_semantics VARCHAR,
    price_metric VARCHAR,
    aggregation_method VARCHAR,
    aggregation_version VARCHAR,
    observation_count BIGINT,
    coverage {DECIMAL_TYPE},
    completeness VARCHAR NOT NULL,
    inputs JSON NOT NULL,
    PRIMARY KEY (bar_id, revision),
    UNIQUE (identity_key, revision),
    CHECK ((price_semantics IS NULL) = (price_metric IS NULL)),
    CHECK (volume IS NULL OR volume_unit IS NOT NULL)
);
CREATE TABLE bar_deliveries (
    source_id VARCHAR NOT NULL,
    response_id VARCHAR NOT NULL,
    bar_id VARCHAR NOT NULL,
    revision BIGINT NOT NULL,
    PRIMARY KEY (source_id, response_id, bar_id)
);
"""

OBSERVATION_COLUMNS = (
    "source_instrument_mapping_id",
    "instrument_id",
    "instrument_variant_id",
    "variant_scope",
    "currency",
    "minimum_offer_price",
    "median_offer_price",
    "average_offer_price",
    "provider_market_price",
    "provider_market_price_definition",
    "listed_quantity",
    "active_listings_count",
    "observation_state",
    "data_quality_status",
)
DECIMAL_COLUMNS = frozenset(
    {
        "minimum_offer_price",
        "median_offer_price",
        "average_offer_price",
        "provider_market_price",
        "listed_quantity",
    }
)


def encode_decimal(value: Decimal | None, *, signed: bool = False) -> str | None:
    """Validate before SQL casts, which would otherwise round fractional values."""
    if value is None:
        return None
    if not value.is_finite() or (not signed and value < 0):
        raise StoragePrecisionError("Денежное значение или количество некорректно.")
    if not value:
        return "0"
    _, digits, exponent = value.as_tuple()
    exponent = int(exponent)
    fractional_digits = max(-exponent, 0)
    for digit in reversed(digits):
        if digit or not fractional_digits:
            break
        fractional_digits -= 1
    if value.adjusted() + 1 > PRECISION - SCALE or fractional_digits > SCALE:
        raise StoragePrecisionError(f"Значение не помещается без округления в {DECIMAL_TYPE}.")
    encoded = format(value, "f")
    if "." in encoded:
        encoded = encoded.rstrip("0").rstrip(".")
    return encoded


RETENTION_DDL = """
CREATE TABLE IF NOT EXISTS retention_deadlines (
    retention_key VARCHAR PRIMARY KEY,
    expires_at TIMESTAMPTZ NOT NULL
);
CREATE TABLE IF NOT EXISTS retention_dependencies (
    child_key VARCHAR NOT NULL,
    parent_key VARCHAR NOT NULL,
    PRIMARY KEY (child_key, parent_key)
);
CREATE TABLE IF NOT EXISTS retention_raw_pending (
    archive_id VARCHAR PRIMARY KEY,
    expires_at TIMESTAMPTZ NOT NULL,
    root_id VARCHAR
);
CREATE TABLE IF NOT EXISTS managed_exports (
    artifact_id VARCHAR PRIMARY KEY,
    root_id VARCHAR NOT NULL,
    filename VARCHAR NOT NULL,
    stage_name VARCHAR NOT NULL,
    device BIGINT,
    inode BIGINT,
    mtime_ns BIGINT,
    stage_device BIGINT NOT NULL,
    stage_inode BIGINT NOT NULL,
    expires_at TIMESTAMPTZ,
    dependencies VARCHAR[] NOT NULL,
    policies JSON NOT NULL,
    status VARCHAR NOT NULL,
    UNIQUE (root_id, filename)
);
"""

HISTORY_DDL = """
CREATE TABLE IF NOT EXISTS market_offer_history (
    history_id VARCHAR NOT NULL,
    revision BIGINT NOT NULL CHECK (revision > 0),
    source_id VARCHAR NOT NULL,
    market_segment_id VARCHAR,
    source_market_mapping_id VARCHAR NOT NULL,
    instrument_id VARCHAR,
    source_instrument_mapping_id VARCHAR NOT NULL,
    resolution VARCHAR NOT NULL,
    period_start TIMESTAMPTZ NOT NULL,
    available_at TIMESTAMPTZ NOT NULL,
    first_response_id VARCHAR NOT NULL,
    content_fingerprint VARCHAR NOT NULL,
    observation_json JSON NOT NULL,
    PRIMARY KEY (history_id, revision)
);
CREATE TABLE IF NOT EXISTS history_deliveries (
    source_id VARCHAR NOT NULL,
    response_id VARCHAR NOT NULL,
    history_id VARCHAR NOT NULL,
    revision BIGINT NOT NULL,
    PRIMARY KEY (source_id, response_id, history_id)
);
"""

QUALITY_DDL = """
CREATE TABLE IF NOT EXISTS quality_assessments (
    assessment_id VARCHAR PRIMARY KEY,
    source_id VARCHAR NOT NULL,
    response_id VARCHAR NOT NULL,
    configuration_fingerprint VARCHAR NOT NULL,
    assessed_at TIMESTAMPTZ NOT NULL,
    expires_at TIMESTAMPTZ,
    dependencies VARCHAR[] NOT NULL,
    report_json JSON NOT NULL
);
"""

BAR_LINEAGE_DDL = """
CREATE TABLE IF NOT EXISTS verified_external_bar_inputs (
    source_id VARCHAR NOT NULL,
    response_id VARCHAR NOT NULL,
    observation_id VARCHAR NOT NULL,
    revision BIGINT NOT NULL CHECK (revision > 0),
    input_json JSON NOT NULL,
    PRIMARY KEY (source_id, response_id, observation_id, revision)
);
CREATE TABLE IF NOT EXISTS verified_bar_versions (
    bar_id VARCHAR NOT NULL,
    revision BIGINT NOT NULL,
    PRIMARY KEY (bar_id, revision)
);
"""
