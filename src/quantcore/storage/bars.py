"""Versioned price observations in Silver."""

from datetime import datetime
from hashlib import sha256
from json import dumps
from typing import NamedTuple

from duckdb import DuckDBPyConnection
from pydantic import TypeAdapter

from quantcore.adapters.base import MarketBarResult
from quantcore.core.bars import BarInput, MarketBar, PriceSemantics, StandardPriceMetric
from quantcore.core.enums import Completeness, PriceDomain
from quantcore.core.models import DataProvenance
from quantcore.storage.bar_migration import LEGACY_TRADE_KEY
from quantcore.storage.base import OutOfOrderRevisionError, SaveResult, SaveStatus, StorageFilter
from quantcore.storage.schema import DECIMAL_TYPE, encode_decimal

_BAR_FIELDS = ("open", "high", "low", "close", "volume")
_EXTRA_FIELDS = (
    "instrument_variant_id",
    "price_semantics",
    "price_metric",
    "aggregation_method",
    "aggregation_version",
    "observation_count",
    "coverage",
    "completeness",
    "inputs",
    "price_domain",
)
BAR_SELECTION = """
    b.source_id, b.market_segment_id, b.instrument_id, b.timeframe,
    b.open_time, b.close_time, b.open, b.high, b.low, b.close, b.volume,
    b.quote_currency, b.volume_unit, b.is_closed, r.received_at, b.available_at, b.revision,
""" + ", ".join(f"b.{field}" for field in _EXTRA_FIELDS)
READ_FIELDS = (
    "source_id",
    "market_segment_id",
    "instrument_id",
    "timeframe",
    "open_time",
    "close_time",
    *_BAR_FIELDS,
    "quote_currency",
    "volume_unit",
    "is_closed",
    "received_at",
    "available_at",
    "revision",
    *_EXTRA_FIELDS,
)
_INPUTS = TypeAdapter(tuple[BarInput, ...])


class PreparedBar(NamedTuple):
    bar: MarketBar
    identity: str
    fingerprint: str
    amounts: tuple
    extras: tuple
    legacy_id: str | None


def _hash(value: object) -> str:
    return sha256(
        dumps(value, ensure_ascii=False, sort_keys=True, default=str).encode()
    ).hexdigest()


def prepare_bars(result: MarketBarResult) -> list[PreparedBar]:
    market = result.market
    prepared = []
    for bar in sorted(result.observations, key=lambda value: value.open_time):
        key = (
            bar.source_id,
            market.source_market_namespace,
            market.source_region,
            market.source_market_id,
            bar.instrument_id,
            bar.timeframe,
            bar.open_time,
        )
        implicit_trade = (
            bar.instrument_variant_id is None
            and bar.price_semantics == PriceSemantics.TRADE_BASED
            and bar.price_metric == StandardPriceMetric.EXECUTED_TRADE
            and bar.aggregation_method is None
            and bar.price_domain == PriceDomain.POSITIVE
        )
        old_id = _hash(key) if implicit_trade else None
        identity = (
            f"{LEGACY_TRADE_KEY}{old_id}:{bar.quote_currency}"
            if old_id is not None
            else _hash(
                (
                    *key,
                    *(
                        bar.series_dimensions[:-1]
                        if bar.price_domain == PriceDomain.POSITIVE
                        else bar.series_dimensions
                    ),
                )
            )
        )
        amounts = tuple(
            encode_decimal(getattr(bar, field), signed=field != "volume") for field in _BAR_FIELDS
        )
        inputs = sorted(
            bar.inputs,
            key=lambda item: (
                item.provenance.source_id,
                item.observation_id,
                item.revision or 0,
                item.kind,
                item.provenance.response_id,
            ),
        )
        coverage = encode_decimal(bar.coverage)
        extras = (
            bar.instrument_variant_id,
            bar.price_semantics,
            bar.price_metric,
            bar.aggregation_method,
            bar.aggregation_version,
            bar.observation_count,
            coverage,
            bar.completeness,
            _INPUTS.dump_json(tuple(inputs)).decode(),
            bar.price_domain,
        )
        content = (
            amounts,
            bar.is_closed,
            bar.quote_currency,
            bar.volume_unit,
            result.provenance.normalizer_version,
        )
        # The v2 fingerprint is retained for unchanged exchange candles on migration.
        legacy_content = (
            old_id is not None
            and bar.volume is not None
            and bar.observation_count is None
            and bar.coverage is None
            and bar.completeness == Completeness.UNKNOWN
            and not inputs
        )
        prepared.append(
            PreparedBar(
                bar,
                identity,
                _hash(
                    content
                    if legacy_content
                    else (
                        *content,
                        *(extras[:-1] if bar.price_domain == PriceDomain.POSITIVE else extras),
                    )
                ),
                amounts,
                extras,
                old_id if legacy_content else None,
            )
        )
    return prepared


def save_bar_versions(
    db: DuckDBPyConnection, result: MarketBarResult, prepared: list[PreparedBar], now: datetime
) -> SaveResult:
    rows = []
    links = []
    revisions = 0
    source = result.market.source_id
    response_id = result.response.response_id
    latest = {
        row[0]: row[1:]
        for row in db.execute(
            """
            SELECT identity_key, bar_id, revision, content_fingerprint, is_closed
            FROM market_bars WHERE identity_key IN (SELECT unnest(?::VARCHAR[]))
            QUALIFY row_number() OVER (PARTITION BY identity_key ORDER BY revision DESC) = 1
            """,
            [[entry.identity for entry in prepared]],
        ).fetchall()
    }
    for bar, identity, fingerprint, amounts, extras, _ in prepared:
        previous = latest.get(identity)
        bar_id = previous[0] if previous is not None else _hash(("v3", identity))
        if previous is not None and previous[2] == fingerprint:
            revision = previous[1]
        else:
            if previous is not None and previous[3] and not bar.is_closed:
                raise OutOfOrderRevisionError("Открытая свеча получена после закрытой версии.")
            revision = previous[1] + 1 if previous else 1
            revisions += int(previous is not None)
            rows.append(
                (
                    bar_id,
                    revision,
                    source,
                    bar.market_segment_id,
                    result.market.source_market_mapping_id,
                    bar.instrument_id,
                    bar.timeframe.value,
                    bar.open_time,
                    bar.close_time,
                    *amounts,
                    bar.quote_currency,
                    bar.volume_unit,
                    bar.is_closed,
                    response_id,
                    max(now, bar.available_at),
                    fingerprint,
                    identity,
                    *extras,
                )
            )
        links.append((source, response_id, bar_id, revision))

    if rows:
        casts = ", ".join(f"?::{DECIMAL_TYPE}" for _ in _BAR_FIELDS)
        extras = ", ".join("?" for _ in _EXTRA_FIELDS)
        db.executemany(
            f"INSERT INTO market_bars VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, {casts}, "
            f"?, ?, ?, ?, ?, ?, ?, {extras})",
            rows,
        )
    if links:
        db.executemany("INSERT INTO bar_deliveries VALUES (?, ?, ?, ?)", links)
    if any(entry.bar.requires_derived_permission for entry in prepared):
        mark_verified_bars(db, source, response_id)
    return SaveResult(
        status=SaveStatus.SAVED if rows or not links else SaveStatus.DUPLICATE,
        observations_written=len(rows),
        duplicates=len(links) - len(rows),
        rejected=result.response.records_rejected or 0,
        new_revisions=revisions,
    )


def mark_verified_bars(db: DuckDBPyConnection, source_id: str, response_id: str) -> None:
    db.execute(
        """
        INSERT INTO verified_bar_versions
        SELECT b.bar_id, b.revision FROM market_bars b
        JOIN bar_deliveries d USING (bar_id, revision)
        WHERE d.source_id = ? AND d.response_id = ?
          AND (json_array_length(b.inputs) > 0 OR b.aggregation_method IS NOT NULL)
        ON CONFLICT DO NOTHING
        """,
        [source_id, response_id],
    )


def bar_query(selection: StorageFilter, now: datetime) -> tuple[str, str, list]:
    predicates = [
        "b.available_at <= ?",
        "(d.expires_at IS NULL OR d.expires_at > ?)",
        """((json_array_length(b.inputs) = 0 AND b.aggregation_method IS NULL) OR EXISTS (
            SELECT 1 FROM verified_bar_versions v
            WHERE (v.bar_id, v.revision) = (b.bar_id, b.revision)
        ))""",
    ]
    params: list = [min(selection.as_of, now) if selection.as_of else now, now]
    for column in (
        "source_id",
        "market_segment_id",
        "source_market_mapping_id",
        "instrument_id",
        "instrument_variant_id",
        "timeframe",
        "quote_currency",
        "price_semantics",
        "price_metric",
        "aggregation_method",
    ):
        value = getattr(selection, column, None)
        if value is not None:
            predicates.append(f"b.{column} = ?")
            params.append(value)
    for op, value in ((">=", selection.start), ("<", selection.end)):
        if value is not None:
            predicates.append(f"b.open_time {op} ?")
            params.append(value)
    where = " AND ".join(predicates)
    cte = f"""
        WITH RECURSIVE visible AS (
            SELECT b.*, d.expires_at AS retention_expiry
            FROM market_bars b JOIN bar_deadlines d USING (bar_id, revision)
            WHERE {where}
            QUALIFY row_number() OVER (PARTITION BY bar_id ORDER BY revision DESC) = 1
        )
    """
    source = """
        FROM visible b JOIN source_responses r
          ON r.source_id = b.source_id AND r.response_id = b.first_response_id
    """
    return cte, source, params


def read_bar_rows(
    db: DuckDBPyConnection, selection: StorageFilter, now: datetime
) -> tuple[MarketBar, ...]:
    cte, source, params = bar_query(selection, now)
    rows = db.execute(
        f"""{cte} SELECT {BAR_SELECTION}, b.bar_id, b.retention_expiry, r.provenance_json {source}
            ORDER BY b.open_time, b.bar_id""",
        params,
    ).fetchall()
    results = []
    for *fields, bar_id, expiry, provenance in rows:
        values = dict(zip(READ_FIELDS, fields, strict=True))
        values["inputs"] = _INPUTS.validate_json(values["inputs"])
        results.append(
            MarketBar(
                **values,
                observation_id=bar_id,
                expires_at=expiry,
                provenance=DataProvenance.model_validate_json(provenance),
            )
        )
    return tuple(results)
