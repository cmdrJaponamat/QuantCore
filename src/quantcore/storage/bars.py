"""Statements for specialized, versioned trading candles in Silver."""

from datetime import datetime
from hashlib import sha256
from json import dumps

from duckdb import DuckDBPyConnection

from quantcore.adapters.base import MarketBarResult
from quantcore.core.bars import MarketBar
from quantcore.core.models import DataProvenance
from quantcore.storage.base import SaveResult, SaveStatus, StorageConflictError, StorageFilter
from quantcore.storage.schema import DECIMAL_TYPE, encode_decimal

_BAR_FIELDS = ("open", "high", "low", "close", "volume")
BAR_SELECTION = """
    b.source_id, b.market_segment_id, b.instrument_id, b.timeframe,
    b.open_time, b.close_time, b.open, b.high, b.low, b.close, b.volume,
    b.quote_currency, b.volume_unit, b.is_closed, r.received_at, b.available_at, b.revision
"""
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
)


def _hash(value: object) -> str:
    return sha256(
        dumps(value, ensure_ascii=False, sort_keys=True, default=str).encode()
    ).hexdigest()


def prepare_bars(result: MarketBarResult) -> list[tuple]:
    market = result.market
    prepared = []
    for bar in sorted(result.observations, key=lambda value: value.open_time):
        key = _hash(
            (
                bar.source_id,
                market.source_market_namespace,
                market.source_region,
                market.source_market_id,
                bar.instrument_id,
                bar.timeframe,
                bar.open_time,
            )
        )
        amounts = tuple(encode_decimal(getattr(bar, field)) for field in _BAR_FIELDS)
        fingerprint = _hash(
            (
                amounts,
                bar.is_closed,
                bar.quote_currency,
                bar.volume_unit,
                result.provenance.normalizer_version,
            )
        )
        prepared.append((bar, key, fingerprint, amounts))
    return prepared


def save_bar_versions(
    db: DuckDBPyConnection, result: MarketBarResult, prepared: list[tuple], now: datetime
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
            SELECT bar_id, revision, content_fingerprint, is_closed
            FROM market_bars WHERE bar_id IN (SELECT unnest(?::VARCHAR[]))
            QUALIFY row_number() OVER (PARTITION BY bar_id ORDER BY revision DESC) = 1
            """,
            [[entry[1] for entry in prepared]],
        ).fetchall()
    }
    for bar, key, fingerprint, amounts in prepared:
        previous = latest.get(key)
        if previous is not None and previous[1] == fingerprint:
            revision = previous[0]
        else:
            if previous is not None and previous[2] and not bar.is_closed:
                # A delayed open observation cannot supersede a closed candle.
                raise StorageConflictError("Открытая свеча получена после закрытой версии.")
            revision = previous[0] + 1 if previous else 1
            revisions += int(previous is not None)
            rows.append(
                (
                    key,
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
                )
            )
        links.append((source, response_id, key, revision))

    if rows:
        casts = ", ".join(f"?::{DECIMAL_TYPE}" for _ in _BAR_FIELDS)
        db.executemany(
            f"INSERT INTO market_bars VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, {casts}, "
            "?, ?, ?, ?, ?, ?)",
            rows,
        )
    if links:
        db.executemany("INSERT INTO bar_deliveries VALUES (?, ?, ?, ?)", links)
    return SaveResult(
        status=SaveStatus.SAVED if rows or not links else SaveStatus.DUPLICATE,
        observations_written=len(rows),
        duplicates=len(links) - len(rows),
        rejected=result.response.records_rejected or 0,
        new_revisions=revisions,
    )


def bar_query(selection: StorageFilter, now: datetime) -> tuple[str, str, list]:
    predicates = ["b.available_at <= ?"]
    params: list = [min(selection.as_of, now) if selection.as_of else now]
    for column in ("source_id", "market_segment_id", "source_market_mapping_id", "instrument_id"):
        value = getattr(selection, column)
        if value is not None:
            predicates.append(f"b.{column} = ?")
            params.append(value)
    for op, value in ((">=", selection.start), ("<", selection.end)):
        if value is not None:
            predicates.append(f"b.open_time {op} ?")
            params.append(value)
    where = " AND ".join(predicates)
    cte = f"""
        WITH visible AS (
            SELECT b.* FROM market_bars b WHERE {where}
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
        f"""{cte} SELECT {BAR_SELECTION}, r.provenance_json {source}
            ORDER BY b.open_time, b.bar_id""",
        params,
    ).fetchall()
    return tuple(
        MarketBar(
            **dict(zip(READ_FIELDS, row[:-1], strict=True)),
            provenance=DataProvenance.model_validate_json(row[-1]),
        )
        for row in rows
    )
