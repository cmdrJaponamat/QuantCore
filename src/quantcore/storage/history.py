"""Silver storage for offer history, independent of snapshots and candles."""

from datetime import datetime
from hashlib import sha256
from json import dumps
from typing import NamedTuple

from duckdb import DuckDBPyConnection

from quantcore.adapters.base import HistoricalPriceObservation, HistoryResult
from quantcore.core.enums import MarketDataType
from quantcore.core.models import DataProvenance, DataUsagePolicy
from quantcore.storage.base import (
    SaveResult,
    SaveStatus,
    StorageConflictError,
    StorageFilter,
    StoredHistory,
)
from quantcore.storage.schema import encode_decimal


class PreparedHistory(NamedTuple):
    observation: HistoricalPriceObservation
    key: str
    fingerprint: str


def _digest(value: object) -> str:
    return sha256(
        dumps(value, ensure_ascii=False, sort_keys=True, default=str).encode()
    ).hexdigest()


def prepare_history(result: HistoryResult) -> list[PreparedHistory]:
    market = result.market
    prepared = []
    for row in sorted(result.observations, key=lambda value: value.period_start):
        item = row.instrument
        reference = row.data_type == MarketDataType.REFERENCE_HISTORY
        key = _digest(
            (
                market.source_id,
                market.source_market_namespace,
                market.source_region,
                market.source_market_id,
                item.source_instrument_namespace,
                item.source_instrument_id,
                item.source_variant_scope,
                item.source_bonus_key,
                item.instrument_id,
                item.instrument_variant_id,
                row.resolution,
                row.period_start,
                row.currency,
                row.aggregation_method,
                *((row.data_type.value,) if reference else ()),
            )
        )
        content = _digest(
            (
                row.period_end,
                row.observed_at,
                row.published_at,
                row.observation_state,
                row.period_status,
                row.is_final,
                row.availability_basis,
                {
                    key: encode_decimal(value, signed=reference)
                    for key, value in row.price_metrics.items()
                },
                {key: encode_decimal(value) for key, value in row.quantity_metrics.items()},
                result.provenance.normalizer_version,
                *((row.available_at,) if reference else ()),
            )
        )
        prepared.append(PreparedHistory(row, key, content))
    return prepared


def save_history_versions(
    db: DuckDBPyConnection, result: HistoryResult, prepared: list[PreparedHistory], now: datetime
) -> SaveResult:
    rows = []
    links = []
    revisions = 0
    source = result.market.source_id
    receipt = result.response.response_id
    reference = result.request.data_type == MarketDataType.REFERENCE_HISTORY
    latest_only = " QUALIFY row_number() OVER (PARTITION BY history_id ORDER BY revision DESC) = 1"
    registered = db.execute(
        """
            SELECT history_id, revision, content_fingerprint
            FROM market_offer_history WHERE history_id IN (SELECT unnest(?::VARCHAR[]))
            """
        + ("" if reference else latest_only),
        [[entry.key for entry in prepared]],
    ).fetchall()
    versions = {(key, rev): fingerprint for key, rev, fingerprint in registered}
    latest = {key: (rev, fingerprint) for key, rev, fingerprint in registered}
    for observation, key, content in prepared:
        previous = latest.get(key)
        if reference:
            revision = observation.revision
            known = versions.get((key, revision))
            if known is not None and known != content:
                raise StorageConflictError("Ревизия справочного курса уже зарегистрирована.")
            insert = known is None
        else:
            insert = previous is None or previous[1] != content
            revision = (previous[0] + int(insert)) if previous else 1
        if insert:
            revisions += int(previous is not None)
            stored = observation.model_copy(update={"revision": revision})
            rows.append(
                (
                    key,
                    revision,
                    source,
                    result.market.market_segment_id,
                    result.market.source_market_mapping_id,
                    observation.instrument.instrument_id,
                    observation.instrument.source_instrument_mapping_id,
                    observation.resolution,
                    observation.period_start,
                    max(now, observation.available_at or now),
                    receipt,
                    content,
                    stored.model_dump_json(),
                )
            )
        links.append((source, receipt, key, revision))
    if rows:
        db.executemany(
            "INSERT INTO market_offer_history VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", rows
        )
    if links:
        db.executemany("INSERT INTO history_deliveries VALUES (?, ?, ?, ?)", links)
    return SaveResult(
        status=SaveStatus.SAVED if rows or not links else SaveStatus.DUPLICATE,
        observations_written=len(rows),
        duplicates=len(links) - len(rows),
        rejected=result.response.records_rejected or 0,
        new_revisions=revisions,
    )


def read_history_rows(
    db: DuckDBPyConnection,
    selection: StorageFilter,
    now: datetime,
    *,
    reference_versions: bool = False,
) -> tuple[StoredHistory, ...]:
    filters = ["h.available_at <= ?", "(d.expires_at IS NULL OR d.expires_at > ?)"]
    params: list = [min(selection.as_of, now) if selection.as_of else now, now]
    for column in ("source_id", "market_segment_id", "source_market_mapping_id", "instrument_id"):
        if (value := getattr(selection, column)) is not None:
            filters.append(f"h.{column} = ?")
            params.append(value)
    for op, value in ((">=", selection.start), ("<", selection.end)):
        if value is not None:
            filters.append(f"h.period_start {op} ?")
            params.append(value)
    latest_only = "QUALIFY row_number() OVER (PARTITION BY history_id ORDER BY revision DESC) = 1"
    if reference_versions:
        filters.append(
            "json_extract_string(h.observation_json, '$.data_type') = 'REFERENCE_HISTORY'"
        )
        latest_only = ""
    else:
        filters.append(
            "coalesce(json_extract_string(h.observation_json, '$.data_type'), 'OFFER_HISTORY')"
            " = 'OFFER_HISTORY'"
        )
    rows = db.execute(
        f"""
            WITH visible AS (
                SELECT h.*, d.expires_at FROM market_offer_history h
                JOIN history_deadlines d USING (history_id, revision)
                WHERE {" AND ".join(filters)}
                {latest_only}
            )
            SELECT h.history_id, h.observation_json, r.provenance_json, p.policy_json,
                   r.ingested_at, h.available_at, h.expires_at
            FROM visible h
            JOIN source_responses r
              ON (r.source_id, r.response_id) = (h.source_id, h.first_response_id)
            JOIN data_usage_policies p ON (p.source_id, p.policy_id) = (r.source_id, r.policy_id)
            ORDER BY h.period_start, h.history_id, h.revision
        """,
        params,
    ).fetchall()
    return tuple(
        StoredHistory(
            observation_id=key,
            observation=HistoricalPriceObservation.model_validate_json(observation),
            provenance=DataProvenance.model_validate_json(provenance),
            usage_policy=DataUsagePolicy.model_validate_json(policy),
            ingested_at=ingested,
            available_at=available,
            expires_at=expiry,
        )
        for key, observation, provenance, policy, ingested, available, expiry in rows
    )
