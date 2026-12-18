"""As-of snapshot and offer queries for Silver reads and exports."""

from datetime import datetime

import duckdb
from pydantic import TypeAdapter

from quantcore.adapters.base import InstrumentCatalog
from quantcore.core.models import (
    DataProvenance,
    DataQualityIssue,
    DataUsagePolicy,
    MarketOfferSnapshot,
    MarketSnapshot,
    SourceMarketMapping,
    SourceResponse,
)
from quantcore.storage.base import StorageFilter, StoredSnapshot
from quantcore.storage.schema import OBSERVATION_COLUMNS

_ISSUES = TypeAdapter(tuple[DataQualityIssue, ...])
SNAPSHOT_KEY = "source_id, market_key, snapshot_id, revision"
OFFER_COLUMNS = ", ".join(f"o.{column}" for column in OBSERVATION_COLUMNS)
_STORED_SELECTION = """
    s.snapshot_json, s.market_json, r.response_json, r.provenance_json,
    p.policy_json, r.status, CAST(r.ingested_at AS VARCHAR),
    CAST(s.available_at AS VARCHAR), CAST(s.expires_at AS VARCHAR),
    s.catalog_json, s.quality_issues_json
"""
_DELIVERY_JOIN = """
    JOIN source_responses r
      ON r.source_id = s.source_id AND r.response_id = s.first_response_id
    JOIN data_usage_policies p ON p.source_id = r.source_id AND p.policy_id = r.policy_id
"""


def _visible(
    now: datetime,
    selection: StorageFilter,
    *,
    snapshot_id: str | None = None,
    revision: int | None = None,
) -> tuple[str, list]:
    cutoff = min(selection.as_of, now) if selection.as_of is not None else now
    expiry = "least(s.expires_at, scope.expires_at, receipt.expires_at)"
    conditions = ["available_at <= ?", f"({expiry} IS NULL OR {expiry} > ?)"]
    params = [cutoff, now]
    for field, value in (
        ("source_id", selection.source_id),
        ("market_segment_id", selection.market_segment_id),
        ("source_market_mapping_id", selection.source_market_mapping_id),
        ("snapshot_id", snapshot_id),
        ("revision", revision),
    ):
        if value is not None:
            conditions.append(f"{field} = ?")
            params.append(value)
    for operator, value in ((">=", selection.start), ("<", selection.end)):
        if value is not None:
            conditions.append(f"observed_at {operator} ?")
            params.append(value)
    return (
        f"""
        WITH visible AS (
            SELECT s.* REPLACE ({expiry} AS expires_at)
            FROM market_snapshots s
            LEFT JOIN effective_retention_deadlines scope ON scope.retention_key =
                retention_key(['snapshot', s.source_id, s.market_key, s.snapshot_id])
            LEFT JOIN effective_retention_deadlines receipt ON receipt.retention_key =
                retention_key(['response', s.source_id, s.first_response_id])
            WHERE {" AND ".join(conditions)}
            QUALIFY row_number() OVER (
                PARTITION BY source_id, market_key, snapshot_id
                ORDER BY CASE completeness WHEN 'COMPLETE' THEN 0
                                            WHEN 'PARTIAL' THEN 1 ELSE 2 END,
                         coalesce(published_at, available_at) DESC, revision DESC
            ) = 1
        )
    """,
        params,
    )


def select_snapshots(
    db: duckdb.DuckDBPyConnection,
    now: datetime,
    selection: StorageFilter,
    *,
    snapshot_id: str | None = None,
    revision: int | None = None,
) -> tuple[StoredSnapshot, ...]:
    visible, params = _visible(now, selection, snapshot_id=snapshot_id, revision=revision)
    instrument = ""
    if selection.instrument_id is not None:
        instrument = f"""
            WHERE EXISTS (
                SELECT 1 FROM market_offer_observations o JOIN visible v USING ({SNAPSHOT_KEY})
                WHERE v.source_id = s.source_id AND v.market_key = s.market_key
                  AND v.snapshot_id = s.snapshot_id AND v.revision = s.revision
                  AND o.instrument_id = ?
            )
        """
        params.append(selection.instrument_id)
    rows = db.execute(
        f"{visible} SELECT {_STORED_SELECTION} FROM visible s {_DELIVERY_JOIN} {instrument} "
        "ORDER BY s.observed_at, s.source_id, s.market_key, s.snapshot_id",
        params,
    ).fetchall()
    return tuple(
        StoredSnapshot(
            snapshot=MarketSnapshot.model_validate_json(snap),
            market=SourceMarketMapping.model_validate_json(market),
            response=SourceResponse.model_validate_json(response),
            provenance=DataProvenance.model_validate_json(provenance),
            usage_policy=DataUsagePolicy.model_validate_json(policy),
            status=status,
            ingested_at=ingested,
            available_at=available,
            expires_at=expiry,
            catalog=InstrumentCatalog.model_validate_json(catalog) if catalog else None,
            quality_issues=_ISSUES.validate_json(issues),
        )
        for (
            snap,
            market,
            response,
            provenance,
            policy,
            status,
            ingested,
            available,
            expiry,
            catalog,
            issues,
        ) in rows
    )


def select_offers(
    now: datetime,
    selection: StorageFilter,
    *,
    snapshot_id: str | None = None,
    revision: int | None = None,
) -> tuple[str, str, list]:
    cte, params = _visible(now, selection, snapshot_id=snapshot_id, revision=revision)
    where = ""
    if selection.instrument_id is not None:
        where = "WHERE o.instrument_id = ?"
        params.append(selection.instrument_id)
    source = f"""
        FROM market_offer_observations o JOIN visible s USING ({SNAPSHOT_KEY})
        {_DELIVERY_JOIN} {where}
    """
    return cte, source, params


def read_offers(
    db: duckdb.DuckDBPyConnection,
    now: datetime,
    selection: StorageFilter,
    *,
    snapshot_id: str | None,
    revision: int | None,
) -> tuple[MarketOfferSnapshot, ...]:
    cte, source, params = select_offers(now, selection, snapshot_id=snapshot_id, revision=revision)
    rows = db.execute(
        f"""
        {cte}
        SELECT s.source_id, s.source_market_mapping_id, s.market_segment_id,
               s.snapshot_id, s.revision, CAST(s.observed_at AS VARCHAR),
               CAST(r.received_at AS VARCHAR),
               json_extract_string(r.provenance_json, '$.provenance_id'),
               {OFFER_COLUMNS}
        {source}
        ORDER BY s.observed_at, s.source_id, s.market_key, s.snapshot_id,
                 o.source_instrument_mapping_id
    """,
        params,
    ).fetchall()
    return tuple(
        MarketOfferSnapshot(
            source_id=source_id,
            source_market_mapping_id=mapping,
            market_segment_id=segment,
            snapshot_id=snapshot,
            snapshot_revision=revision,
            observed_at=observed,
            received_at=received,
            provenance_id=provenance,
            **dict(zip(OBSERVATION_COLUMNS, fields, strict=True)),
        )
        for (
            source_id,
            mapping,
            segment,
            snapshot,
            revision,
            observed,
            received,
            provenance,
            *fields,
        ) in rows
    )
