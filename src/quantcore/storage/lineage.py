"""Resolve derived-bar references against Silver or a trusted external registration."""

from datetime import datetime

from duckdb import DuckDBPyConnection

from quantcore.adapters.base import MarketBarResult
from quantcore.core.bars import BarInput, BarInputKind
from quantcore.core.models import DataProvenance, DataUsagePolicy
from quantcore.storage.base import StoragePolicyError
from quantcore.storage.policy import earliest
from quantcore.storage.schema import BAR_LINEAGE_DDL

_VERIFIED_BAR = """
    SELECT b.available_at, d.expires_at
    FROM market_bars b JOIN bar_deadlines d USING (bar_id, revision)
    WHERE b.source_id = r.source_id AND b.first_response_id = r.response_id
      AND b.bar_id = ? AND b.revision = ?
      AND ((json_array_length(b.inputs) = 0 AND b.aggregation_method IS NULL) OR EXISTS (
          SELECT 1 FROM verified_bar_versions v
          WHERE (v.bar_id, v.revision) = (b.bar_id, b.revision)
      ))
"""
_OFFER = """
    SELECT s.available_at, s.expires_at
    FROM market_snapshots s JOIN market_offer_observations o
      USING (source_id, market_key, snapshot_id, revision)
    WHERE (s.source_id, s.market_key, s.snapshot_id, s.revision) =
          (r.source_id, r.market_key, r.snapshot_id, r.revision)
      AND s.first_response_id = r.response_id
      AND o.source_instrument_mapping_id = ? AND s.revision = ?
"""
_HISTORY = """
    SELECT h.available_at, d.expires_at
    FROM market_offer_history h JOIN history_deadlines d USING (history_id, revision)
    WHERE h.source_id = r.source_id AND h.first_response_id = r.response_id
      AND h.history_id = ? AND h.revision = ?
      AND coalesce(json_extract_string(h.observation_json, '$.data_type'),
                   'OFFER_HISTORY') = 'OFFER_HISTORY'
"""
_INPUT_QUERIES = {
    BarInputKind.MARKET_BAR: _VERIFIED_BAR,
    BarInputKind.OFFER: _OFFER,
    BarInputKind.OFFER_HISTORY: _HISTORY,
}


def install_bar_lineage(db: DuckDBPyConnection, *, migration_cutoff: datetime | None) -> None:
    db.execute(BAR_LINEAGE_DDL)
    if migration_cutoff is not None:
        # Mark old managed exports for normal cleanup if they depend on any unverified series.
        db.execute(
            """
            UPDATE managed_exports SET expires_at = least(expires_at, ?)
            WHERE EXISTS (
                SELECT 1 FROM market_bars b
                WHERE (json_array_length(b.inputs) > 0 OR b.aggregation_method IS NOT NULL)
                  AND list_contains(managed_exports.dependencies,
                                    retention_key(['bar', b.identity_key]))
            )
            """,
            [migration_cutoff],
        )


def input_key(item: BarInput) -> tuple:
    return (
        item.provenance.source_id,
        item.provenance.response_id,
        item.observation_id,
        item.revision,
    )


def registered_input(db: DuckDBPyConnection, item: BarInput) -> BarInput | None:
    stored = db.execute(
        """
        SELECT input_json FROM verified_external_bar_inputs
        WHERE (source_id, response_id, observation_id, revision) = (?, ?, ?, ?)
        """,
        input_key(item),
    ).fetchone()
    return BarInput.model_validate_json(stored[0]) if stored else None


def verify_bar_inputs(
    db: DuckDBPyConnection, result: MarketBarResult, now: datetime
) -> dict[str, datetime | None]:
    deadlines: dict[str, datetime | None] = {}
    for bar in result.observations:
        for item in bar.inputs:
            encoded = item.model_dump_json()
            if encoded not in deadlines:
                deadlines[encoded] = _verify_input(db, item, now)
    return deadlines


def _verify_input(db: DuckDBPyConnection, item: BarInput, now: datetime) -> datetime | None:
    if item.revision is None or item.available_at > now:
        raise StoragePolicyError("Не подтверждена ревизия или доступность входного наблюдения.")
    if item.kind == BarInputKind.EXTERNAL:
        if registered_input(db, item) != item:
            raise StoragePolicyError("Внешнее наблюдение не зарегистрировано или изменено.")
        return item.expires_at

    source, response, observation, revision = input_key(item)
    row = db.execute(
        f"""
        SELECT r.policy_id, r.provenance_json, p.policy_json,
               o.available_at, least(r.expires_at, d.expires_at, o.expires_at)
        FROM source_responses r JOIN data_usage_policies p USING (source_id, policy_id)
        LEFT JOIN effective_retention_deadlines d ON d.retention_key =
            retention_key(['response', r.source_id, r.response_id])
        CROSS JOIN LATERAL ({_INPUT_QUERIES[item.kind]}) o
        WHERE r.source_id = ? AND r.response_id = ?
        """,
        [observation, revision, source, response],
    ).fetchone()
    if row is None:
        raise StoragePolicyError("Входное наблюдение и его ревизия не подтверждены доставкой.")
    policy_id, provenance, policy, available_at, expiry = row
    if policy_id != item.usage_policy.usage_policy_id:
        raise StoragePolicyError("Политика входа не совпадает с политикой доставки.")
    canonical = DataProvenance.model_validate_json(provenance)
    if (
        item.provenance != canonical
        or item.usage_policy != DataUsagePolicy.model_validate_json(policy)
        or item.available_at != available_at
    ):
        raise StoragePolicyError("Происхождение, время или правила входа не совпадают с доставкой.")
    expiry = earliest(expiry, item.expires_at)
    if expiry is not None and expiry <= now:
        raise StoragePolicyError("Истёк разрешённый срок хранения входного наблюдения.")
    return expiry
