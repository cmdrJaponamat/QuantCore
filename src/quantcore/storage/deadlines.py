"""Shared expiry identities used by persistence, read filters and cleanup."""

from datetime import datetime

from duckdb import DuckDBPyConnection

from quantcore.storage.base import StoragePolicyError
from quantcore.storage.schema import BARS_DDL, DDL, HISTORY_DDL, QUALITY_DDL, RETENTION_DDL


def install_retention(db: DuckDBPyConnection) -> None:
    db.execute(RETENTION_DDL)
    db.execute(HISTORY_DDL)
    db.execute(QUALITY_DDL)
    prepare_retention_views(db)


def prepare_retention_views(db: DuckDBPyConnection) -> None:
    db.execute("""
        CREATE OR REPLACE TEMP MACRO retention_key(parts) AS sha256(to_json(parts));
        CREATE OR REPLACE TEMP VIEW effective_retention_deadlines AS
        WITH RECURSIVE inherited(retention_key, expires_at) AS (
            SELECT retention_key, expires_at FROM retention_deadlines
            UNION
            SELECT d.child_key, i.expires_at
            FROM retention_dependencies d JOIN inherited i ON i.retention_key = d.parent_key
        )
        SELECT retention_key, min(expires_at) AS expires_at FROM inherited GROUP BY retention_key;
        CREATE OR REPLACE TEMP VIEW bar_deadlines AS
        SELECT b.bar_id, b.revision, least(
            own.expires_at,
            origin.expires_at,
            (SELECT min(d.expires_at) FROM json_each(b.inputs) i
             JOIN effective_retention_deadlines d ON d.retention_key = retention_key([
                 'response', json_extract_string(i.value, '$.provenance.source_id'),
                 json_extract_string(i.value, '$.provenance.response_id')
             ]))
        ) AS expires_at
        FROM market_bars b
        LEFT JOIN effective_retention_deadlines own
            ON own.retention_key = retention_key(['bar', b.identity_key])
        LEFT JOIN effective_retention_deadlines origin
            ON origin.retention_key = retention_key(['response', b.source_id, b.first_response_id]);
        CREATE OR REPLACE TEMP VIEW history_deadlines AS
        SELECT h.history_id, h.revision, least(scope.expires_at, receipt.expires_at) AS expires_at
        FROM market_offer_history h
        LEFT JOIN effective_retention_deadlines scope
            ON scope.retention_key = retention_key(['history', h.history_id])
        LEFT JOIN effective_retention_deadlines receipt
            ON receipt.retention_key = retention_key(
                ['response', h.source_id, h.first_response_id]
            );
        CREATE OR REPLACE TEMP VIEW quality_deadlines AS
        SELECT a.* EXCLUDE (expires_at), least(a.expires_at, (
            SELECT min(d.expires_at) FROM unnest(a.dependencies) k(key)
            JOIN effective_retention_deadlines d ON d.retention_key = k.key
        )) AS expires_at
        FROM quality_assessments a
        JOIN source_responses r USING (source_id, response_id);
    """)


def migrate_retention(db: DuckDBPyConnection, version: int) -> None:
    # DuckDB 2.0 cannot delete a parent and its FK children in the same transaction.
    # Preserve primary keys and enforce these links on the single-writer paths.
    db.execute("""
        CREATE TEMP TABLE old_snapshots AS FROM market_snapshots;
        CREATE TEMP TABLE old_offers AS FROM market_offer_observations;
        DROP TABLE market_offer_observations;
        DROP TABLE market_snapshots;
    """)
    db.execute(DDL[DDL.index("CREATE TABLE market_snapshots") :])
    db.execute("""
        INSERT INTO market_snapshots FROM old_snapshots;
        INSERT INTO market_offer_observations FROM old_offers;
        DROP TABLE old_snapshots;
        DROP TABLE old_offers;
    """)
    if version == 3:
        db.execute("""
            CREATE TEMP TABLE old_bars AS FROM market_bars;
            CREATE TEMP TABLE old_deliveries AS FROM bar_deliveries;
            DROP TABLE bar_deliveries;
            DROP TABLE market_bars;
        """)
        db.execute(BARS_DDL)
        db.execute("""
            ALTER TABLE market_bars ADD COLUMN price_domain VARCHAR DEFAULT 'POSITIVE';
            INSERT INTO market_bars BY NAME FROM old_bars;
            INSERT INTO bar_deliveries FROM old_deliveries;
            DROP TABLE old_bars;
            DROP TABLE old_deliveries;
        """)
    elif version == 1:
        db.execute(BARS_DDL)
    install_retention(db)
    db.execute("""
        INSERT INTO retention_deadlines
        SELECT retention_key(['snapshot', source_id, market_key, snapshot_id]), min(expires_at)
        FROM market_snapshots WHERE expires_at IS NOT NULL
        GROUP BY source_id, market_key, snapshot_id
        UNION ALL
        SELECT retention_key(['response', source_id, response_id]), expires_at
        FROM source_responses WHERE expires_at IS NOT NULL
        ON CONFLICT (retention_key) DO UPDATE
        SET expires_at = least(retention_deadlines.expires_at, excluded.expires_at)
    """)
    db.execute("""
        INSERT INTO retention_deadlines
        SELECT retention_key(['response', r.source_id, r.response_id]), d.expires_at
        FROM source_responses r JOIN retention_deadlines d
          ON d.retention_key = retention_key(['snapshot', r.source_id, r.market_key, r.snapshot_id])
        ON CONFLICT (retention_key) DO UPDATE
        SET expires_at = least(retention_deadlines.expires_at, excluded.expires_at)
    """)


def bound_deadline(
    db: DuckDBPyConnection, parts: list[str], deadline: datetime | None, now: datetime
) -> datetime | None:
    if deadline is not None:
        db.execute(
            """
            INSERT INTO retention_deadlines VALUES (retention_key(?::VARCHAR[]), ?)
            ON CONFLICT (retention_key) DO UPDATE
            SET expires_at = least(retention_deadlines.expires_at, excluded.expires_at)
        """,
            [parts, deadline],
        )
    row = db.execute(
        "SELECT expires_at FROM effective_retention_deadlines "
        "WHERE retention_key = retention_key(?::VARCHAR[])",
        [parts],
    ).fetchone()
    if row is not None:
        deadline = row[0]
        if deadline <= now:
            raise StoragePolicyError("Повторная обработка не продлевает срок хранения.")
    return deadline


def tighten_snapshot_responses(
    db: DuckDBPyConnection, source: str, market: str, snapshot_id: str, expiry: datetime
) -> None:
    db.execute(
        """
        INSERT INTO retention_deadlines
        SELECT retention_key(['response', source_id, response_id]), ?
        FROM source_responses WHERE source_id = ? AND market_key = ? AND snapshot_id = ?
        ON CONFLICT (retention_key) DO UPDATE
        SET expires_at = least(retention_deadlines.expires_at, excluded.expires_at)
    """,
        [expiry, source, market, snapshot_id],
    )
