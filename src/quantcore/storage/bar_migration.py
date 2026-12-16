"""Transactional migration of the TASK-012 Silver candle tables."""

from duckdb import DuckDBPyConnection

from quantcore.core.bars import PriceSemantics, StandardPriceMetric
from quantcore.storage.schema import BARS_DDL

LEGACY_TRADE_KEY = "trade-v1:"


def migrate_bars_v2(db: DuckDBPyConnection) -> None:
    db.execute("""
        CREATE TEMP TABLE bars_v2 AS
        WITH classified AS (
            SELECT b.*, coalesce(
                b.source_id = 'ccxt:kraken'
                AND json_extract_string(r.provenance_json, '$.source_type') = 'VENUE_API'
                AND json_extract_string(r.provenance_json, '$.source_market_namespace')
                    = 'kraken:public'
                AND json_extract_string(r.provenance_json, '$.source_market_id') = 'spot'
                AND json_extract_string(r.provenance_json, '$.endpoint') = 'ccxt.fetch_ohlcv'
                AND json_extract_string(r.provenance_json, '$.source_schema_version')
                    = 'kraken-spot-ohlc-v1',
                false
            ) AS verified
            FROM market_bars b JOIN source_responses r
              ON r.source_id = b.source_id AND r.response_id = b.first_response_id
        )
        SELECT * EXCLUDE (verified),
               bool_and(verified) OVER versions
                   AND min(quote_currency) OVER versions = max(quote_currency) OVER versions
                   AS known_trade_series
        FROM classified WINDOW versions AS (PARTITION BY bar_id)
    """)
    db.execute("""
        CREATE TEMP TABLE deliveries_v2 AS FROM bar_deliveries;
        DROP TABLE bar_deliveries;
        DROP TABLE market_bars;
    """)
    db.execute(BARS_DDL)
    db.execute(
        """
        INSERT INTO market_bars
        SELECT * EXCLUDE (known_trade_series),
               CASE WHEN known_trade_series THEN ? || bar_id || ':' || quote_currency
                    ELSE 'legacy-unknown:' || bar_id END,
               NULL,
               CASE WHEN known_trade_series THEN ? END,
               CASE WHEN known_trade_series THEN ? END,
               NULL, NULL, NULL, NULL, 'UNKNOWN', '[]'::JSON
        FROM bars_v2
        """,
        [LEGACY_TRADE_KEY, PriceSemantics.TRADE_BASED, StandardPriceMetric.EXECUTED_TRADE],
    )
    db.execute("""
        INSERT INTO bar_deliveries FROM deliveries_v2;
        DROP TABLE bars_v2;
        DROP TABLE deliveries_v2;
    """)
