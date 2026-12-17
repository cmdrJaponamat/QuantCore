"""Bounded ECB EXR pilot; market payload stays in a local directory outside Git."""

import argparse
import csv
import hashlib
import io
import json
import resource
import time
from datetime import date
from decimal import Decimal, InvalidOperation
from pathlib import Path

import duckdb
import httpx

URL = "https://data-api.ecb.europa.eu/service/data/EXR/D.USD+GBP+JPY+CHF+AUD+CAD.EUR.SP00.A"
PARAMS = {"startPeriod": "2019-01-01", "endPeriod": "2019-03-31"}
CURRENCIES = frozenset({"USD", "GBP", "JPY", "CHF", "AUD", "CAD"})
RAW_LIMIT = 2 * 1024 * 1024
STAGING_LIMIT = 100 * 1024 * 1024


def pilot(output: Path, *, offline: bool) -> dict:
    output = output.resolve()
    root = Path(__file__).resolve().parents[1]
    if output == root or root in output.parents:
        raise ValueError("market_payload_must_stay_outside_git")
    output.mkdir(parents=True, exist_ok=True)
    raw_path = output / "ecb-exr-2019-q1.csv"
    started = time.monotonic()
    cpu_before = resource.getrusage(resource.RUSAGE_SELF)
    if offline:
        raw = raw_path.read_bytes()
        network_bytes = 0
    else:
        response = httpx.get(URL, params=PARAMS, headers={"Accept": "text/csv"}, timeout=120)
        response.raise_for_status()
        if response.headers.get("content-type", "").split(";")[0] != "text/csv":
            raise ValueError("unexpected_ecb_content_type")
        raw = response.content
        network_bytes = len(raw)
    if not raw or len(raw) > RAW_LIMIT:
        raise ValueError("raw_budget_exceeded")
    digest = hashlib.sha256(raw).hexdigest()
    if raw_path.exists():
        if hashlib.sha256(raw_path.read_bytes()).hexdigest() != digest:
            raise ValueError("source_revision_requires_new_snapshot")
    else:
        raw_path.write_bytes(raw)
    loaded_at = time.monotonic()

    reader = csv.DictReader(io.StringIO(raw.decode("utf-8-sig")))
    expected = {
        "KEY",
        "FREQ",
        "CURRENCY",
        "CURRENCY_DENOM",
        "EXR_TYPE",
        "EXR_SUFFIX",
        "TIME_PERIOD",
        "OBS_VALUE",
        "OBS_STATUS",
        "SOURCE_AGENCY",
    }
    if not expected <= set(reader.fieldnames or ()):
        raise ValueError("unexpected_ecb_schema")
    rows = []
    seen = set()
    statuses = {}
    for row in reader:
        currency = row["CURRENCY"]
        day = date.fromisoformat(row["TIME_PERIOD"])
        key = row["KEY"]
        if currency not in CURRENCIES or key != f"EXR.D.{currency}.EUR.SP00.A":
            raise ValueError("unexpected_ecb_series")
        if not date(2019, 1, 1) <= day <= date(2019, 3, 31):
            raise ValueError("holdout_or_period_violation")
        if row["FREQ"] != "D" or row["CURRENCY_DENOM"] != "EUR":
            raise ValueError("unexpected_quote_direction")
        if row["EXR_TYPE"] != "SP00" or row["EXR_SUFFIX"] != "A":
            raise ValueError("unexpected_rate_semantics")
        if (key, day) in seen:
            raise ValueError("duplicate_observation")
        seen.add((key, day))
        try:
            value = Decimal(row["OBS_VALUE"])
        except (InvalidOperation, TypeError) as exc:
            raise ValueError("invalid_rate") from exc
        if not value.is_finite() or value <= 0:
            raise ValueError("invalid_rate")
        statuses[row["OBS_STATUS"]] = statuses.get(row["OBS_STATUS"], 0) + 1
        rows.append((key, currency, day.isoformat(), str(value), row["OBS_STATUS"], digest))
    if {row[1] for row in rows} != CURRENCIES:
        raise ValueError("missing_currency")
    parsed_at = time.monotonic()

    db_path = output / "ecb-exr-2019-q1.duckdb"
    parquet_path = output / "ecb-exr-2019-q1.parquet"
    with duckdb.connect(str(db_path)) as db:
        db.execute("SET threads = 1")
        db.execute("SET memory_limit = '128MB'")
        db.execute(
            "CREATE TABLE IF NOT EXISTS exr (series VARCHAR, currency VARCHAR, "
            "observed_date DATE, value VARCHAR, status VARCHAR, raw_sha256 VARCHAR, "
            "PRIMARY KEY (series, observed_date))"
        )
        db.executemany("INSERT OR REPLACE INTO exr VALUES (?, ?, ?, ?, ?, ?)", rows)
        count = db.execute("SELECT count(*) FROM exr").fetchone()[0]
        if count != len(rows):
            raise ValueError("storage_count_mismatch")
        safe_parquet_path = str(parquet_path).replace("'", "''")
        db.execute(f"COPY exr TO '{safe_parquet_path}' (FORMAT PARQUET)")
        db.execute("CHECKPOINT")
    written_at = time.monotonic()
    staging_bytes = sum(path.stat().st_size for path in output.iterdir() if path.is_file())
    if staging_bytes > STAGING_LIMIT:
        raise ValueError("staging_budget_exceeded")
    cpu_after = resource.getrusage(resource.RUSAGE_SELF)
    report = {
        "source": "European Central Bank EXR; source attribution: ECB statistics",
        "url": URL,
        "params": PARAMS,
        "mode": "RETROSPECTIVE_ONLY",
        "point_in_time_eligible": 0,
        "raw_sha256": digest,
        "raw_bytes": len(raw),
        "network_bytes": network_bytes,
        "duckdb_bytes": db_path.stat().st_size,
        "parquet_bytes": parquet_path.stat().st_size,
        "staging_bytes": staging_bytes,
        "rows": len(rows),
        "dates": len({row[2] for row in rows}),
        "by_currency": {
            currency: sum(row[1] == currency for row in rows) for currency in sorted(CURRENCIES)
        },
        "status_counts": statuses,
        "first_date": min(row[2] for row in rows),
        "last_date": max(row[2] for row in rows),
        "load_seconds": loaded_at - started,
        "parse_seconds": parsed_at - loaded_at,
        "write_seconds": written_at - parsed_at,
        "wall_seconds": written_at - started,
        "cpu_seconds": (
            cpu_after.ru_utime + cpu_after.ru_stime - cpu_before.ru_utime - cpu_before.ru_stime
        ),
        "peak_rss_kib": cpu_after.ru_maxrss,
    }
    (output / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--offline", action="store_true")
    args = parser.parse_args()
    print(json.dumps(pilot(args.output.resolve(), offline=args.offline), indent=2))


if __name__ == "__main__":
    main()
