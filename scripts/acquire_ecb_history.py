"""Acquire immutable annual ECB EXR snapshots into local retrospective storage."""

import argparse
import csv
import hashlib
import io
import json
import resource
import time
from collections import Counter, defaultdict
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path

import duckdb
import httpx

CURRENCIES = ("USD", "GBP", "JPY", "CHF", "AUD", "CAD", "NZD", "SEK")
URL = "https://data-api.ecb.europa.eu/service/data/EXR/D." + "+".join(CURRENCIES) + ".EUR.SP00.A"
POLICY = "ecb-own-exr-retrospective-20261217-v1"
MAX_NETWORK = 1024**3
MAX_STAGING = 500 * 1024**2
MAX_YEAR = 5 * 1024**2


def parse_year(raw: bytes, year: int, digest: str) -> list[tuple]:
    reader = csv.DictReader(io.StringIO(raw.decode("utf-8-sig")))
    required = {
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
    if not required <= set(reader.fieldnames or ()):
        raise ValueError("unexpected_ecb_schema")
    rows = []
    seen = set()
    for row in reader:
        currency = row["CURRENCY"]
        day = date.fromisoformat(row["TIME_PERIOD"])
        if (
            row["KEY"] != f"EXR.D.{currency}.EUR.SP00.A"
            or currency not in CURRENCIES
            or row["FREQ"] != "D"
            or row["CURRENCY_DENOM"] != "EUR"
            or row["EXR_TYPE"] != "SP00"
            or row["EXR_SUFFIX"] != "A"
            or row["SOURCE_AGENCY"] != "4F0"
            or day.year != year
        ):
            raise ValueError("unexpected_series_or_direction")
        if (currency, day) in seen:
            raise ValueError("duplicate_observation")
        seen.add((currency, day))
        value = None
        if row["OBS_VALUE"]:
            try:
                value = Decimal(row["OBS_VALUE"])
            except (InvalidOperation, TypeError) as exc:
                raise ValueError("invalid_rate") from exc
            if not value.is_finite() or value <= 0:
                raise ValueError("invalid_rate")
        if (row["OBS_STATUS"] == "A") != (value is not None) or row["OBS_STATUS"] not in {"A", "H"}:
            raise ValueError("unexpected_observation_status")
        rows.append(
            (
                row["KEY"],
                currency,
                day.isoformat(),
                str(value) if value is not None else None,
                row["OBS_STATUS"],
                row["SOURCE_AGENCY"],
                digest,
                POLICY,
            )
        )
    if {r[1] for r in rows} != set(CURRENCIES):
        raise ValueError("missing_currency")
    return rows


def acquire(output: Path, *, offline: bool = False, first: int = 2010, last: int = 2025) -> dict:
    output = output.resolve()
    root = Path(__file__).resolve().parents[1]
    if output == root or root in output.parents:
        raise ValueError("market_payload_must_stay_outside_git")
    if first < 2010 or last > 2025 or first > last:
        raise ValueError("invalid_period")
    output.mkdir(parents=True, exist_ok=True)
    started = time.monotonic()
    cpu_before = resource.getrusage(resource.RUSAGE_SELF)
    manifest_path = output / "manifest.json"
    manifest = (
        json.loads(manifest_path.read_text())
        if manifest_path.exists()
        else {
            "source": "ECB EXR",
            "mode": "RETROSPECTIVE_ONLY",
            "point_in_time_eligible": False,
            "policy_id": POLICY,
            "years": {},
        }
    )
    if (
        manifest.get("mode") != "RETROSPECTIVE_ONLY"
        or manifest.get("point_in_time_eligible") is not False
        or manifest.get("policy_id") != POLICY
    ):
        raise ValueError("unexpected_snapshot_policy")
    all_rows = []
    network_bytes = 0
    download_seconds = 0.0
    parse_seconds = 0.0
    with httpx.Client(timeout=30, headers={"Accept": "text/csv", "Connection": "close"}) as client:
        for year in range(first, last + 1):
            path = output / f"ecb-exr-{year}.csv"
            params = {"startPeriod": f"{year}-01-01", "endPeriod": f"{year}-12-31"}
            mark = time.monotonic()
            if path.exists():
                raw = path.read_bytes()
                record = manifest["years"].get(str(year))
                if (
                    record is None
                    or record.get("url") != URL
                    or record.get("params") != params
                    or hashlib.sha256(raw).hexdigest() != record["sha256"]
                ):
                    raise ValueError("untracked_or_modified_snapshot")
            elif offline:
                raise FileNotFoundError(path)
            else:
                for attempt in range(3):
                    try:
                        response = client.get(URL, params=params)
                        response.raise_for_status()
                        if response.headers.get("content-type", "").split(";")[0] != "text/csv":
                            raise ValueError("unexpected_content_type")
                        raw = response.content
                        received_at = datetime.now(UTC).isoformat()
                        http_date = response.headers.get("date")
                        break
                    except (httpx.RequestError, httpx.HTTPStatusError):
                        if attempt == 2:
                            raise
                        time.sleep(2 * (attempt + 1))
                network_bytes += len(raw)
                if network_bytes > MAX_NETWORK:
                    raise ValueError("network_budget_exceeded")
            if not raw or len(raw) > MAX_YEAR:
                raise ValueError("annual_raw_budget_exceeded")
            digest = hashlib.sha256(raw).hexdigest()
            download_seconds += time.monotonic() - mark
            mark = time.monotonic()
            rows = parse_year(raw, year, digest)
            parse_seconds += time.monotonic() - mark
            if not path.exists():
                path.write_bytes(raw)
                manifest["years"][str(year)] = {
                    "url": URL,
                    "params": params,
                    "sha256": digest,
                    "bytes": len(raw),
                    "received_at": received_at,
                    "http_date": http_date,
                    "rows": len(rows),
                    "first_date": min(r[2] for r in rows),
                    "last_date": max(r[2] for r in rows),
                }
                manifest_path.write_text(json.dumps(manifest, indent=2) + "\n")
            all_rows.extend(rows)
            if sum(p.stat().st_size for p in output.iterdir() if p.is_file()) > MAX_STAGING:
                raise ValueError("staging_budget_exceeded")
    db_path = output / "ecb-exr-history.duckdb"
    parquet_path = output / "ecb-exr-history.parquet"
    mark = time.monotonic()
    with duckdb.connect(str(db_path)) as db:
        db.execute("SET threads = 1")
        db.execute("SET memory_limit = '128MB'")
        db.execute(
            "CREATE TABLE IF NOT EXISTS exr (series VARCHAR, currency VARCHAR, "
            "observed_date DATE, value VARCHAR, status VARCHAR, "
            "source_agency VARCHAR, raw_sha256 VARCHAR, usage_policy_id VARCHAR, "
            "PRIMARY KEY (series, observed_date))"
        )
        db.executemany("INSERT OR REPLACE INTO exr VALUES (?, ?, ?, ?, ?, ?, ?, ?)", all_rows)
        count = db.execute("SELECT count(*) FROM exr").fetchone()[0]
        if count != len(all_rows):
            raise ValueError("storage_count_mismatch")
        safe = str(parquet_path).replace("'", "''")
        db.execute(f"COPY exr TO '{safe}' (FORMAT PARQUET)")
        db.execute("CHECKPOINT")
    write_seconds = time.monotonic() - mark
    by_currency = defaultdict(list)
    missing_values = Counter()
    statuses = Counter()
    for row in all_rows:
        by_currency[row[1]].append(row[2])
        if row[3] is None:
            missing_values[row[1]] += 1
        statuses[row[4]] += 1
    dates = set.union(*(set(v) for v in by_currency.values()))
    first_day = date(first, 1, 1)
    last_day = date(last, 12, 31)
    weekdays = set()
    day = first_day
    while day <= last_day:
        if day.weekday() < 5:
            weekdays.add(day.isoformat())
        day += timedelta(days=1)
    quality = {
        c: {
            "rows": len(v),
            "priced_rows": len(v) - missing_values[c],
            "missing_values": missing_values[c],
            "first_date": min(v),
            "last_date": max(v),
            "missing_vs_union": len(dates - set(v)),
            "duplicate_dates": len(v) - len(set(v)),
        }
        for c, v in sorted(by_currency.items())
    }
    staging = sum(p.stat().st_size for p in output.iterdir() if p.is_file())
    if staging > MAX_STAGING:
        raise ValueError("staging_budget_exceeded")
    cpu_after = resource.getrusage(resource.RUSAGE_SELF)
    report = {
        "source": "Source: ECB statistics",
        "mode": "RETROSPECTIVE_ONLY",
        "point_in_time_eligible": 0,
        "first_year": first,
        "last_year": last,
        "rows": len(all_rows),
        "dates": len(dates),
        "weekday_dates_absent_from_response": len(weekdays - dates),
        "by_currency": quality,
        "status_counts": dict(statuses),
        "raw_bytes": sum(v["bytes"] for v in manifest["years"].values()),
        "network_bytes_this_run": network_bytes,
        "duckdb_bytes": db_path.stat().st_size,
        "parquet_bytes": parquet_path.stat().st_size,
        "staging_bytes": staging,
        "download_seconds": download_seconds,
        "parse_seconds": parse_seconds,
        "write_seconds": write_seconds,
        "wall_seconds": time.monotonic() - started,
        "cpu_seconds": cpu_after.ru_utime
        + cpu_after.ru_stime
        - cpu_before.ru_utime
        - cpu_before.ru_stime,
        "peak_rss_kib": cpu_after.ru_maxrss,
    }
    (output / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--offline", action="store_true")
    parser.add_argument("--first", type=int, default=2010)
    parser.add_argument("--last", type=int, default=2025)
    args = parser.parse_args()
    print(
        json.dumps(
            acquire(args.output, offline=args.offline, first=args.first, last=args.last), indent=2
        )
    )


if __name__ == "__main__":
    main()
