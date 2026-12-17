"""Append-only capture of current ECB responses for future prospective observation."""

import argparse
import csv
import hashlib
import io
import json
import time
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path

import httpx
from acquire_ecb_history import CURRENCIES, MAX_STAGING, POLICY, URL

MAX_RESPONSE = 2 * 1024**2


def validate_capture(raw: bytes, start: date, end: date) -> int:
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
    seen = set()
    for row in reader:
        currency = row["CURRENCY"]
        day = date.fromisoformat(row["TIME_PERIOD"])
        if (
            currency not in CURRENCIES
            or row["KEY"] != f"EXR.D.{currency}.EUR.SP00.A"
            or row["FREQ"] != "D"
            or row["CURRENCY_DENOM"] != "EUR"
            or row["EXR_TYPE"] != "SP00"
            or row["EXR_SUFFIX"] != "A"
            or row["SOURCE_AGENCY"] != "4F0"
            or not start <= day <= end
        ):
            raise ValueError("unexpected_series_or_direction")
        if (currency, day) in seen:
            raise ValueError("duplicate_observation")
        seen.add((currency, day))
        if row["OBS_VALUE"]:
            try:
                value = Decimal(row["OBS_VALUE"])
            except InvalidOperation as exc:
                raise ValueError("invalid_rate") from exc
            if not value.is_finite() or value <= 0:
                raise ValueError("invalid_rate")
        if (row["OBS_STATUS"] == "A") != bool(row["OBS_VALUE"]) or row["OBS_STATUS"] not in {
            "A",
            "H",
        }:
            raise ValueError("unexpected_observation_status")
    if not seen:
        raise ValueError("empty_snapshot")
    if {currency for currency, _ in seen} != set(CURRENCIES):
        raise ValueError("missing_currency")
    return len(seen)


def capture(output: Path, *, now: datetime | None = None) -> dict:
    output = output.resolve()
    root = Path(__file__).resolve().parents[1]
    if output == root or root in output.parents:
        raise ValueError("market_payload_must_stay_outside_git")
    clock = now or datetime.now(UTC)
    if clock.tzinfo is None:
        raise ValueError("aware_clock_required")
    clock = clock.astimezone(UTC)
    output.mkdir(parents=True, exist_ok=True)
    params = {
        "startPeriod": (clock.date() - timedelta(days=7)).isoformat(),
        "endPeriod": clock.date().isoformat(),
    }
    for attempt in range(3):
        try:
            response = httpx.get(
                URL,
                params=params,
                headers={"Accept": "text/csv", "Connection": "close"},
                timeout=30,
            )
            response.raise_for_status()
            if response.headers.get("content-type", "").split(";")[0] != "text/csv":
                raise ValueError("unexpected_content_type")
            raw = response.content
            received = datetime.now(UTC)
            break
        except (httpx.RequestError, httpx.HTTPStatusError):
            if attempt == 2:
                raise
            time.sleep(2 * (attempt + 1))
    if not raw or len(raw) > MAX_RESPONSE:
        raise ValueError("response_budget_exceeded")
    rows = validate_capture(
        raw,
        date.fromisoformat(params["startPeriod"]),
        date.fromisoformat(params["endPeriod"]),
    )
    digest = hashlib.sha256(raw).hexdigest()
    filename = f"ecb-current-{received:%Y%m%dT%H%M%S%fZ}-{digest[:12]}.csv"
    path = output / filename
    if path.exists():
        raise ValueError("snapshot_collision")
    existing = sum(p.stat().st_size for p in output.iterdir() if p.is_file())
    if existing + len(raw) > MAX_STAGING:
        raise ValueError("staging_budget_exceeded")
    path.write_bytes(raw)
    record = {
        "file": filename,
        "url": URL,
        "params": params,
        "sha256": digest,
        "bytes": len(raw),
        "rows": rows,
        "received_at": received.isoformat(),
        "http_date": response.headers.get("date"),
        "usage_policy_id": POLICY,
        "mode": "PROSPECTIVE_RECEIPT_SNAPSHOT",
        "earliest_proven_availability": received.isoformat(),
        "historical_first_publication": "UNKNOWN",
    }
    with (output / "receipts.jsonl").open("a") as stream:
        stream.write(json.dumps(record) + "\n")
    return record


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    print(json.dumps(capture(args.output), indent=2))


if __name__ == "__main__":
    main()
