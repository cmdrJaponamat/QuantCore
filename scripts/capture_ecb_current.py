"""Append-only capture of current ECB responses for future prospective observation."""

import argparse
import hashlib
import json
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import httpx
from acquire_ecb_history import POLICY

from quantcore.adapters.ecb_exr import (
    CSV_HEADERS,
    MAX_RESPONSE,
    MAX_STAGING,
    URL,
    download_csv,
    parse_exr,
)


def validate_capture(raw: bytes, start: date, end: date) -> int:
    return len(
        parse_exr(
            raw,
            lambda day: start <= day <= end,
            series_error="unexpected_series_or_direction",
            status_error="unexpected_observation_status",
            empty_error="empty_snapshot",
        )
    )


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
    raw, response = download_csv(
        lambda: httpx.get(URL, params=params, headers=CSV_HEADERS.copy(), timeout=30)
    )
    received = datetime.now(UTC)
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
