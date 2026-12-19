"""Re-read bounded GDELT pilot packages using the original receipt ledger."""

import argparse
import json
import sqlite3
import time
from contextlib import closing
from datetime import UTC, date, datetime
from pathlib import Path

import duckdb
import httpx

from quantcore.research.event_archive import ARCHIVE_POLICY, inventory
from quantcore.research.event_processor import check_policy
from quantcore.research.gdelt_identity import IDENTITY_POLICY, prepare_evidence


def archive_rows(db, start: date, end: date):
    """Only registered v1 packages, with monthly namespace and fixed provider host."""
    rows = []
    for (payload,) in db.execute(
        "SELECT payload FROM parts WHERE month BETWEEN ? AND ? ORDER BY name",
        [start.isoformat()[:7], end.isoformat()[:7]],
    ):
        r = json.loads(payload)
        month = date.fromisoformat(r["month"] + "-01")
        item = next((f for f in inventory(month.year, month.month) if f.name == r["name"]), None)
        if item is None or r["policy"] != ARCHIVE_POLICY.usage_policy_id:
            raise ValueError("IDENTITY_ARCHIVE_RECEIPT")
        if item.early or start.strftime("%Y%m%d") <= item.period <= end.strftime("%Y%m%d"):
            rows.append(
                ("monthly" if item.early else "daily", item.member, r["sha256"], r["wire_bytes"])
            )
    return rows


def packages(ledger: Path, start: date, end: date, *, archive: bool = False):
    if not 2010 <= start.year <= end.year <= 2022 or not 0 <= (end - start).days <= 6:
        raise ValueError("IDENTITY_PILOT_WINDOW")
    check_policy(IDENTITY_POLICY, datetime.now(UTC), datetime.now(UTC))
    with closing(sqlite3.connect(ledger.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        if archive:
            rows = archive_rows(db, start, end)
        else:
            rows = db.execute(
                """
                SELECT feed, name, sha, bytes FROM files
                WHERE substr(name,1,8) BETWEEN ? AND ? ORDER BY name
            """,
                [start.strftime("%Y%m%d"), end.strftime("%Y%m%d")],
            ).fetchall()
    limit = 300_000_000 if archive else 100 * 1024**2
    if not rows or any(r[3] <= 0 for r in rows) or sum(r[3] for r in rows) > limit:
        raise ValueError("IDENTITY_PILOT_BUDGET")
    with httpx.Client(timeout=35) as client:
        for feed, name, digest, size in rows:
            stamp = name.split(".")[0]
            suffix = "mentions" if feed == "mentions" else "export"
            if not archive and (
                feed not in ("daily", "events", "mentions")
                or not stamp.isdigit()
                or len(stamp) != (8 if feed == "daily" else 14)
                or name != f"{stamp}.{suffix}.CSV"
                or not 0 < size <= 16 * 1024**2
            ):
                raise ValueError("IDENTITY_PILOT_MEMBER")
            folder = "events" if feed in ("monthly", "daily") else "gdeltv2"
            package = stamp + ".zip" if feed == "monthly" else name + ".zip"
            time.sleep(0.55)
            body = bytearray()
            with client.stream("GET", f"https://data.gdeltproject.org/{folder}/{package}") as res:
                res.raise_for_status()
                for chunk in res.iter_bytes(chunk_size=65536):
                    body.extend(chunk)
                    if len(body) > size:
                        raise ValueError("IDENTITY_PILOT_SIZE")
            yield feed, name, digest, bytes(body), datetime.now(UTC)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--ledger", type=Path)
    source.add_argument("--archive", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--start", type=date.fromisoformat, required=True)
    parser.add_argument("--end", type=date.fromisoformat, required=True)
    args = parser.parse_args()
    with duckdb.connect(config={"threads": 1, "memory_limit": "450MiB"}) as db:
        ledger = args.ledger or args.archive / "ingest.sqlite3"
        items = packages(ledger, args.start, args.end, archive=args.archive is not None)
        print(prepare_evidence(db, args.output, items))


if __name__ == "__main__":
    main()
