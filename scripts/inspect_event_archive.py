"""Report checkpoint coverage and resource counters without opening the market database."""

import argparse
import json
import sqlite3
from collections import Counter
from contextlib import closing
from pathlib import Path

from quantcore.research.event_archive import ArchivePlan, inventory


def report(root: Path, plan: ArchivePlan) -> dict:
    uri = (root / "ingest.sqlite3").resolve().as_uri() + "?mode=ro"
    totals: Counter = Counter()
    years: dict[str, dict] = {}
    rejected: Counter = Counter()
    with closing(sqlite3.connect(uri, uri=True)) as db:
        db.execute("BEGIN")
        checkpoints = {
            year: json.loads(payload) for year, payload in db.execute("SELECT * FROM checkpoints")
        }
        wire, reserved = db.execute("""
            SELECT coalesce(sum(actual),0),
              coalesce(sum(reserved) FILTER (WHERE actual IS NULL),0)
            FROM traffic
        """).fetchone()
        entries = {
            name: json.loads(payload)
            for name, payload in db.execute("SELECT name,payload FROM parts")
        }

    all_missing = []
    incomplete = []
    latest_registered = None
    for year in range(plan.first_year, plan.last_year + 1):
        month_summary = {}
        for month in range(1, 13):
            items = inventory(year, month)
            available = [entries[item.name] for item in items if item.name in entries]
            missing = [item for item in items if item.name not in entries]
            known = [item.name for item in missing if item.period in plan.known_missing_daily]
            complete = len(missing) == len(known)
            if complete:
                all_missing.extend(known)
            else:
                incomplete.append(items[0].month)
            counters: Counter = Counter()
            for item in available:
                latest_registered = item["name"]
                counters.update(
                    packages=1,
                    rows=item["rows"],
                    parquet_bytes=item["parquet_bytes"],
                    enriched_rows=item["rows"] if item.get("content_schema") else 0,
                    exact_duplicates=item.get("exact_duplicates", 0),
                    outside_research_period=item.get("out_of_period", 0),
                    enriched_rows_missing_provider_day=item.get("missing_provider_day", 0),
                )
                rejected.update(item.get("rejected", {}))
            totals.update(counters)
            if counters or complete:
                month_summary[items[0].month] = dict(counters) | {"covered": complete}
        if month_summary or year in checkpoints:
            years[str(year)] = {"months": month_summary, "checkpoint": checkpoints.get(year)}
    return {
        "complete": not incomplete
        and all(year in checkpoints for year in range(plan.first_year, plan.last_year + 1)),
        "latest_registered_package": latest_registered,
        "first_incomplete_month": incomplete[0] if incomplete else None,
        "missing_source_packages": all_missing,
        "wire_received_bytes": wire,
        "wire_reserved_bytes": reserved,
        "totals": dict(totals),
        "rejected_by_code": dict(rejected),
        "years": years,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", required=True, type=Path)
    parser.add_argument("--plan", required=True, type=Path)
    args = parser.parse_args()
    plan = ArchivePlan.model_validate_json(args.plan.read_bytes())
    print(json.dumps(report(args.archive, plan), indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
