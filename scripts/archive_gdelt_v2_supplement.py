"""Preserve the accepted bounded GDELT 2.0 pilot in separate analytics Parquet."""

import argparse
import csv
import json
import sqlite3
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb

from quantcore.adapters.gdelt_pilot import ATTRIBUTION, POLICY
from quantcore.research.event_archive import checksum, require_policy, write_json

QUERIES = {
    "events": """
        SELECT e.source_id,e.event_day,e.provider_added,e.code,e.category,e.assertion,
          e.country1,e.country2,e.org1,e.org2,e.geography_quality,e.links,e.file,
          f.sha,f.received_at
        FROM events e JOIN files f ON f.name=e.file WHERE e.feed='events'
    """,
    "mentions": """
        SELECT m.source_id,m.document_fingerprint,m.mention_time,m.provider_first,m.confidence,
          m.file,f.sha,f.received_at
        FROM mentions m JOIN files f ON f.name=m.file
    """,
}
MAX_ROWS = 1_000_000


def export(source: Path, folder: Path) -> dict:
    folder = folder.resolve()
    if any((p / ".git").exists() for p in (folder, *folder.parents)) or folder.exists():
        raise ValueError("GD_V2_REQUIRES_NEW_PRIVATE_OUTPUT")
    require_policy(datetime.now(UTC))
    folder.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    if folder.parent.stat().st_mode & 0o077:
        raise ValueError("GD_V2_REQUIRES_PRIVATE_OUTPUT")
    with (
        TemporaryDirectory(dir=folder.parent, prefix="v2-export-") as work,
        closing(sqlite3.connect(source.resolve().as_uri() + "?mode=ro", uri=True)) as sqlite,
        duckdb.connect() as db,
    ):
        sqlite.execute("BEGIN")
        plan, policy, attribution, taxonomy = sqlite.execute(
            "SELECT plan_sha,policy,attribution,taxonomy FROM provenance"
        ).fetchone()
        if (policy, attribution) != (POLICY.usage_policy_id, ATTRIBUTION):
            raise ValueError("GD_V2_PILOT_POLICY")
        for table in QUERIES:
            result = sqlite.execute(QUERIES[table])
            if not result.description:
                raise ValueError("GD_V2_PILOT_SCHEMA")
        output = Path(work) / "publish"
        output.mkdir()
        manifest = {
            "schema": "gdelt-v2-bounded-v1",
            "source_plan_sha256": plan,
            "policy": policy,
            "taxonomy": taxonomy,
            "attribution": attribution,
            "point_in_time_eligible": False,
            "artifacts": {},
        }
        counts = {}
        for label, query in QUERIES.items():
            tmp = Path(work) / f"{label}.csv"
            cursor = sqlite.execute(query)
            with tmp.open("w", newline="", encoding="utf-8") as file:
                writer = csv.writer(file)
                writer.writerow(column[0] for column in cursor.description)
                for index, row in enumerate(cursor):
                    if index >= MAX_ROWS:
                        raise ValueError("GD_V2_PILOT_ROW_BUDGET")
                    writer.writerow(row)
            target = output / f"{label}.parquet"
            db.execute(
                """
                CREATE OR REPLACE TEMP TABLE v2_projection AS
                SELECT * EXCLUDE(received_at), received_at::TIMESTAMPTZ AS received_at,
                       received_at::TIMESTAMPTZ AS available_at,
                       NULL::TIMESTAMPTZ AS published_at, false AS pit_eligible
                FROM read_csv(?, header=true, all_varchar=true)
            """,
                [str(tmp)],
            )
            db.execute("COPY v2_projection TO ? (FORMAT PARQUET, COMPRESSION ZSTD)", [str(target)])
            count = db.execute("SELECT count(*) FROM v2_projection").fetchone()[0]
            counts[label] = count
            manifest["artifacts"][target.name] = {
                "sha256": checksum(target),
                "bytes": target.stat().st_size,
                "rows": count,
            }
            tmp.unlink()
        write_json(output / "receipt.json", manifest)
        output.rename(folder)
    return counts | {"bytes": sum(v["bytes"] for v in manifest["artifacts"].values())}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    print(json.dumps(export(args.source, args.output), indent=2))


if __name__ == "__main__":
    main()
