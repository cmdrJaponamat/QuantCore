"""Materialize a bounded, private processed snapshot from verified GDELT Parquet."""

import argparse
import json
import resource
import shutil
import sqlite3
import time
from contextlib import closing
from datetime import UTC, date, datetime
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb

from quantcore.adapters.gdelt_pilot import ATTRIBUTION
from quantcore.core.enums import DataPermission
from quantcore.research.entity_mapping import EntityCatalog, EntityMapper
from quantcore.research.entity_profile_mapping import apply_mapping
from quantcore.research.event_archive import ARCHIVE_POLICY, checksum, publish, write_json
from quantcore.research.event_processor import PROFILE_VERSION, Rules, build_profiles

# GDELT explicitly permits processing and reuse of its own datasets with attribution.
# The separate gate applies only to the already allowlisted structured archive projection.
PROCESSING_POLICY = ARCHIVE_POLICY.model_copy(
    update={
        "derived_data_allowed": DataPermission.ALLOWED,
        "export_allowed": DataPermission.ALLOWED,
    }
)
POLICIES = {PROCESSING_POLICY.usage_policy_id: PROCESSING_POLICY}
TABLES = {
    "event_profiles": "available_at,event_day,event_id",
    "event_members": "event_id,source_identity",
    "event_relevance": "instrument,available_at,event_id",
}


def source_parts(root: Path, start: date, end: date):
    with closing(sqlite3.connect((root / "ingest.sqlite3").as_uri() + "?mode=ro", uri=True)) as db:
        records = db.execute(
            "SELECT payload FROM parts WHERE month BETWEEN ? AND ? ORDER BY name",
            [start.isoformat()[:7], end.isoformat()[:7]],
        ).fetchall()
    for (payload,) in records:
        receipt = json.loads(payload)
        period = receipt["name"].split(".")[0]
        if len(period) == 8 and not start.strftime("%Y%m%d") <= period <= end.strftime("%Y%m%d"):
            continue
        path = root / "events" / receipt["month"] / period / "events.parquet"
        if receipt["policy"] not in POLICIES or checksum(path) != receipt["parquet_sha256"]:
            raise ValueError("EVENT_SOURCE_RECEIPT_INVALID")
        yield path, receipt


def gdelt_relation(db, paths, start, end):
    db.read_parquet([str(p) for p in paths], union_by_name=True).create_view("archive_input")
    columns = {row[0] for row in db.execute("DESCRIBE archive_input").fetchall()}
    optional = {
        "average_tone": "DOUBLE",
        "quad_class": "INTEGER",
        "goldstein": "DOUBLE",
        "source_count": "BIGINT",
        "mention_count": "BIGINT",
        "event_base_code": "VARCHAR",
    }
    projected = ", ".join(
        name if name in columns else f"NULL::{dtype} AS {name}" for name, dtype in optional.items()
    )
    db.execute(
        f"""
        CREATE TEMP TABLE event_deliveries AS
        WITH base AS (SELECT source_schema,source_package,source_id,package_sha256,policy_id,
          event_day,received_at,available_at,published_at,pit_eligible,category,event_code,
          assertion,country1,country2,organization1_kind,organization2_kind, {projected}
          FROM archive_input WHERE event_day BETWEEN ? AND ?)
        SELECT to_json(row(source_schema,
                CASE WHEN source_schema='gdelt-v1-57' THEN source_package END, source_id))
                  AS source_identity,
          package_sha256 AS source_fingerprint, source_package, source_id, policy_id,
          event_day, received_at, available_at, published_at, pit_eligible, source_schema AS cohort,
          category, coalesce(event_base_code,event_code) AS subcategory, event_code, assertion,
          to_json(row(country1, organization1_kind, country2, organization2_kind))
            AS actor_direction,
          list_sort(list_distinct([country1,country2])) AS countries, []::VARCHAR[] AS currencies,
          list_sort(list_distinct([organization1_kind,organization2_kind])) AS organizations,
          []::VARCHAR[] AS sectors, []::VARCHAR[] AS instruments, average_tone AS tone,
          quad_class AS conflict_class, abs(goldstein) AS severity_proxy,
          NULL::DOUBLE AS physical_scale, source_count AS reported_sources, mention_count,
          NULL::DECIMAL(18,6) AS surprise
        FROM base
    """,
        [start, end],
    )


def process(
    root: Path,
    output: Path,
    plan_path: Path,
    start: date,
    end: date,
    *,
    entity_catalog: Path | None = None,
):
    root, output = root.resolve(), output.resolve()
    if not date(2010, 1, 1) <= start <= end <= date(2022, 12, 31):
        raise ValueError("EVENT_DATE_OUTSIDE_ARCHIVE")
    if (end - start).days > 31:
        raise ValueError("EVENT_PROCESSOR_REQUIRES_BOUNDED_BATCH")
    if output.exists() or any((p / ".git").exists() for p in output.parents):
        raise ValueError("EVENT_PRIVATE_NEW_OUTPUT_REQUIRED")
    output.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    if output.parent.stat().st_mode & 0o077:
        raise ValueError("EVENT_PRIVATE_NEW_OUTPUT_REQUIRED")
    plan = plan_path.read_bytes()
    rules = Rules.model_validate_json(plan)
    catalog_body = entity_catalog.read_bytes() if entity_catalog is not None else None
    catalog = EntityCatalog.model_validate_json(catalog_body) if catalog_body is not None else None
    inputs = tuple(source_parts(root, start, end))
    if not inputs:
        raise ValueError("EVENT_NO_VERIFIED_INPUT")
    if (
        shutil.disk_usage(output.parent).free
        < shutil.disk_usage(output.parent).total * 0.20 + 2 * 1024**3
    ):
        raise ValueError("EVENT_PROCESSOR_DISK_RESERVE")
    now, wall, cpu = datetime.now(UTC), time.monotonic(), time.process_time()
    cutoff = max(datetime.fromisoformat(r["received_at"]) for _, r in inputs)
    with TemporaryDirectory(dir=output.parent) as tmp, duckdb.connect() as db:
        db.execute("SET threads=1")
        db.execute("SET memory_limit='600MiB'")
        db.execute("SET temp_directory=?", [str(Path(tmp) / "spill")])
        db.execute("SET max_temp_directory_size='2GiB'")
        gdelt_relation(db, [p for p, _ in inputs], start, end)
        build_profiles(db, rules, cutoff, POLICIES, now)
        if catalog:
            apply_mapping(db, EntityMapper(catalog), cutoff)
        dest = Path(tmp) / "publish"
        dest.mkdir(mode=0o700)
        manifest = {
            "version": PROFILE_VERSION,
            "rules": rules.version,
            "rules_sha256": sha256(plan).hexdigest(),
            "attribution": ATTRIBUTION,
            "policies": list(POLICIES),
            "snapshot_at": cutoff.isoformat(),
            "from": str(start),
            "through": str(end),
            "sources": [r for _, r in inputs],
            "artifacts": {},
        }
        if catalog:
            manifest["entity_catalog"] = {
                "version": catalog.version,
                "sha256": sha256(catalog_body).hexdigest(),
                "applied": catalog.released_at <= cutoff,
            }
        for table, order in TABLES.items():
            path = dest / f"{table}.parquet"
            db.execute(
                f"COPY (SELECT * FROM {table} ORDER BY {order}) TO ? "
                "(FORMAT PARQUET, COMPRESSION ZSTD)",
                [str(path)],
            )
            manifest["artifacts"][path.name] = checksum(path)
        stats = {
            "read_deliveries": db.execute("SELECT count(*) FROM event_deliveries").fetchone()[0],
            "reconciled_members": db.execute("SELECT count(*) FROM event_members").fetchone()[0],
            "categories": dict(
                db.execute(
                    "SELECT category,count(*) FROM event_profiles GROUP BY 1 ORDER BY 1"
                ).fetchall()
            ),
            "relevance": dict(
                db.execute(
                    "SELECT level,count(*) FROM event_relevance GROUP BY 1 ORDER BY 1"
                ).fetchall()
            ),
            "control_pairs": db.execute("""
                SELECT count(*) FROM event_relevance WHERE control_draw
                AND level IN ('LOW','UNKNOWN')
            """).fetchone()[0],
            "bytes": sum(p.stat().st_size for p in dest.iterdir()),
            "elapsed_seconds": time.monotonic() - wall,
            "cpu_seconds": time.process_time() - cpu,
            "peak_rss_bytes": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024,
        }
        write_json(dest / "manifest.json", manifest | {"stats": stats})
        publish(dest, output)
    return stats


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--rules", required=True, type=Path)
    parser.add_argument("--entity-catalog", type=Path)
    parser.add_argument("--start", required=True, type=date.fromisoformat)
    parser.add_argument("--end", required=True, type=date.fromisoformat)
    args = parser.parse_args()
    print(
        json.dumps(
            process(
                args.archive,
                args.output,
                args.rules,
                args.start,
                args.end,
                entity_catalog=args.entity_catalog,
            )
        )
    )


if __name__ == "__main__":
    main()
