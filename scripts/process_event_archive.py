"""Materialize a bounded, private processed snapshot from verified GDELT Parquet."""

import argparse
import json
import resource
import shutil
import sqlite3
import time
from contextlib import closing
from datetime import UTC, date, datetime, timedelta
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb

from quantcore.adapters.gdelt_pilot import ATTRIBUTION
from quantcore.core.artifacts import json_sha256
from quantcore.core.enums import DataPermission
from quantcore.research.entity_mapping import EntityCatalog, EntityMapper
from quantcore.research.entity_profile_mapping import apply_mapping
from quantcore.research.event_archive import (
    ARCHIVE_POLICY,
    checksum,
    inventory,
    publish,
    write_json,
)
from quantcore.research.event_classification import (
    CLASSIFICATION_VERSION,
    PROFILE_CONTRACT,
    DocumentEvidence,
    Taxonomy,
    build_classifications,
)
from quantcore.research.event_identity import IDENTITY_TABLES, IDENTITY_VERSION, IdentityDecision
from quantcore.research.event_processor import (
    PROFILE_VERSION,
    Rules,
    build_event_profiles,
    build_profiles,
    check_policy,
)
from quantcore.research.gdelt_identity import IDENTITY_POLICY, attach_evidence
from quantcore.research.gkg_audit import AUDIT_POLICY
from quantcore.storage.base import StoragePolicyError

# GDELT explicitly permits processing and reuse of its own datasets with attribution.
# The separate gate applies only to the already allowlisted structured archive projection.
PROCESSING_POLICY = ARCHIVE_POLICY.model_copy(
    update={
        "derived_data_allowed": DataPermission.ALLOWED,
        "export_allowed": DataPermission.ALLOWED,
    }
)
POLICIES = {PROCESSING_POLICY.usage_policy_id: PROCESSING_POLICY}
DEFAULT_TAXONOMY = Path(__file__).resolve().parents[1] / "docs/research/EVENT-TAXONOMY.json"
CLASSIFICATION_TABLES = {
    "event_classifications": "event_day,event_id",
    "event_classification_claims": (
        "event_id,axis,label,source_identity,role,basis,source_field,rule_id,document,leaf,gkg_package"
    ),
    "event_documents": (
        "event_id,source_identity,document,mention_received_at,mention_package,gkg_package,"
        "mentioned_at,mention_slot_at,confidence,gkg_received_at,themes"
    ),
}
TABLES = {
    "event_profiles": "available_at,event_day,event_id",
    "event_members": "event_id,source_identity",
    "event_relevance": "instrument,available_at,event_id",
}


def source_parts(root: Path, start: date, end: date, *, cutoff: datetime | None = None):
    with closing(sqlite3.connect((root / "ingest.sqlite3").as_uri() + "?mode=ro", uri=True)) as db:
        records = db.execute(
            "SELECT payload FROM parts WHERE month BETWEEN ? AND ? ORDER BY name",
            [start.isoformat()[:7], end.isoformat()[:7]],
        ).fetchall()
    for (payload,) in records:
        receipt = json.loads(payload)
        month = date.fromisoformat(receipt["month"] + "-01")
        if receipt["name"] not in {f.name for f in inventory(month.year, month.month)}:
            raise ValueError("EVENT_SOURCE_RECEIPT_INVALID")
        if cutoff is not None and datetime.fromisoformat(receipt["received_at"]) > cutoff:
            continue
        period = receipt["name"].split(".")[0]
        if len(period) == 8 and not start.strftime("%Y%m%d") <= period <= end.strftime("%Y%m%d"):
            continue
        path = root / "events" / receipt["month"] / period / "events.parquet"
        if receipt["policy"] not in POLICIES or checksum(path) != receipt["parquet_sha256"]:
            raise ValueError("EVENT_SOURCE_RECEIPT_INVALID")
        yield path, receipt


def identity_parts(db, root: Path, start: date, end: date, cutoff: datetime):
    """Prune by observation dates, never by assuming a maximum reporting lag."""
    inputs = tuple(source_parts(root, date(2010, 1, 1), date(2022, 12, 31), cutoff=cutoff))
    if not inputs:
        return ()
    # Monthly identities are package-local. Daily revisions can even move the event day.
    db.execute("CREATE TEMP TABLE scope_ids(id UBIGINT)")
    selected = set()
    for pos in range(0, len(inputs), 64):
        batch = [str(p) for p, _ in inputs[pos : pos + 64]]
        db.execute(
            """
            CREATE OR REPLACE TEMP TABLE matches AS
            SELECT filename, source_id, source_schema FROM read_parquet(?, filename=true)
            WHERE event_day BETWEEN ? AND ? AND available_at <= ?
        """,
            [batch, start, end, cutoff],
        )
        selected.update(
            r[0] for r in db.execute("SELECT DISTINCT filename FROM matches").fetchall()
        )
        db.execute(
            "INSERT INTO scope_ids SELECT source_id FROM matches WHERE source_schema!='gdelt-v1-57'"
        )
    db.execute("DROP TABLE matches")
    bounds = db.execute("SELECT min(id),max(id) FROM scope_ids").fetchall()[0]
    if bounds[0] is not None:
        daily = [
            str(p)
            for p, r in inputs
            if len(r["name"].split(".")[0]) == 8 and str(p) not in selected
        ]
        for pos in range(0, len(daily), 64):
            selected.update(
                r[0]
                for r in db.execute(
                    """
                SELECT DISTINCT filename FROM read_parquet(?, filename=true)
                WHERE source_id BETWEEN ? AND ? AND available_at<=?
                  AND source_id IN (SELECT id FROM scope_ids)
            """,
                    [daily[pos : pos + 64], *bounds, cutoff],
                ).fetchall()
            )
    return tuple(
        (p, r)
        for p, r in inputs
        if str(p) in selected
        or start.strftime("%Y%m%d") <= r["name"][:8] <= end.strftime("%Y%m%d")
        or len(r["name"].split(".")[0]) == 6
        and start.strftime("%Y%m") <= r["name"][:6] <= end.strftime("%Y%m")
    )


def gdelt_relation(db, paths, start, end, *, classification=False):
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
    if classification:
        optional.update(action_country_fips="VARCHAR", article_count="UBIGINT", taxonomy="VARCHAR")
    direct = (
        "country1 AS actor1_country, country2 AS actor2_country, "
        "organization1_kind AS actor1_kind, organization2_kind AS actor2_kind, "
        "action_country_fips AS action_country, provider_added_day, event_base_code, "
        "goldstein AS raw_goldstein, article_count, taxonomy AS source_taxonomy, "
        "CASE WHEN regexp_full_match(event_code,'[0-9]{2,4}') THEN left(event_code,2) END "
        "AS cameo_root_code, NULL::VARCHAR AS actor1_id, NULL::VARCHAR AS actor2_id,"
        if classification
        else ""
    )
    added = (
        "provider_added_day,"
        if classification and "provider_added_day" in columns
        else ("NULL::DATE AS provider_added_day," if classification else "")
    )
    projected = ", ".join(
        name if name in columns else f"NULL::{dtype} AS {name}" for name, dtype in optional.items()
    )
    condition = "event_day BETWEEN ? AND ?"
    if classification:
        condition = """((source_schema='gdelt-v1-57' AND event_day BETWEEN ? AND ?)
            OR (source_schema!='gdelt-v1-57' AND source_id IN (SELECT id FROM scope_ids)))"""
    db.execute(
        f"""
        CREATE TEMP TABLE event_deliveries AS
        WITH base AS (SELECT source_schema,source_package,source_id,package_sha256,policy_id,
          event_day,received_at,available_at,published_at,pit_eligible,category,event_code,
          assertion,country1,country2,organization1_kind,organization2_kind, {added} {projected}
          FROM archive_input WHERE {condition})
        SELECT to_json(row(source_schema,
                CASE WHEN source_schema='gdelt-v1-57' THEN source_package END, source_id))
                  AS source_identity,
          package_sha256 AS source_fingerprint, source_package, source_id, policy_id,
          event_day, received_at, available_at, published_at, pit_eligible, source_schema AS cohort,
          {direct} category, coalesce(event_base_code,event_code) AS subcategory,
          event_code, assertion,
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


def private_lines(path: Path, expected_digest: str):
    """Read an explicitly verified private projection of already linked observations."""
    path = path.resolve()
    if any((p / ".git").exists() for p in path.parents) or path.stat().st_mode & 0o077:
        raise ValueError("EVENT_PRIVATE_DOCUMENT_INPUT_REQUIRED")
    with path.open("rb") as stream:
        body = stream.read(16 * 1024**2 + 1)
    if len(body) > 16 * 1024**2 or sha256(body).hexdigest() != expected_digest:
        raise ValueError("EVENT_DOCUMENT_INPUT_INTEGRITY")
    return body.splitlines()


def read_document_evidence(path: Path, expected_digest: str, now: datetime):
    documents = tuple(
        DocumentEvidence.model_validate_json(line) for line in private_lines(path, expected_digest)
    )
    for item in documents:
        if item.mention_policy != AUDIT_POLICY.usage_policy_id:
            raise StoragePolicyError("EVENT_DOCUMENT_UNTRUSTED_POLICY")
        check_policy(AUDIT_POLICY, item.mention_received_at, now)
        if item.gkg_received_at is not None:
            if item.gkg_policy != AUDIT_POLICY.usage_policy_id:
                raise StoragePolicyError("EVENT_DOCUMENT_UNTRUSTED_GKG_POLICY")
            check_policy(AUDIT_POLICY, item.gkg_received_at, now)
    return documents


def write_snapshot_table(db, directory: Path, table: str, order: str) -> Path:
    path = directory / f"{table}.parquet"
    # Bound Parquet writer buffers for the wide identification projection.
    groups = ", ROW_GROUP_SIZE 16384" if table in IDENTITY_TABLES else ""
    db.execute(
        f"COPY (SELECT * FROM {table} ORDER BY {order}) TO ? "
        f"(FORMAT PARQUET, COMPRESSION ZSTD{groups})",
        [str(path)],
    )
    return path


def process(
    root: Path,
    output: Path,
    plan_path: Path | None,
    start: date,
    end: date,
    *,
    entity_catalog: Path | None = None,
    taxonomy_path: Path = DEFAULT_TAXONOMY,
    documents_path: Path | None = None,
    documents_sha256: str | None = None,
    cutoff_at: datetime | None = None,
    identity_path: Path | None = None,
    identity_sha256: str | None = None,
    decisions_path: Path | None = None,
    decisions_sha256: str | None = None,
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
    plan = plan_path.read_bytes() if plan_path else None
    rules = Rules.model_validate_json(plan) if plan is not None else None
    if (documents_path is None) != (documents_sha256 is None) or (
        rules is not None and (documents_path is not None or cutoff_at is not None)
    ):
        raise ValueError("EVENT_CLASSIFICATION_OPTIONS")
    taxonomy_body = taxonomy_path.read_bytes() if rules is None else None
    taxonomy = Taxonomy.model_validate_json(taxonomy_body) if taxonomy_body is not None else None
    catalog_body = entity_catalog.read_bytes() if entity_catalog is not None else None
    catalog = EntityCatalog.model_validate_json(catalog_body) if catalog_body is not None else None
    now, wall, cpu = datetime.now(UTC), time.monotonic(), time.process_time()
    if cutoff_at is not None and (cutoff_at.utcoffset() is None or cutoff_at > now):
        raise ValueError("EVENT_INVALID_CUTOFF")
    if (
        shutil.disk_usage(output.parent).free
        < shutil.disk_usage(output.parent).total * 0.20 + (2 if rules else 6) * 1024**3
    ):
        raise ValueError("EVENT_PROCESSOR_DISK_RESERVE")
    documents = (
        read_document_evidence(documents_path, documents_sha256, now) if documents_path else ()
    )
    with TemporaryDirectory(dir=output.parent) as tmp, duckdb.connect() as db:
        db.execute("SET threads=1")
        if rules is None:
            db.execute("SET preserve_insertion_order=false")
        db.execute("SET memory_limit=?", ["600MiB" if rules else "768MiB"])
        db.execute("SET temp_directory=?", [str(Path(tmp) / "spill")])
        db.execute("SET max_temp_directory_size=?", ["2GiB" if rules else "6GiB"])
        inputs = (
            tuple(source_parts(root, start, end))
            if rules
            else identity_parts(db, root, start, end, cutoff_at or now)
        )
        if not inputs:
            raise ValueError("EVENT_NO_VERIFIED_INPUT")
        cutoff = (
            max(datetime.fromisoformat(r["received_at"]) for _, r in inputs)
            if rules
            else cutoff_at or now
        )
        gdelt_relation(db, [p for p, _ in inputs], start, end, classification=rules is None)
        deliveries = db.execute("SELECT count(*) FROM event_deliveries").fetchall()[0][0]
        dest = Path(tmp) / "publish"
        dest.mkdir(mode=0o700)
        artifacts = {}
        if rules:
            build_profiles(db, rules, cutoff, POLICIES, now)
            if catalog:
                apply_mapping(db, EntityMapper(catalog), cutoff)
        else:
            attach_evidence(db, identity_path, identity_sha256, cutoff)
            decisions = ()
            if decisions_path:
                check_policy(IDENTITY_POLICY, now, now)
                decisions = tuple(
                    IdentityDecision.model_validate_json(line)
                    for line in private_lines(decisions_path, decisions_sha256)
                )
            build_event_profiles(
                db,
                taxonomy.novelty_days,
                cutoff,
                POLICIES,
                now,
                window=(start, end),
                decisions=decisions,
            )
            db.execute("DROP TABLE event_deliveries")
            db.execute("DROP TABLE scope_ids")
            for table in ("event_members", "event_profiles", *IDENTITY_TABLES):
                path = write_snapshot_table(db, dest, table, (TABLES | IDENTITY_TABLES)[table])
                artifacts[path.name] = checksum(path)
                db.execute(f"DROP TABLE {table}")
                if table in TABLES:
                    db.read_parquet(str(path)).create_view(table)
            build_classifications(db, taxonomy, cutoff, catalog=catalog, documents=documents)
        manifest = {
            "version": PROFILE_VERSION if rules else CLASSIFICATION_VERSION,
            "attribution": ATTRIBUTION,
            "policies": list(POLICIES),
            "snapshot_at": cutoff.isoformat(),
            "from": str(start),
            "through": str(end),
            "sources": [r for _, r in inputs],
            "artifacts": artifacts,
        }
        if rules:
            manifest.update(rules=rules.version, rules_sha256=sha256(plan).hexdigest())
        else:
            manifest.update(
                mode="retrospective",
                identity_contract=IDENTITY_VERSION,
                membership_as_of=cutoff.isoformat(),
                identity_sha256=identity_sha256,
                decisions_sha256=decisions_sha256,
                profile_contract=PROFILE_CONTRACT,
                event_time_precision="day",
                taxonomy=taxonomy.version,
                taxonomy_sha256=sha256(taxonomy_body).hexdigest(),
            )
            visible_sources = {
                r["name"] for _, r in inputs if datetime.fromisoformat(r["received_at"]) <= cutoff
            }
            months = {
                ((start + timedelta(days=offset)).year, (start + timedelta(days=offset)).month)
                for offset in range((end - start).days + 1)
            }
            expected = {
                item.name
                for year, month in months
                for item in inventory(year, month)
                if item.early or start.strftime("%Y%m%d") <= item.period <= end.strftime("%Y%m%d")
            }
            manifest["package_coverage"] = {
                "seen": sorted(visible_sources),
                "missing": sorted(expected - visible_sources),
            }
            if documents_path:
                manifest["documents_sha256"] = documents_sha256
                manifest["policies"] = sorted(
                    set(manifest["policies"])
                    | {p for item in documents for p in (item.mention_policy, item.gkg_policy) if p}
                )
            policies = POLICIES | {AUDIT_POLICY.usage_policy_id: AUDIT_POLICY}
            if identity_path or decisions_path:
                manifest["policies"].append(IDENTITY_POLICY.usage_policy_id)
                policies[IDENTITY_POLICY.usage_policy_id] = IDENTITY_POLICY
            manifest["policy_sha256"] = {
                key: json_sha256(policies[key].model_dump(mode="json"))
                for key in manifest["policies"]
            }
        if catalog:
            manifest["entity_catalog"] = {
                "version": catalog.version,
                "sha256": sha256(catalog_body).hexdigest(),
                "applied": catalog.released_at <= cutoff,
            }
        for table, order in (TABLES if rules else CLASSIFICATION_TABLES).items():
            path = write_snapshot_table(db, dest, table, order)
            artifacts[path.name] = checksum(path)
        stats = {
            "read_deliveries": deliveries,
            "reconciled_members": db.execute("SELECT count(*) FROM event_members").fetchone()[0],
            "categories": dict(
                db.execute(
                    "SELECT category,count(*) FROM event_profiles GROUP BY 1 ORDER BY 1"
                ).fetchall()
            ),
            "bytes": sum(p.stat().st_size for p in dest.iterdir()),
        }
        if rules:
            stats.update(
                {
                    "relevance": dict(
                        db.execute(
                            "SELECT level,count(*) FROM event_relevance GROUP BY 1 ORDER BY 1"
                        ).fetchall()
                    ),
                    "control_pairs": db.execute("""
                SELECT count(*) FROM event_relevance WHERE control_draw
                AND level IN ('LOW','UNKNOWN')
            """).fetchone()[0],
                }
            )
        else:
            stats["classification_states"] = dict(
                db.execute("""
                SELECT domain_state,count(*) FROM event_classifications GROUP BY 1 ORDER BY 1
            """).fetchall()
            )
        stats["elapsed_seconds"] = time.monotonic() - wall
        stats["cpu_seconds"] = time.process_time() - cpu
        stats["peak_rss_bytes"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024
        if rules is None:
            manifest["produced_at"] = datetime.now(UTC).isoformat()
        write_json(dest / "manifest.json", manifest | {"stats": stats})
        publish(dest, output)
    return stats


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--rules", type=Path, help="replay legacy instrument relevance")
    mode.add_argument("--taxonomy", type=Path, default=DEFAULT_TAXONOMY)
    parser.add_argument("--identity", type=Path)
    parser.add_argument("--identity-sha256")
    parser.add_argument("--decisions", type=Path)
    parser.add_argument("--decisions-sha256")
    parser.add_argument("--documents", type=Path)
    parser.add_argument("--documents-sha256")
    parser.add_argument("--cutoff-at", type=datetime.fromisoformat)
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
                taxonomy_path=args.taxonomy,
                documents_path=args.documents,
                documents_sha256=args.documents_sha256,
                cutoff_at=args.cutoff_at,
                identity_path=args.identity,
                identity_sha256=args.identity_sha256,
                decisions_path=args.decisions,
                decisions_sha256=args.decisions_sha256,
            )
        )
    )


if __name__ == "__main__":
    main()
