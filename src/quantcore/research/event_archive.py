"""Resumable month-partitioned GDELT archive without article content."""

import calendar
import csv
import json
import os
import re
import resource
import shutil
import sqlite3
from collections import Counter
from collections.abc import Iterable
from contextlib import closing
from datetime import UTC, date, datetime
from hashlib import file_digest
from pathlib import Path
from typing import Annotated, NamedTuple
from zipfile import ZipFile

from pydantic import Field, model_validator

from quantcore.adapters.gdelt_pilot import POLICY
from quantcore.core.enums import DataPermission
from quantcore.core.models import DomainModel
from quantcore.research.historical_events import ORG_ASSOCIATIONS, ROOTS, TAXONOMY
from quantcore.storage.base import StoragePolicyError
from quantcore.storage.policy import StoragePermission, authorize

ARCHIVE_POLICY = POLICY.model_copy(
    update={
        "usage_policy_id": "gdelt-structured-events-archive-20261218-v1",
        "dataset_scope": "gdelt-v1-structured-source-zip-transient-and-normalized-events",
        "raw_storage_allowed": DataPermission.ALLOWED,
        "restrictions": (
            "Transient ZIP only; articles, text and publisher URLs are excluded from output",
            "Attribute The GDELT Project and include its link",
        ),
    }
)
MEGABYTE = 1024**2
SCHEMA = "gdelt-archive-v1"
EARLY_END = date(2013, 4, 1)
BASE = "https://data.gdeltproject.org/events/"
CODES = re.compile(r"[0-9]{2,4}\Z")
COUNTRIES = re.compile(r"[A-Z]{3}\Z")
DIGITS = re.compile(r"[0-9]{8}\Z")
IDS = re.compile(r"[1-9][0-9]{0,17}\Z")


class ArchivePlan(DomainModel):
    first_year: Annotated[int, Field(ge=2010, le=2022)]
    last_year: Annotated[int, Field(ge=2010, le=2022)]
    wire_bytes: Annotated[int, Field(gt=0, le=120_000_000_000)]
    permanent_bytes: Annotated[int, Field(gt=0, le=150_000_000_000)]
    temporary_bytes: Annotated[int, Field(gt=0, le=50_000_000_000)]
    max_rss_bytes: Annotated[int, Field(ge=256_000_000, le=4_000_000_000)]
    free_disk_fraction: Annotated[float, Field(ge=0.2, lt=1)]
    min_available_ram_bytes: Annotated[int, Field(gt=0)]
    duckdb_memory_mib: Annotated[int, Field(ge=128, le=1024)]
    max_member_wire_bytes: Annotated[int, Field(gt=0, le=1_000_000_000)]
    max_member_expanded_bytes: Annotated[int, Field(gt=0, le=4_000_000_000)]
    requests_per_second: Annotated[float, Field(gt=0, le=2)]
    allowed_missing_daily: Annotated[int, Field(ge=0, le=366)]
    known_missing_daily: tuple[str, ...] = ("20140123", "20140124", "20140125", "20140319")
    timeout_seconds: Annotated[float, Field(gt=0, le=60)]
    max_rejected_fraction: Annotated[float, Field(ge=0, le=0.005)] = 0.001
    max_member_wall_seconds: Annotated[int, Field(ge=30, le=600)] = 180
    network_attempts: Annotated[int, Field(ge=1, le=5)] = 3
    retry_initial_seconds: Annotated[int, Field(ge=1, le=30)] = 2
    retry_wait_limit_seconds: Annotated[int, Field(ge=1, le=300)] = 60

    @model_validator(mode="after")
    def check_limits(self):
        if (
            self.last_year < self.first_year
            or self.duckdb_memory_mib * MEGABYTE >= self.max_rss_bytes
        ):
            raise ValueError("GD_ARCHIVE_PLAN")
        return self


class ArchiveFile(NamedTuple):
    month: str
    member: str
    name: str
    period: str
    early: bool


def inventory(year: int, month: int) -> tuple[ArchiveFile, ...]:
    anchor = date(year, month, 1)
    if not 2010 <= anchor.year <= 2022:
        raise ValueError("GD_OUTSIDE_RESEARCH_HISTORY")
    label = anchor.isoformat()[:7]
    if anchor < EARLY_END:
        stem = anchor.strftime("%Y%m")
        return (ArchiveFile(label, stem + ".csv", stem + ".zip", stem, True),)
    return tuple(
        ArchiveFile(label, s + ".export.CSV", s + ".export.CSV.zip", s, False)
        for day in range(1, calendar.monthrange(year, month)[1] + 1)
        for s in (date(year, month, day).strftime("%Y%m%d"),)
    )


def checksum(path: Path) -> str:
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def resident_peak() -> int:
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024


def available_ram() -> int:
    with Path("/proc/meminfo").open(encoding="ascii") as stream:
        return next(
            int(line.split()[1]) * 1024 for line in stream if line.startswith("MemAvailable:")
        )


def resource_check(root: Path, plan: ArchivePlan, upcoming: int = 0) -> None:
    disk = shutil.disk_usage(root)
    if disk.free - upcoming < disk.total * plan.free_disk_fraction:
        raise ValueError("GD_DISK_RESERVE")
    if available_ram() < plan.min_available_ram_bytes or resident_peak() > plan.max_rss_bytes:
        raise ValueError("GD_RAM_BUDGET")


def require_policy(at: datetime) -> None:
    expiry = authorize(
        ARCHIVE_POLICY,
        (StoragePermission.RAW, StoragePermission.NORMALIZED, StoragePermission.ARCHIVE),
        received_at=at,
        now=datetime.now(UTC),
    )
    if expiry is not None:
        raise StoragePolicyError("GD_TTL_REQUIRES_MANAGED_RETENTION")


def project(fields: list[str], archive: ArchiveFile, start: str, end: str) -> tuple | None:
    if len(fields) != (57 if archive.early else 58):
        raise ValueError("GD_ARCHIVE_WIDTH")
    identity, event, action, provider = fields[0], fields[1], fields[26], fields[56]
    if (
        not IDS.fullmatch(identity)
        or not DIGITS.fullmatch(event)
        or not (CODES.fullmatch(action) or action == "---")
        or (provider and not DIGITS.fullmatch(provider))
    ):
        raise ValueError("GD_ARCHIVE_INVALID_FIELDS")
    if (archive.early and not event.startswith(archive.period)) or (
        not archive.early and provider and provider != archive.period
    ):
        raise ValueError("GD_ARCHIVE_WRONG_PARTITION")
    if not start <= event <= end:
        return None
    root_code = action[:2]
    reporting = (
        "forward_looking_report"
        if root_code in {"02", "03", "10", "13"}
        else "statement_report"
        if root_code == "01"
        else "reported_event"
    )
    country1, country2 = (v if COUNTRIES.fullmatch(v) else "" for v in (fields[7], fields[17]))
    org1, org2 = ORG_ASSOCIATIONS.get(fields[12], ""), ORG_ASSOCIATIONS.get(fields[22], "")
    return (
        identity,
        event,
        provider,
        action,
        ROOTS.get(root_code, "unknown"),
        reporting,
        country1,
        country2,
        org1,
        org2,
    )


CONTENT_COLUMNS = {
    "event_base_code": "VARCHAR",
    "quad_class": "UTINYINT",
    "goldstein": "DECIMAL(7,3)",
    "mention_count": "UBIGINT",
    "source_count": "UBIGINT",
    "article_count": "UBIGINT",
    "average_tone": "DECIMAL(10,6)",
    "action_country_fips": "VARCHAR",
}
DECIMAL_FIELD = re.compile(r"-?[0-9]{1,3}(?:\.[0-9]{1,12})?\Z")
FIPS_COUNTRY = re.compile(r"[A-Z]{2}\Z")


def content_fields(fields: list[str]) -> tuple[str, ...]:
    base = fields[27]
    quad, goldstein, mentions, sources, articles, tone = fields[29:35]
    action_country = fields[51]
    return (
        base if CODES.fullmatch(base) else "",
        quad if quad in {"1", "2", "3", "4"} else "",
        goldstein if DECIMAL_FIELD.fullmatch(goldstein) and -10 <= float(goldstein) <= 10 else "",
        *(
            v if v.isascii() and v.isdigit() and len(v) <= 12 else ""
            for v in (mentions, sources, articles)
        ),
        tone if DECIMAL_FIELD.fullmatch(tone) and -100 <= float(tone) <= 100 else "",
        action_country if FIPS_COUNTRY.fullmatch(action_country) else "",
    )


def project_zip(
    raw: Path,
    output: Path,
    archive: ArchiveFile,
    plan: ArchivePlan,
    workspace: Path,
    *,
    rejected: Counter | None = None,
) -> tuple[int, int, int]:
    rows = kept = 0
    start, end = f"{plan.first_year}0101", f"{plan.last_year}1231"
    with ZipFile(raw) as package:
        members = package.infolist()
        if (
            len(members) != 1
            or members[0].filename.lower() != archive.member.lower()
            or members[0].file_size > plan.max_member_expanded_bytes
            or members[0].file_size + raw.stat().st_size > plan.temporary_bytes * 3 // 4
        ):
            raise ValueError("GD_ARCHIVE_ZIP_BUDGET_OR_SCHEMA")
        resource_check(workspace, plan, members[0].file_size)
        with (
            package.open(members[0]) as source,
            output.open("w", newline="", encoding="utf-8") as file,
        ):
            write = csv.writer(file, delimiter="\t", lineterminator="\n").writerow
            for line in source:
                rows += 1
                fields = line.decode("utf-8").rstrip("\r\n").split("\t")
                try:
                    item = project(fields, archive, start, end)
                except ValueError as error:
                    if rejected is None or str(error) not in {
                        "GD_ARCHIVE_INVALID_FIELDS",
                        "GD_ARCHIVE_WRONG_PARTITION",
                    }:
                        raise
                    rejected[str(error)] += 1
                    continue
                if item is not None:
                    write((*item, *content_fields(fields)))
                    kept += 1
                if rows % 50_000 == 0:
                    resource_check(workspace, plan)
    if rejected and sum(rejected.values()) > rows * plan.max_rejected_fraction:
        raise ValueError(f"GD_ARCHIVE_QUALITY_BUDGET:{dict(rejected)}:{rows}")
    return rows, kept, members[0].file_size


OUTPUT_COLUMNS = """
    source_id UBIGINT, event_day DATE, provider_added_day DATE, event_code VARCHAR,
    category VARCHAR, assertion VARCHAR, country1 VARCHAR, country2 VARCHAR,
    organization1_kind VARCHAR, organization2_kind VARCHAR,
""" + ", ".join(f"{key} {dtype}" for key, dtype in CONTENT_COLUMNS.items())
INPUT_COLUMNS = {
    key: "VARCHAR"
    for key in (
        "source_id",
        "event_day",
        "provider_added_day",
        "event_code",
        "category",
        "assertion",
        "country1",
        "country2",
        "organization1_kind",
        "organization2_kind",
        *CONTENT_COLUMNS,
    )
}


def save_parquet(db, text_file: Path, output: Path, receipt: dict, kept: int) -> int:
    db.execute("DROP TABLE IF EXISTS projected")
    db.execute(f"CREATE TEMP TABLE projected ({OUTPUT_COLUMNS})")
    if kept:
        typed_content = ", ".join(f"{key}::{dtype}" for key, dtype in CONTENT_COLUMNS.items())
        db.execute(
            f"""
            INSERT INTO projected
            SELECT source_id::UBIGINT, strptime(event_day,'%Y%m%d')::DATE,
                   strptime(provider_added_day,'%Y%m%d')::DATE, event_code, category,
                   assertion, country1, country2, organization1_kind, organization2_kind,
                   {typed_content}
            FROM read_csv(?, columns=?, delim='\t', header=false, auto_detect=false)
        """,
            [str(text_file), INPUT_COLUMNS],
        )
    distinct_rows, ids = db.execute("""
        SELECT count(*), count(DISTINCT source_id) FROM (SELECT DISTINCT * FROM projected)
    """).fetchone()
    if distinct_rows != ids:
        raise ValueError("GD_CONFLICTING_EVENT_ID_IN_PACKAGE")
    db.execute("DROP TABLE IF EXISTS partition_data")
    db.execute(
        """
        CREATE TEMP TABLE partition_data AS SELECT DISTINCT *,
          ?::VARCHAR AS source_package, ?::VARCHAR AS package_sha256,
          ?::TIMESTAMPTZ AS received_at, ?::TIMESTAMPTZ AS available_at,
          NULL::TIMESTAMPTZ AS published_at, false AS pit_eligible,
          ?::VARCHAR AS policy_id, ?::VARCHAR AS taxonomy,
          ?::VARCHAR AS source_schema
        FROM projected
    """,
        [
            receipt["name"],
            receipt["sha256"],
            receipt["received_at"],
            receipt["received_at"],
            ARCHIVE_POLICY.usage_policy_id,
            TAXONOMY,
            receipt["source_schema"],
        ],
    )
    db.execute("COPY partition_data TO ? (FORMAT PARQUET, COMPRESSION ZSTD)", [str(output)])
    return ids


def initialize(db: sqlite3.Connection) -> None:
    db.executescript("""
        CREATE TABLE IF NOT EXISTS parts (
            name TEXT PRIMARY KEY, month TEXT NOT NULL, payload TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS traffic (
            sequence INTEGER PRIMARY KEY, name TEXT NOT NULL, reserved INTEGER NOT NULL,
            actual INTEGER
        );
        CREATE TABLE IF NOT EXISTS checkpoints (
            year INTEGER PRIMARY KEY, payload TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS archive_identity (sha TEXT PRIMARY KEY);
    """)


def write_json(path: Path, data: dict) -> None:
    with path.open("x", encoding="utf-8") as file:
        json.dump(data, file, sort_keys=True, indent=2)
        file.write("\n")


def publish(staging: Path, target: Path) -> None:
    for path in (*staging.iterdir(), staging):
        sync_path(path)
    staging.rename(target)
    sync_path(target.parent)


def sync_path(path: Path) -> None:
    descriptor = os.open(path, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def register(db: sqlite3.Connection, receipt: dict) -> None:
    with db:
        db.execute(
            "INSERT INTO parts VALUES (?, ?, ?)",
            (receipt["name"], receipt["month"], json.dumps(receipt, sort_keys=True)),
        )


def restore(db: sqlite3.Connection, final: Path, name: str) -> dict | None:
    row = db.execute("SELECT payload FROM parts WHERE name=?", (name,)).fetchone()
    if not final.exists():
        if row is not None:
            raise ValueError("GD_CHECKPOINT_MISSING_PARTITION")
        return None
    with (final / "receipt.json").open() as file:
        receipt = json.load(file)
    now = datetime.now(UTC)
    require_policy(now)
    if (
        receipt["name"] != name
        or receipt.get("schema") != SCHEMA
        or checksum(final / "events.parquet") != receipt["parquet_sha256"]
        or (row is not None and json.loads(row[0]) != receipt)
    ):
        raise ValueError("GD_CHECKPOINT_INTEGRITY")
    if row is None:
        register(db, receipt)
    return receipt


def read_parts(workspace: Path, *, completed_year: int) -> Iterable[dict]:
    with closing(
        sqlite3.connect((workspace / "ingest.sqlite3").as_uri() + "?mode=ro", uri=True)
    ) as db:
        if (
            db.execute("SELECT 1 FROM checkpoints WHERE year=?", [completed_year]).fetchone()
            is None
        ):
            raise ValueError("REACTION_ANALYSIS_REQUIRES_FULL_ARCHIVE_YEAR")
        for (payload,) in db.execute(
            "SELECT payload FROM parts WHERE month BETWEEN ? AND ? ORDER BY month,name",
            [f"{completed_year}-01", f"{completed_year}-12"],
        ):
            yield json.loads(payload)


def create_views(db, root: Path) -> None:
    files = str(root / "events" / "*" / "*" / "events.parquet").replace("'", "''")
    db.execute(
        "CREATE OR REPLACE VIEW event_package_versions AS "
        f"SELECT * FROM read_parquet('{files}', union_by_name=true)"
    )
    db.execute("""
        CREATE OR REPLACE VIEW events_archive AS
        SELECT * FROM event_package_versions
        QUALIFY row_number() OVER (
            PARTITION BY
              CASE WHEN source_schema = 'gdelt-v1-57' THEN source_package ELSE source_schema END,
              source_id
            ORDER BY received_at DESC, source_package DESC
        ) = 1
    """)
