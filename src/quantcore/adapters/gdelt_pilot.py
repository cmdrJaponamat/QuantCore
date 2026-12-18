"""Research-only receipt capture for the GDELT Events v2 structured export."""

import re
import sqlite3
from contextlib import closing
from datetime import UTC, date, datetime, timedelta
from hashlib import sha256
from io import BytesIO, TextIOWrapper
from pathlib import Path
from zipfile import ZipFile

import httpx

from quantcore.core.enums import DataPermission, VerificationStatus
from quantcore.core.execution import before_request, checkpoint
from quantcore.core.models import DataUsagePolicy, DomainModel
from quantcore.storage.base import StoragePolicyError
from quantcore.storage.policy import StoragePermission, authorize

BASE_URL = "https://data.gdeltproject.org/gdeltv2/"
ATTRIBUTION = "The GDELT Project — https://www.gdeltproject.org/"
POLICY = DataUsagePolicy(
    usage_policy_id="gdelt-events-v2-structured-20261218-v1",
    source_id="gdelt:events-v2",
    dataset_scope="gdelt-v2-export-allowlisted-structured-fields",
    policy_version="2026-12-18-v1",
    terms_url="https://gdeltproject.org/about.html",
    valid_from=datetime(2026, 12, 18, tzinfo=UTC),
    verified_at=datetime(2026, 12, 18, tzinfo=UTC),
    verification_status=VerificationStatus.VERIFIED,
    evidence_reference=("https://gdeltproject.org/about.html",),
    restrictions=(
        "GDELT attribution and link required",
        "No publisher content, names, source URLs or precise locations kept by this pilot",
    ),
    normalized_storage_allowed=DataPermission.ALLOWED,
    historical_archive_allowed=DataPermission.ALLOWED,
    statistical_analysis_allowed=DataPermission.ALLOWED,
    ml_training_allowed=DataPermission.ALLOWED,
    commercial_use_allowed=DataPermission.ALLOWED,
    attribution_required=True,
)
SLOT = timedelta(minutes=15)
SLOT_FORMAT = "%Y%m%d%H%M%S"
MAX_ARCHIVE = 2 * 1024**2
MAX_EXPANDED = 16 * 1024**2
MAX_ROWS = 25_000
MAX_DB_BYTES = 512 * 1024**2
# GDELT Events v2: 61 columns including three ADM2 additions.
ROW_WIDTH = 61
DATE_ADDED_INDEX = 59


class Event(DomainModel):
    source_event_id: str
    event_date: date
    provider_added_at: datetime
    event_code: str
    actor1_country: str | None
    actor2_country: str | None


def _utc(value: str) -> datetime:
    if re.fullmatch(r"[0-9]{14}", value) is None:
        raise ValueError("GDELT_TIMESTAMP")
    return datetime.strptime(value, SLOT_FORMAT).replace(tzinfo=UTC)


def archive_name(slot: datetime) -> str:
    if slot.utcoffset() != timedelta(0) or slot.minute % 15 or slot.second or slot.microsecond:
        raise ValueError("GDELT_SLOT")
    return slot.strftime(SLOT_FORMAT) + ".export.CSV"


def parse_archive(body: bytes, slot: datetime) -> tuple[Event, ...]:
    if len(body) > MAX_ARCHIVE:
        raise ValueError("GDELT_ARCHIVE_BUDGET")
    with ZipFile(BytesIO(body)) as archive:
        entries = archive.infolist()
        if (
            len(entries) != 1
            or entries[0].filename != archive_name(slot)
            or entries[0].file_size > MAX_EXPANDED
        ):
            raise ValueError("GDELT_ZIP_SCHEMA")
        rows = []
        seen = set()
        with archive.open(entries[0]) as stream, TextIOWrapper(stream, encoding="utf-8") as text:
            for index, line in enumerate(text):
                checkpoint()
                if index >= MAX_ROWS:
                    raise ValueError("GDELT_ROW_BUDGET")
                cols = line.rstrip("\r\n").split("\t")
                if len(cols) != ROW_WIDTH:
                    raise ValueError("GDELT_ROW_SCHEMA")
                identity, code = cols[0], cols[26]
                countries = cols[7], cols[17]
                added_at = _utc(cols[DATE_ADDED_INDEX])
                if (
                    re.fullmatch(r"[1-9][0-9]{0,18}", identity) is None
                    or re.fullmatch(r"[0-9]{2,4}", code) is None
                    or any(v and re.fullmatch(r"[A-Z]{3}", v) is None for v in countries)
                    or identity in seen
                    or added_at != slot
                    or re.fullmatch(r"[0-9]{8}", cols[1]) is None
                ):
                    raise ValueError("GDELT_FIELD_SCHEMA")
                observed = datetime.strptime(cols[1], "%Y%m%d").date()
                if observed > added_at.date():
                    raise ValueError("GDELT_EVENT_AFTER_ADD")
                seen.add(identity)
                rows.append(
                    Event(
                        source_event_id=identity,
                        event_date=observed,
                        provider_added_at=added_at,
                        event_code=code,
                        actor1_country=countries[0] or None,
                        actor2_country=countries[1] or None,
                    )
                )
    return tuple(rows)


def _authorize(received_at: datetime) -> None:
    expiry = authorize(
        POLICY,
        (StoragePermission.NORMALIZED, StoragePermission.ARCHIVE),
        received_at=received_at,
        now=received_at,
    )
    if expiry is not None:
        raise StoragePolicyError("GDELT_TTL_REQUIRES_MANAGED_RETENTION")


def save(
    database: Path,
    slot: datetime,
    digest: str,
    received_at: datetime,
    rows: tuple[Event, ...],
    *,
    historical: bool,
    compressed_bytes: int,
) -> tuple[int, int]:
    _authorize(received_at)
    with closing(sqlite3.connect(database)) as db, db:
        db.execute("PRAGMA foreign_keys=ON")
        page_size = db.execute("PRAGMA page_size").fetchone()[0]
        max_pages = MAX_DB_BYTES // page_size
        if db.execute(f"PRAGMA max_page_count={max_pages}").fetchone()[0] != max_pages:
            raise ValueError("GDELT_DISK_BUDGET")
        db.execute("""
            CREATE TABLE IF NOT EXISTS batches (
                batch_id INTEGER PRIMARY KEY, slot_utc TEXT NOT NULL, sha256 TEXT NOT NULL,
                received_at TEXT NOT NULL, historical INTEGER NOT NULL,
                compressed_bytes INTEGER NOT NULL, policy_id TEXT NOT NULL,
                attribution TEXT NOT NULL, schema_version INTEGER NOT NULL,
                UNIQUE(slot_utc, sha256)
            )
        """)
        db.execute("""
            CREATE TABLE IF NOT EXISTS events (
                batch_id INTEGER NOT NULL REFERENCES batches(batch_id),
                source_event_id TEXT NOT NULL, event_date TEXT NOT NULL,
                provider_added_at TEXT NOT NULL, event_code TEXT NOT NULL,
                actor1_country TEXT, actor2_country TEXT,
                PRIMARY KEY(batch_id, source_event_id)
            ) WITHOUT ROWID
        """)
        batch = db.execute(
            "INSERT INTO batches VALUES (NULL,?,?,?,?,?,?,?,1) ON CONFLICT DO NOTHING",
            (
                slot.isoformat(),
                digest,
                received_at.isoformat(),
                historical,
                compressed_bytes,
                POLICY.usage_policy_id,
                ATTRIBUTION,
            ),
        )
        if batch.rowcount == 0:
            return 0, len(rows)
        db.executemany(
            "INSERT INTO events VALUES (?,?,?,?,?,?,?)",
            (
                (
                    batch.lastrowid,
                    r.source_event_id,
                    r.event_date.isoformat(),
                    r.provider_added_at.isoformat(),
                    r.event_code,
                    r.actor1_country,
                    r.actor2_country,
                )
                for r in rows
            ),
        )
        checkpoint()
    return len(rows), 0


def capture(
    database: Path, slot: datetime, *, historical: bool, client: httpx.Client
) -> tuple[int, int]:
    now = datetime.now(UTC)
    _authorize(now)
    if slot > now or (historical and slot.year >= 2023):
        raise ValueError("GDELT_SLOT_OUTSIDE_RESEARCH_SCOPE")
    name = archive_name(slot)
    budget = before_request("events-export")
    with client.stream(
        "GET", BASE_URL + name + ".zip", timeout=min(20, budget) if budget is not None else 20
    ) as response:
        response.raise_for_status()
        body = bytearray()
        for block in response.iter_bytes(chunk_size=65536):
            checkpoint()
            if len(body) + len(block) > MAX_ARCHIVE:
                raise ValueError("GDELT_ARCHIVE_BUDGET")
            body.extend(block)
        received_at = datetime.now(UTC)
    rows = parse_archive(bytes(body), slot)
    return save(
        database,
        slot,
        sha256(body).hexdigest(),
        received_at,
        rows,
        historical=historical,
        compressed_bytes=len(body),
    )
