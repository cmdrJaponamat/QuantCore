"""Bounded, resumable historical GDELT projection. Writes only to a private workspace."""

import argparse
import json
import resource
import shutil
import sqlite3
import time
from calendar import monthrange
from contextlib import closing
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from pathlib import Path
from typing import Annotated, Literal

import httpx
from pydantic import Field

from quantcore.adapters.gdelt_pilot import ATTRIBUTION, POLICY
from quantcore.core.models import DomainModel
from quantcore.research.historical_events import (
    TAXONOMY,
    accepted_month,
    archive_lines,
    market_links,
    parse_event,
    parse_mention,
)
from quantcore.storage.base import StoragePolicyError
from quantcore.storage.policy import StoragePermission, authorize

MIB = 1024**2
MAX_MEMBER_WIRE = 32 * MIB


class Plan(DomainModel):
    month: str
    daily_projection: Literal[True]
    paired_utc_hours: tuple[Annotated[int, Field(ge=0, le=23)], ...] = Field(
        min_length=1, max_length=8
    )
    max_requests_per_second: Annotated[float, Field(gt=0, le=2)]
    max_wire_mib: Annotated[int, Field(gt=0, le=512)]
    max_sqlite_mib: Annotated[int, Field(gt=0, le=2048)]
    min_free_mib: Annotated[int, Field(ge=1024)]
    max_runtime_seconds: Annotated[int, Field(ge=60, le=1800)]
    max_consecutive_failures: Annotated[int, Field(ge=1, le=3)]
    markets: dict[str, tuple[str, ...]]


def jobs(plan: Plan):
    start = accepted_month(plan.month)
    for index in range(monthrange(start.year, start.month)[1]):
        day = start + timedelta(days=index)
        yield "daily", day.strftime("%Y%m%d") + ".export.CSV"
        for hour in sorted(set(plan.paired_utc_hours)):
            prefix = day.strftime("%Y%m%d") + f"{hour:02d}0000"
            yield "events", prefix + ".export.CSV"
            yield "mentions", prefix + ".mentions.CSV"


def initialize(db, plan: Plan, plan_hash: str) -> None:
    db.execute("PRAGMA foreign_keys=ON")
    page_size = db.execute("PRAGMA page_size").fetchone()[0]
    max_pages = plan.max_sqlite_mib * MIB // page_size
    if db.execute(f"PRAGMA max_page_count={max_pages}").fetchone()[0] != max_pages:
        raise ValueError("GDELT_DISK_BUDGET")
    db.executescript("""
        CREATE TABLE IF NOT EXISTS provenance (
            plan_sha TEXT PRIMARY KEY, policy TEXT, attribution TEXT, taxonomy TEXT
        );
        CREATE TABLE IF NOT EXISTS files (
            name TEXT PRIMARY KEY, feed TEXT NOT NULL, sha TEXT NOT NULL, received_at TEXT NOT NULL,
            bytes INTEGER NOT NULL, rows INTEGER NOT NULL, inserted INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS events (
            feed TEXT, source_id INTEGER, event_day TEXT, provider_added TEXT,
            code TEXT, category TEXT, assertion TEXT, country1 TEXT, country2 TEXT,
            org1 TEXT, org2 TEXT, geography_quality TEXT, links TEXT,
            file TEXT REFERENCES files(name),
            PRIMARY KEY(feed,source_id)
        ) WITHOUT ROWID;
        CREATE TABLE IF NOT EXISTS mentions (
            source_id INTEGER, document_fingerprint TEXT, mention_time TEXT, provider_first TEXT,
            confidence INTEGER, file TEXT REFERENCES files(name),
            PRIMARY KEY(source_id,document_fingerprint)
        ) WITHOUT ROWID;
    """)
    previous = db.execute("SELECT plan_sha,policy,taxonomy FROM provenance").fetchone()
    expected = plan_hash, POLICY.usage_policy_id, TAXONOMY
    if previous is not None and previous != expected:
        raise ValueError("GDELT_IMMUTABLE_PILOT_PLAN")
    if previous is None:
        with db:
            db.execute(
                "INSERT INTO provenance VALUES (?,?,?,?)", (*expected[:2], ATTRIBUTION, TAXONOMY)
            )


def import_member(db, plan: Plan, feed: str, member: str, body: bytes, received: datetime):
    now = datetime.now(UTC)
    expiry = authorize(
        POLICY,
        (StoragePermission.NORMALIZED, StoragePermission.ARCHIVE),
        received_at=received,
        now=now,
    )
    if expiry is not None:
        raise StoragePolicyError("GDELT_TTL_REQUIRES_MANAGED_RETENTION")
    count = 0

    def rows():
        nonlocal count
        for fields in archive_lines(body, member):
            count += 1
            if feed == "mentions":
                mention = parse_mention(fields)
                if (
                    datetime.fromisoformat(mention.mention_time).strftime("%Y%m%d%H%M%S")
                    != member[:14]
                ):
                    raise ValueError("GDELT_MENTION_SLOT")
                yield (
                    mention.identity,
                    mention.document_fingerprint,
                    mention.mention_time,
                    mention.provider_first,
                    mention.confidence,
                    member,
                )
            else:
                event = parse_event(fields, v2=feed == "events")
                fmt = "%Y%m%d%H%M%S" if feed == "events" else "%Y%m%d"
                if datetime.fromisoformat(event.added).strftime(fmt) != member.split(".")[0]:
                    raise ValueError("GDELT_EVENT_SLOT")
                yield (feed, *event, ",".join(market_links(event, plan.markets)), member)

    with db:
        db.execute(
            "INSERT INTO files VALUES (?,?,?,?,?,0,0)",
            (member, feed, sha256(body).hexdigest(), received.isoformat(), len(body)),
        )
        statement = (
            "INSERT INTO mentions VALUES (?,?,?,?,?,?) ON CONFLICT DO NOTHING"
            if feed == "mentions"
            else "INSERT INTO events VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT DO NOTHING"
        )
        cursor = db.executemany(statement, rows())
        db.execute(
            "UPDATE files SET rows=?, inserted=? WHERE name=?", (count, cursor.rowcount, member)
        )


def summary(db):
    daily = db.execute("""
        SELECT feed, count(*), sum(bytes), sum(rows), sum(inserted)
        FROM files GROUP BY feed ORDER BY feed
    """).fetchall()
    return {
        "feeds": daily,
        "distinct_event_ids_by_feed": db.execute("""
            SELECT feed, count(*), count(*) FILTER (WHERE links <> ''),
              count(*) FILTER (WHERE links <> '' AND assertion = 'forward_looking_report')
            FROM events GROUP BY feed
        """).fetchall(),
        "both_exports": db.execute("""
            SELECT count(*), count(*) FILTER (
                WHERE a.event_day=b.event_day AND a.code=b.code
                  AND a.country1 IS b.country1 AND a.country2 IS b.country2
            )
            FROM events a JOIN events b ON a.source_id=b.source_id AND b.feed='events'
            WHERE a.feed='daily'
        """).fetchone(),
        "mentions_grouped": db.execute("""
            SELECT count(DISTINCT m.source_id), count(distinct m.document_fingerprint),
              count(*) FILTER (WHERE e.source_id IS NULL),
              count(DISTINCT m.source_id) FILTER (WHERE e.links <> ''),
              count(*) FILTER (WHERE mention_time=provider_first),
              count(*) FILTER (WHERE mention_time>provider_first),
              count(*) FILTER (WHERE confidence >= 80)
            FROM mentions m LEFT JOIN events e ON e.feed='events' AND e.source_id=m.source_id
        """).fetchone(),
    }


def run(plan_path: Path, workspace: Path) -> dict:
    raw_plan = plan_path.read_bytes()
    plan = Plan.model_validate_json(raw_plan)
    expected = tuple(jobs(plan))
    workspace = workspace.resolve()
    project = Path(__file__).resolve().parents[1]
    if (
        workspace == project
        or project in workspace.parents
        or any((p / ".git").exists() for p in (workspace, *workspace.parents))
    ):
        raise ValueError("GDELT_PRIVATE_WORKSPACE")
    workspace.mkdir(mode=0o700, parents=True, exist_ok=True)
    database = workspace / "events.sqlite3"
    if workspace.stat().st_mode & 0o077 or database.is_symlink():
        raise ValueError("GDELT_PRIVATE_WORKSPACE")
    started, cpu = time.monotonic(), time.process_time()
    requested = wire = failures = failed_streak = 0
    stop = None
    failed_members = []
    with (
        closing(sqlite3.connect(database)) as db,
        httpx.Client(
            timeout=35, headers={"User-Agent": "QuantCore GDELT Historical Pilot/1"}
        ) as client,
    ):
        initialize(db, plan, sha256(raw_plan).hexdigest())
        downloaded = {name for (name,) in db.execute("SELECT name FROM files")}
        budget = (
            plan.max_wire_mib * MIB
            - db.execute("SELECT coalesce(sum(bytes),0) FROM files").fetchone()[0]
        )
        for feed, name in expected:
            if name in downloaded:
                continue
            if budget <= 0 or time.monotonic() - started > plan.max_runtime_seconds:
                stop = "WIRE_OR_TIME_BUDGET"
                break
            if shutil.disk_usage(workspace).free < plan.min_free_mib * MIB:
                stop = "FREE_SPACE_FLOOR"
                break
            request_started = time.monotonic()
            requested += 1
            folder = "events/" if feed == "daily" else "gdeltv2/"
            body = bytearray()
            try:
                with client.stream(
                    "GET", "https://data.gdeltproject.org/" + folder + name + ".zip"
                ) as res:
                    res.raise_for_status()
                    for chunk in res.iter_bytes(chunk_size=65536):
                        wire += len(chunk)
                        budget -= len(chunk)
                        if budget < 0 or len(body) + len(chunk) > MAX_MEMBER_WIRE:
                            raise ValueError("GDELT_WIRE_LIMIT")
                        body.extend(chunk)
                    received = datetime.now(UTC)
                import_member(db, plan, feed, name, bytes(body), received)
                failed_streak = 0
            except httpx.HTTPStatusError as failure:
                status = failure.response.status_code
                failures += 1
                failed_streak += 1
                failed_members.append([name, status])
                if status in {401, 403, 429} or failed_streak >= plan.max_consecutive_failures:
                    stop = f"HTTP_{status}"
                    break
            except httpx.RequestError:
                failures += 1
                failed_streak += 1
                failed_members.append([name, "TRANSPORT"])
                if failed_streak >= plan.max_consecutive_failures:
                    stop = "TRANSPORT"
                    break
            except (ValueError, sqlite3.Error) as failure:
                stop = f"{name}:{type(failure).__name__}:{failure}"
                break
            time.sleep(
                max(0, 1 / plan.max_requests_per_second - (time.monotonic() - request_started))
            )
        result = summary(db)
    return result | {
        "expected_files": len(expected),
        "requests": requested,
        "errors": failures,
        "failed_members": failed_members,
        "wire_bytes_this_run": wire,
        "elapsed_seconds": time.monotonic() - started,
        "cpu_seconds": time.process_time() - cpu,
        "peak_rss_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        "db_bytes": database.stat().st_size,
        "stop": stop,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--plan", type=Path, required=True)
    parser.add_argument("--workspace", type=Path, required=True)
    parser.add_argument("--allow-network", action="store_true")
    args = parser.parse_args()
    if not args.allow_network:
        parser.error("NETWORK_OPT_IN_REQUIRED")
    report = run(args.plan, args.workspace)
    print(json.dumps(report, indent=2))
    if report["stop"] or report["errors"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
