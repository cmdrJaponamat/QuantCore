"""Private, bounded bulk import of the published GDELT daily/early monthly projection."""

import argparse
import fcntl
import json
import re
import shutil
import sqlite3
import time
from collections import Counter
from contextlib import closing
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import httpx

from quantcore.adapters.gdelt_pilot import ATTRIBUTION
from quantcore.research.event_archive import (
    ARCHIVE_POLICY,
    BASE,
    MEGABYTE,
    SCHEMA,
    ArchiveFile,
    ArchivePlan,
    checksum,
    create_views,
    initialize,
    inventory,
    project_zip,
    publish,
    register,
    require_policy,
    resident_peak,
    resource_check,
    restore,
    save_parquet,
    write_json,
)

CATALOG_LIMIT = 2 * MEGABYTE
TRANSFER_CHUNK = MEGABYTE


class Downloader:
    def __init__(self, state, client, plan, workspace):
        self.state, self.client, self.plan, self.workspace = state, client, plan, workspace
        self.last = 0.0

    def used(self) -> int:
        return self.state.execute(
            "SELECT coalesce(sum(coalesce(actual,reserved)),0) FROM traffic"
        ).fetchone()[0]

    def get(self, name: str, target: Path, *, limit: int) -> datetime:
        for attempt in range(1, self.plan.network_attempts + 1):
            try:
                return self._get_once(name, target, limit=limit)
            except (httpx.TransportError, httpx.HTTPStatusError) as error:
                if isinstance(error, httpx.HTTPStatusError) and (
                    error.response.status_code not in {408, 429, 500, 502, 503, 504}
                ):
                    raise
                delay = retry_after(error)
                wait = max(delay, self.plan.retry_initial_seconds * 2 ** (attempt - 1))
                if (
                    attempt == self.plan.network_attempts
                    or wait > self.plan.retry_wait_limit_seconds
                ):
                    raise
                target.unlink(missing_ok=True)
                time.sleep(wait)
        raise AssertionError("GD_RETRY_CONFIGURATION")

    def _get_once(self, name: str, target: Path, *, limit: int) -> datetime:
        reserve = min(limit, self.plan.wire_bytes - self.used())
        if reserve <= 0 or reserve > self.plan.temporary_bytes:
            raise ValueError("GD_TRAFFIC_OR_TEMP_BUDGET")
        require_policy(datetime.now(UTC))
        resource_check(self.workspace, self.plan, reserve)
        time.sleep(max(0, 1 / self.plan.requests_per_second - (time.monotonic() - self.last)))
        self.last = time.monotonic()
        with self.state:
            request = self.state.execute(
                "INSERT INTO traffic VALUES (NULL,?,?,NULL)", (name, reserve)
            ).lastrowid
        actual = 0
        try:
            with self.client.stream("GET", BASE + name) as response:
                response.raise_for_status()
                size = response.headers.get("Content-Length")
                if size is not None and size.isdigit() and int(size) > reserve:
                    raise ValueError("GD_MEMBER_WIRE_LIMIT")
                with target.open("xb") as file:
                    for part in response.iter_bytes(chunk_size=TRANSFER_CHUNK):
                        actual += len(part)
                        if actual > reserve:
                            raise ValueError("GD_MEMBER_WIRE_LIMIT")
                        if time.monotonic() - self.last > self.plan.max_member_wall_seconds:
                            raise ValueError("GD_MEMBER_TIME_BUDGET")
                        file.write(part)
                    if actual == 0:
                        raise ValueError("GD_EMPTY_RESPONSE")
            return datetime.now(UTC)
        finally:
            with self.state:
                self.state.execute(
                    "UPDATE traffic SET actual=? WHERE sequence=?", (actual, request)
                )


def retry_after(error: Exception) -> float:
    if not isinstance(error, httpx.HTTPStatusError):
        return 0
    value = error.response.headers.get("Retry-After", "")
    if value.isascii() and value.isdigit():
        return int(value)
    try:
        until = parsedate_to_datetime(value)
    except (ValueError, TypeError, OverflowError):
        return 0
    if until.tzinfo is None:
        until = until.replace(tzinfo=UTC)
    return max(0, (until - datetime.now(UTC)).total_seconds())


def get_catalog(downloader: Downloader, tmp: Path) -> set[str]:
    path = tmp / "catalog.html"
    downloader.get("index.html", path, limit=CATALOG_LIMIT)
    pattern = rb'href="([0-9]{6,8}(?:\.export\.CSV)?\.zip)"'
    entries = {name.decode("ascii") for name in re.findall(pattern, path.read_bytes(), re.I)}
    if "201001.zip" not in entries or "20221231.export.CSV.zip" not in entries:
        raise ValueError("GD_CATALOG_UNEXPECTED")
    return entries


def load_file(
    item: ArchiveFile, plan: ArchivePlan, workspace: Path, state, db, downloader: Downloader
) -> dict:
    month = workspace / "events" / item.month
    month.mkdir(parents=True, exist_ok=True)
    target = month / item.period
    existing = restore(state, target, item.name)
    if existing is not None:
        return existing
    with TemporaryDirectory(dir=workspace / "staging", prefix="ingest-") as work:
        staging = Path(work)
        raw, projected, artifact = (
            staging / "source.zip",
            staging / "projected.tsv",
            staging / "publish",
        )
        artifact.mkdir()
        received_at = downloader.get(item.name, raw, limit=plan.max_member_wire_bytes)
        rejected = Counter()
        rows, kept, expanded = project_zip(raw, projected, item, plan, workspace, rejected=rejected)
        if rows == 0 or kept == 0:
            raise ValueError("GD_ARCHIVE_UNEXPECTED_EMPTY")
        receipt = {
            "month": item.month,
            "name": item.name,
            "source_url": BASE + item.name,
            "schema": SCHEMA,
            "source_schema": "gdelt-v1-57" if item.early else "gdelt-daily-58",
            "policy": ARCHIVE_POLICY.usage_policy_id,
            "attribution": ATTRIBUTION,
            "received_at": received_at.isoformat(),
            "sha256": checksum(raw),
            "wire_bytes": raw.stat().st_size,
            "rows_read": rows,
            "out_of_period": rows - kept - sum(rejected.values()),
            "rejected": dict(rejected),
            "expanded_bytes": expanded,
        }
        raw.unlink()
        parquet = artifact / "events.parquet"
        require_policy(received_at)
        receipt["rows"] = save_parquet(db, projected, parquet, receipt, kept)
        receipt["content_schema"] = "gdelt-event-content-v1"
        receipt["missing_provider_day"] = db.execute(
            "SELECT count(*) FROM partition_data WHERE provider_added_day IS NULL"
        ).fetchone()[0]
        receipt["exact_duplicates"] = kept - receipt["rows"]
        receipt["parquet_bytes"] = parquet.stat().st_size
        receipt["parquet_sha256"] = checksum(parquet)
        total = sum(p.stat().st_size for p in (workspace / "events").glob("*/*/*"))
        if (
            total + receipt["parquet_bytes"] + 16 * MEGABYTE > plan.permanent_bytes
            or projected.stat().st_size + receipt["parquet_bytes"] > plan.temporary_bytes * 3 // 4
        ):
            raise ValueError("GD_PERMANENT_OR_TEMP_BUDGET")
        resource_check(workspace, plan)
        write_json(artifact / "receipt.json", receipt)
        publish(artifact, target)
        register(state, receipt)
        return receipt


def configure(db, plan: ArchivePlan, workspace: Path) -> None:
    db.execute("SET threads=1")
    db.execute("SET memory_limit=?", [f"{plan.duckdb_memory_mib}MiB"])
    db.execute("SET temp_directory=?", [str(workspace / "staging" / "duckdb")])
    db.execute("SET max_temp_directory_size=?", [str(plan.temporary_bytes // 4) + "B"])


def archive(root: Path, plan_path: Path, through: int | None, continue_after_year: bool) -> None:
    raw_plan = plan_path.read_bytes()
    plan = ArchivePlan.model_validate_json(raw_plan)
    root = root.resolve()
    project = Path(__file__).resolve().parents[1]
    if (
        root == project
        or project in root.parents
        or any((p / ".git").exists() for p in (root, *root.parents))
    ):
        raise ValueError("GD_PRIVATE_WORKSPACE")
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    if root.stat().st_mode & 0o077:
        raise ValueError("GD_PRIVATE_WORKSPACE")
    (root / "staging").mkdir(exist_ok=True)
    with (root / "archive.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        for abandoned in (root / "staging").glob("ingest-*"):
            shutil.rmtree(abandoned)
        run(root, raw_plan, plan, through, continue_after_year)


def run(root, raw_plan, plan, through, continue_after_year):
    started, cpu = time.monotonic(), time.process_time()
    with (
        closing(sqlite3.connect(root / "ingest.sqlite3")) as state,
        duckdb.connect(str(root / "archive.duckdb")) as db,
        httpx.Client(
            timeout=plan.timeout_seconds, headers={"User-Agent": "QuantCore GDELT Archive/1"}
        ) as client,
    ):
        initialize(state)
        sha = sha256(raw_plan).hexdigest()
        pinned = state.execute("SELECT sha FROM archive_identity").fetchone()
        if pinned and pinned[0] != sha:
            raise ValueError("GD_PLAN_CHANGE_REQUIRES_NEW_WORKSPACE")
        if not pinned:
            with state:
                state.execute("INSERT INTO archive_identity VALUES (?)", [sha])
        configure(db, plan, root)
        downloader = Downloader(state, client, plan, root)
        with TemporaryDirectory(dir=root / "staging", prefix="ingest-") as scratch:
            catalog = get_catalog(downloader, Path(scratch))
        expected = tuple(
            item
            for year in range(plan.first_year, plan.last_year + 1)
            for month in range(1, 13)
            for item in inventory(year, month)
        )
        missing = [item.name for item in expected if item.name not in catalog]
        if len(missing) > plan.allowed_missing_daily or any(
            item.name in missing and (item.early or item.period not in plan.known_missing_daily)
            for item in expected
        ):
            raise ValueError("GD_CATALOG_COVERAGE")
        print(json.dumps({"catalog_missing": missing, "wire_used": downloader.used()}), flush=True)
        for year in range(plan.first_year, min(through or plan.last_year, plan.last_year) + 1):
            receipts = []
            for month in range(1, 13):
                items = inventory(year, month)
                month_receipts = [
                    load_file(item, plan, root, state, db, downloader)
                    for item in items
                    if item.name in catalog
                ]
                receipts.extend(month_receipts)
                print(
                    json.dumps(
                        {
                            "month": items[0].month,
                            "packages": len(month_receipts),
                            "rows": sum(r["rows"] for r in month_receipts),
                            "wire_used": downloader.used(),
                            "wall_s": round(time.monotonic() - started, 2),
                            "rss_bytes": resident_peak(),
                        }
                    ),
                    flush=True,
                )
            year_zip = sum(r["wire_bytes"] for r in receipts)
            year_data = sum(r["parquet_bytes"] for r in receipts)
            projections = yearly_projection(root, year_zip, year_data, plan, catalog)
            with state:
                state.execute(
                    "INSERT OR REPLACE INTO checkpoints VALUES (?,?)",
                    (year, json.dumps(projections, sort_keys=True)),
                )
            create_views(db, root)
            print(json.dumps({"year_completed": year, "gate": projections}, indent=2), flush=True)
            if not projections["passes"]:
                raise ValueError("GD_YEARLY_RESOURCE_GATE")
            if year == plan.first_year and not continue_after_year:
                break
        print(
            json.dumps(
                {
                    "elapsed_seconds": time.monotonic() - started,
                    "cpu_seconds": time.process_time() - cpu,
                    "peak_rss_bytes": resident_peak(),
                    "wire_used": downloader.used(),
                }
            ),
            flush=True,
        )


def yearly_projection(root: Path, year_zip: int, year_data: int, plan: ArchivePlan, catalog: set):
    # Source index estimated 38.2 GB; add allowance for rounding and retries.
    count = sum(
        item.name in catalog
        for year in range(plan.first_year, plan.last_year + 1)
        for month in range(1, 13)
        for item in inventory(year, month)
    )
    wire = 42_100_000_000 if count > 39 else year_zip * (plan.last_year - plan.first_year + 1) * 1.1
    data = int(
        wire * year_data / year_zip * 1.3
    )  # capacity allowance for a larger compression ratio
    disk = shutil.disk_usage(root)
    existing = sum(p.stat().st_size for p in (root / "events").glob("*/*/*"))
    free_headroom = int(disk.free - disk.total * plan.free_disk_fraction) + existing
    return {
        "measured_year_wire_bytes": year_zip,
        "measured_year_parquet_bytes": year_data,
        "forecast_wire_bytes": int(wire),
        "forecast_parquet_bytes": data,
        "disk_headroom_bytes": free_headroom,
        "passes": wire <= plan.wire_bytes and data <= min(free_headroom, plan.permanent_bytes),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workspace", type=Path, required=True)
    parser.add_argument("--plan", type=Path, required=True)
    parser.add_argument("--through-year", type=int)
    parser.add_argument("--continue-after-year-gate", action="store_true")
    parser.add_argument("--allow-network", action="store_true")
    opts = parser.parse_args()
    if not opts.allow_network or (
        opts.through_year is not None and not 2010 <= opts.through_year <= 2022
    ):
        parser.error("GD_RESEARCH_NETWORK_OPT_IN_AND_PREHOLDOUT_YEAR")
    archive(opts.workspace, opts.plan, opts.through_year, opts.continue_after_year_gate)


if __name__ == "__main__":
    main()
