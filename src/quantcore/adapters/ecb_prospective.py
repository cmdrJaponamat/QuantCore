"""Receipt-time ECB reference snapshots, isolated from retrospective history."""

import csv
import hashlib
import io
import json
import os
import sqlite3
from collections.abc import Callable
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path

import httpx

from quantcore.core.enums import DataPermission, VerificationStatus
from quantcore.core.execution import before_request, checkpoint
from quantcore.core.models import DataUsagePolicy
from quantcore.storage.policy import StoragePermission, authorize

CURRENCIES = ("USD", "GBP", "JPY", "CHF", "AUD", "CAD", "NZD", "SEK")
URL = "https://data-api.ecb.europa.eu/service/data/EXR/D." + "+".join(CURRENCIES) + ".EUR.SP00.A"
POLICY = DataUsagePolicy(
    usage_policy_id="ecb-own-exr-prospective-20261217-v1",
    source_id="ecb:exr",
    dataset_scope="ecb-own-exr-eight-direct-eur-rates",
    policy_version="2026-12-17-v1",
    terms_url="https://www.ecb.europa.eu/stats/ecb_statistics/governance_and_quality_framework/html/usage_policy.en.html",
    valid_from=datetime(2026, 12, 17, tzinfo=UTC),
    verified_at=datetime(2026, 12, 17, tzinfo=UTC),
    verification_status=VerificationStatus.VERIFIED,
    evidence_reference=(
        "https://www.ecb.europa.eu/stats/ecb_statistics/governance_and_quality_framework/html/usage_policy.en.html",
        "https://www.ecb.europa.eu/services/using-our-site/disclaimer/html/index.en.html",
    ),
    raw_storage_allowed=DataPermission.ALLOWED,
    normalized_storage_allowed=DataPermission.ALLOWED,
    historical_archive_allowed=DataPermission.ALLOWED,
    derived_data_allowed=DataPermission.ALLOWED,
    statistical_analysis_allowed=DataPermission.ALLOWED,
    ml_training_allowed=DataPermission.ALLOWED,
    attribution_required=True,
)
MAX_RESPONSE = 2 * 1024**2
MAX_STAGING = 500 * 1024**2


def parse_response(
    raw: bytes, start: date, end: date
) -> tuple[tuple[str, str, str | None, str], ...]:
    reader = csv.DictReader(io.StringIO(raw.decode("utf-8-sig")))
    required = {
        "KEY",
        "FREQ",
        "CURRENCY",
        "CURRENCY_DENOM",
        "EXR_TYPE",
        "EXR_SUFFIX",
        "TIME_PERIOD",
        "OBS_VALUE",
        "OBS_STATUS",
        "SOURCE_AGENCY",
    }
    if not required <= set(reader.fieldnames or ()):
        raise ValueError("unexpected_ecb_schema")
    rows = []
    seen = set()
    for row in reader:
        currency = row["CURRENCY"]
        day = date.fromisoformat(row["TIME_PERIOD"])
        if (
            currency not in CURRENCIES
            or row["KEY"] != f"EXR.D.{currency}.EUR.SP00.A"
            or row["FREQ"] != "D"
            or row["CURRENCY_DENOM"] != "EUR"
            or row["EXR_TYPE"] != "SP00"
            or row["EXR_SUFFIX"] != "A"
            or row["SOURCE_AGENCY"] != "4F0"
            or not start <= day <= end
        ):
            raise ValueError("unexpected_ecb_series")
        if (currency, day) in seen:
            raise ValueError("duplicate_observation")
        seen.add((currency, day))
        value = None
        if row["OBS_VALUE"]:
            try:
                value = Decimal(row["OBS_VALUE"])
            except InvalidOperation as exc:
                raise ValueError("invalid_rate") from exc
            if not value.is_finite() or value <= 0:
                raise ValueError("invalid_rate")
        if (row["OBS_STATUS"] == "A") != (value is not None) or row["OBS_STATUS"] not in {"A", "H"}:
            raise ValueError("unexpected_status")
        rows.append(
            (
                currency,
                day.isoformat(),
                str(value) if value is not None else None,
                row["OBS_STATUS"],
            )
        )
    if {row[0] for row in rows} != set(CURRENCIES):
        raise ValueError("missing_currency")
    return tuple(rows)


class ProspectiveECBStore:
    """Content-addressed raw responses and append-only local observation versions."""

    def __init__(self, root: Path) -> None:
        self.root = root.resolve()
        project = Path(__file__).resolve().parents[3]
        if (
            self.root == project
            or project in self.root.parents
            or any((parent / ".git").exists() for parent in (self.root, *self.root.parents))
        ):
            raise ValueError("market_payload_must_stay_outside_git")
        self.raw_root = self.root / "raw"
        self.raw_root.mkdir(parents=True, exist_ok=True)
        self.db_path = self.root / "prospective.sqlite3"
        self.db = sqlite3.connect(self.db_path, check_same_thread=False)
        self.db.execute("PRAGMA foreign_keys=ON")
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS snapshots (
                sha256 TEXT PRIMARY KEY, received_at TEXT NOT NULL, http_date TEXT,
                url TEXT NOT NULL, params_json TEXT NOT NULL, raw_file TEXT NOT NULL,
                usage_policy_id TEXT NOT NULL, mode TEXT NOT NULL
                    CHECK (mode = 'PROSPECTIVE_RECEIPT')
            );
            CREATE TABLE IF NOT EXISTS observations (
                currency TEXT NOT NULL, observed_date TEXT NOT NULL,
                revision INTEGER NOT NULL, value TEXT, status TEXT NOT NULL,
                first_received_at TEXT NOT NULL, raw_sha256 TEXT NOT NULL,
                PRIMARY KEY (currency, observed_date, revision),
                FOREIGN KEY (raw_sha256) REFERENCES snapshots(sha256)
            );
            CREATE INDEX IF NOT EXISTS observations_by_receipt
                ON observations(first_received_at);
            CREATE TABLE IF NOT EXISTS receipts (
                receipt_id TEXT PRIMARY KEY, raw_sha256 TEXT NOT NULL,
                received_at TEXT NOT NULL, http_date TEXT, params_json TEXT NOT NULL,
                FOREIGN KEY (raw_sha256) REFERENCES snapshots(sha256)
            );
        """)
        with self.db:
            self.db.execute(
                "INSERT OR IGNORE INTO receipts "
                "SELECT 'initial:' || s.sha256, s.sha256, s.received_at, s.http_date, "
                "s.params_json FROM snapshots AS s WHERE NOT EXISTS "
                "(SELECT 1 FROM receipts AS r WHERE r.raw_sha256=s.sha256 "
                "AND r.received_at=s.received_at)"
            )

    def close(self) -> None:
        self.db.close()

    def __enter__(self):
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def save(
        self,
        raw: bytes,
        rows: tuple[tuple[str, str, str | None, str], ...],
        *,
        received_at: datetime,
        http_date: str | None,
        params: dict[str, str],
    ) -> tuple[int, int, int]:
        authorize(
            POLICY,
            (StoragePermission.RAW, StoragePermission.NORMALIZED, StoragePermission.ARCHIVE),
            received_at=received_at,
            now=received_at,
        )
        digest = hashlib.sha256(raw).hexdigest()
        filename = f"{digest}.csv"
        path = self.raw_root / filename
        if path.exists():
            if hashlib.sha256(path.read_bytes()).hexdigest() != digest:
                raise ValueError("corrupt_raw_snapshot")
        else:
            used = sum(p.stat().st_size for p in self.root.rglob("*") if p.is_file())
            if used + len(raw) > MAX_STAGING:
                raise ValueError("staging_budget_exceeded")
            temporary = self.raw_root / f".{digest}.{os.getpid()}.tmp"
            try:
                with temporary.open("xb") as stream:
                    stream.write(raw)
                    stream.flush()
                    os.fsync(stream.fileno())
                try:
                    os.link(temporary, path)
                except FileExistsError:
                    if hashlib.sha256(path.read_bytes()).hexdigest() != digest:
                        raise ValueError("corrupt_raw_snapshot") from None
            finally:
                temporary.unlink(missing_ok=True)
        stamp = received_at.astimezone(UTC).isoformat()
        saved = duplicates = revisions = 0
        with self.db:
            self.db.execute(
                "INSERT OR IGNORE INTO snapshots VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    digest,
                    stamp,
                    http_date,
                    URL,
                    json.dumps(params, sort_keys=True),
                    filename,
                    POLICY.usage_policy_id,
                    "PROSPECTIVE_RECEIPT",
                ),
            )
            self.db.execute(
                "INSERT OR IGNORE INTO receipts VALUES (?, ?, ?, ?, ?)",
                (
                    hashlib.sha256(f"{stamp}|{digest}".encode()).hexdigest(),
                    digest,
                    stamp,
                    http_date,
                    json.dumps(params, sort_keys=True),
                ),
            )
            for currency, day, value, status in rows:
                latest = self.db.execute(
                    "SELECT revision, value, status FROM observations "
                    "WHERE currency=? AND observed_date=? ORDER BY revision DESC LIMIT 1",
                    (currency, day),
                ).fetchone()
                if latest is not None and (latest[1], latest[2]) == (value, status):
                    duplicates += 1
                    continue
                revision = latest[0] + 1 if latest is not None else 0
                self.db.execute(
                    "INSERT INTO observations VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (currency, day, revision, value, status, stamp, digest),
                )
                saved += 1
                revisions += revision > 0
        return saved, duplicates, revisions


def capture_once(
    store: ProspectiveECBStore,
    *,
    lookback_days: int = 7,
    clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    fetch: Callable[..., httpx.Response] = httpx.get,
) -> tuple[int, int, int]:
    now = clock().astimezone(UTC)
    params = {
        "startPeriod": (now.date() - timedelta(days=lookback_days)).isoformat(),
        "endPeriod": now.date().isoformat(),
    }
    checkpoint()
    before_request("ecb-exr")
    response = fetch(
        URL, params=params, headers={"Accept": "text/csv", "Connection": "close"}, timeout=30
    )
    response.raise_for_status()
    if response.headers.get("content-type", "").split(";")[0] != "text/csv":
        raise ValueError("unexpected_content_type")
    raw = response.content
    received_at = clock().astimezone(UTC)
    if not raw or len(raw) > MAX_RESPONSE:
        raise ValueError("response_budget_exceeded")
    rows = parse_response(raw, date.fromisoformat(params["startPeriod"]), now.date())
    checkpoint()
    return store.save(
        raw, rows, received_at=received_at, http_date=response.headers.get("date"), params=params
    )
