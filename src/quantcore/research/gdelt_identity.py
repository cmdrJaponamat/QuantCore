"""Private, receipt-bound GDELT identity evidence. No article material or URLs."""

import csv
import json
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory

from quantcore.adapters.gdelt_pilot import ATTRIBUTION
from quantcore.core.artifacts import file_sha256, json_sha256
from quantcore.core.enums import DataPermission
from quantcore.research.event_archive import ARCHIVE_POLICY, publish, write_json
from quantcore.research.event_processor import check_policy
from quantcore.research.historical_events import archive_lines, parse_mention
from quantcore.storage.base import StoragePolicyError

IDENTITY_POLICY = ARCHIVE_POLICY.model_copy(
    update={
        "usage_policy_id": "gdelt-structured-identity-v1",
        "source_id": "gdelt:identity",
        "dataset_scope": "gdelt-events-actors-geo-and-mention-positions",
        "derived_data_allowed": DataPermission.ALLOWED,
        "export_allowed": DataPermission.ALLOWED,
        "ml_training_allowed": DataPermission.UNKNOWN,
        "commercial_use_allowed": DataPermission.UNKNOWN,
        "restrictions": (
            "Private local research only. ZIP in memory. No publisher content or URLs.",
            "Attribute The GDELT Project and include its link",
        ),
    }
)
EVIDENCE_VERSION = "gdelt-identity-evidence-v1"
ACTOR_FIELDS = (
    "code",
    "name",
    "country",
    "known_group",
    "ethnic",
    "religion1",
    "religion2",
    "type1",
    "type2",
    "type3",
)
GEO_FIELDS = ("type", "name", "country", "adm1", "adm2", "latitude", "longitude", "feature")
COMMON = ("source_id", "package", "row_number", "received_at")
COLUMNS = {
    "observations": (
        *COMMON,
        "feed",
        "day",
        "added",
        "code",
        "document",
        *(f"actor{i}_{field}" for i in (1, 2) for field in ACTOR_FIELDS),
        *(f"{side}_geo_{field}" for side in ("actor1", "actor2", "action") for field in GEO_FIELDS),
    ),
    "positions": (
        *COMMON,
        "first_at",
        "mentioned_at",
        "collection",
        "document",
        "sentence",
        "actor1_offset",
        "actor2_offset",
        "action_offset",
        "in_raw",
        "confidence",
    ),
}


def observation(row: list[str], feed: str) -> tuple:
    """Align the three geographies without shifting v1 FeatureID into v2 ADM2."""
    width = {"monthly": 57, "daily": 58, "events": 61}[feed]
    if len(row) != width or not row[0].isdigit():
        raise ValueError("IDENTITY_EVENT_SCHEMA")
    day = datetime.strptime(row[1], "%Y%m%d")
    if not 2010 <= day.year <= 2022:
        raise ValueError("IDENTITY_EVENT_PERIOD")
    geo = []
    step = 8 if width == 61 else 7
    for pos in range(35, 35 + 3 * step, step):
        values = row[pos : pos + step]
        if step == 7:
            values.insert(4, "")
        geo.extend(values)
    url = row[-1] if width != 57 else ""
    return (
        feed,
        row[1],
        row[35 + 3 * step],
        row[26],
        sha256(url.encode()).hexdigest() if url else None,
        *row[5:25],
        *geo,
    )


def prepare_evidence(db, output: Path, packages) -> str:
    """Stream (feed, member, trusted digest, ZIP bytes, actual receipt time) in private staging."""
    output = output.resolve()
    if (
        output.exists()
        or output.parent.stat().st_mode & 0o077
        or any((p / ".git").exists() for p in output.parents)
    ):
        raise ValueError("IDENTITY_PRIVATE_OUTPUT")
    with TemporaryDirectory(dir=output.parent) as tmp:
        folder = Path(tmp)
        dest = folder / "publish"
        dest.mkdir(mode=0o700)
        receipts = {}
        for table in COLUMNS:
            (folder / table).touch(mode=0o600)
        for feed, name, digest, body, received in packages:
            if received.utcoffset() is None or received.year < 2010:
                raise ValueError("IDENTITY_RECEIPT_TIME")
            check_policy(IDENTITY_POLICY, received, datetime.now(UTC))
            if sha256(body).hexdigest() != digest or digest in receipts:
                raise ValueError("IDENTITY_PACKAGE_INTEGRITY")
            table = "positions" if feed == "mentions" else "observations"
            count = 0
            with (folder / table).open("a", encoding="utf-8", newline="") as stream:
                write = csv.writer(stream, delimiter="\t", lineterminator="\n").writerow
                for count, row in enumerate(
                    archive_lines(body, name, monthly=feed == "monthly"), 1
                ):
                    if table == "positions":
                        mention = parse_mention(row)
                        if not 2010 <= int(row[2][:4]) <= 2022:
                            raise ValueError("IDENTITY_MENTION_PERIOD")
                        tail = (row[1], row[2], row[3], mention.document_fingerprint, *row[6:12])
                    else:
                        tail = observation(row, feed)
                    write((row[0], digest, count, received.isoformat(), *tail))
            receipts[digest] = dict(
                feed=feed, member=name, received_at=received.isoformat(), rows=count
            )
        artifacts = {}
        for table, columns in COLUMNS.items():
            path = dest / f"{table}.parquet"
            db.execute(
                """
                COPY (SELECT * FROM read_csv(?, columns=?, header=false, auto_detect=false,
                      delim='\t', quote='"', escape='"', parallel=false))
                TO ? (FORMAT PARQUET, COMPRESSION ZSTD)
            """,
                [str(folder / table), dict.fromkeys(columns, "VARCHAR"), str(path)],
            )
            artifacts[path.name] = file_sha256(path)
        manifest = dict(
            version=EVIDENCE_VERSION,
            receipts=receipts,
            artifacts=artifacts,
            policy_sha256=json_sha256(IDENTITY_POLICY.model_dump(mode="json")),
            attribution=ATTRIBUTION,
        )
        write_json(dest / "manifest.json", manifest)
        publish(dest, output)
        return file_sha256(output / "manifest.json")


def attach_evidence(db, path: Path | None, digest: str | None, cutoff: datetime) -> None:
    if path is None:
        for table, columns in COLUMNS.items():
            fields = ", ".join(f'"{c}" VARCHAR' for c in columns)
            db.execute(f"CREATE TEMP TABLE {table} ({fields})")
        return
    path = path.resolve()
    manifest = path / "manifest.json"
    if (
        any((p / ".git").exists() for p in (path, *path.parents))
        or path.stat().st_mode & 0o077
        or manifest.is_symlink()
        or file_sha256(manifest) != digest
    ):
        raise ValueError("IDENTITY_PRIVATE_INPUT_OR_DIGEST")
    info = json.loads(manifest.read_bytes())
    if info["version"] != EVIDENCE_VERSION or info["policy_sha256"] != json_sha256(
        IDENTITY_POLICY.model_dump(mode="json")
    ):
        raise StoragePolicyError("IDENTITY_UNTRUSTED_POLICY")
    now = datetime.now(UTC)
    for r in info["receipts"].values():
        check_policy(IDENTITY_POLICY, datetime.fromisoformat(r["received_at"]), now)
    for table in COLUMNS:
        file = path / f"{table}.parquet"
        if file.is_symlink() or file_sha256(file) != info["artifacts"][file.name]:
            raise ValueError("IDENTITY_EVIDENCE_INTEGRITY")
        db.read_parquet(str(file)).filter(
            f"received_at::TIMESTAMPTZ <= TIMESTAMPTZ '{cutoff.isoformat()}'"
        ).create_view(table)
