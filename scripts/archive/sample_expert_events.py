"""Private, blinded retrospective EUR/USD packets. No labels or prediction fields."""

import argparse
import json
from datetime import UTC, date, datetime, timedelta
from hashlib import sha256
from pathlib import Path

import duckdb

from quantcore.adapters.gdelt_pilot import ATTRIBUTION
from quantcore.research.event_archive import checksum
from quantcore.research.event_processor import check_policy
from scripts.process_event_archive import POLICIES, source_parts

FIRST = date(2010, 1, 1)
DAYS = (date(2022, 11, 10) - FIRST).days
SEED = "eurusd-research-1"


def digest(value):
    return sha256(f"{SEED}:{value}".encode()).hexdigest()


def schedule():
    for block in range(100):
        order = sorted(range(10), key=lambda j: digest((block, j)))
        if block == 96:
            order.remove(8)
            order.insert(0, 8)
        for j in range(10):
            i = 10 * block + j
            day = FIRST + timedelta(days=((2 * i + 1) * DAYS) // 2000)
            yield i, date(2022, 6, 15) if i == 968 else day, "rrrrreeppu"[order.index(j)]


FILTERS = {
    "r": "true",
    "e": "event_code IN ('0311','061','071','163')",
    "p": """(event_code[:2] IN ('04','05','13','15') AND
 (organization1_kind in ('government','military') OR
 organization2_kind in ('government','military') OR
 (country1 IS NOT NULL AND country2 IS NOT NULL AND country1<>country2)))""",
    "u": "country1 IS NULL AND country2 IS NULL",
}


def candidates(db, root, day, stratum):
    for path, receipt in source_parts(root, day, day):
        view = db.read_parquet(str(path))
        extras = [
            "action_country_fips",
            "source_count",
            "mention_count",
            "article_count",
            "goldstein",
            "average_tone",
            "quad_class",
        ]
        tail = "".join("," + x for x in extras if x in view.columns)
        view.create_view("raw", replace=True)
        result = db.execute(
            f"""SELECT source_id,event_day,source_package,package_sha256,
        source_schema,policy_id,received_at,event_code,country1,country2,organization1_kind,
        organization2_kind,category {tail} FROM raw WHERE event_day=? AND {FILTERS[stratum]}
        ORDER BY sha256(?||source_id::VARCHAR),source_id LIMIT 100""",
            [day, SEED],
        )
        names = [x[0] for x in result.description]
        for values in result.fetchall():
            row = dict(zip(names, values, strict=True))
            check_policy(POLICIES[row["policy_id"]], row["received_at"], datetime.now(UTC))
            row["parquet"] = receipt["parquet_sha256"]
            yield row


def joined(path, day):
    fields = "slot doc confidence themes institutions document_geo matched".split()
    fingerprint = checksum(path)
    rows = [
        r
        for r in json.loads(path.read_bytes())
        if r["scope"] == "EUR/USD" and r["date"] == str(day) and r["matched"]
    ]
    for r in sorted(rows, key=lambda x: digest((x["event"], x["doc"]))):
        _, code, c1, c2, a1, a2 = r["group"]
        yield dict(
            source_id=r["event"],
            event_day=day,
            event_code=code,
            category=r["category"],
            country1=c1,
            country2=c2,
            organization1_kind=a1,
            organization2_kind=a2,
            source_schema="v2-window",
            cohort_sha=fingerprint,
            **{k: r[k] for k in fields},
        )


def signature(row):
    return (
        row["event_code"][:2],
        tuple(
            sorted((row[f"country{i}"] or "", row[f"organization{i}_kind"] or "") for i in (1, 2))
        ),
    )


def draw(db, root, window):
    seen = set()
    recent = {}
    for i, day, stratum in schedule():
        for offset in (0, -1, 1, -2, 2):
            when = day + timedelta(days=offset)
            pool = joined(window, when) if i == 968 else candidates(db, root, when, stratum)
            for row in pool:
                key = signature(row)
                if row["source_id"] in seen or (when - recent.get(key, date.min)).days <= 30:
                    continue
                seen.add(row["source_id"])
                recent[key] = when
                yield dict(i=i, stratum=stratum, **row)
                break
            else:
                continue
            break
        else:
            raise ValueError(f"EMPTY_SLOT {i} {day} {stratum}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("home", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    args.output.mkdir(mode=0o700, exist_ok=False)
    root = args.home / "gdelt-event-archive-2010-2022"
    window = args.home / "event-classification-audit/entity-window/cohort.json"
    with duckdb.connect(config={"threads": 2, "memory_limit": "512MB"}) as db:
        rows = list(draw(db, root, window))
    manifest = {"provider": ATTRIBUTION, "seed": SEED, "target": "EUR/USD", "development": 700}
    for start in range(0, len(rows), 50):
        path = args.output / f"packet-{start:03}.json"
        path.write_text(json.dumps(rows[start : start + 50], default=str, separators=(",", ":")))
        manifest[path.name] = checksum(path)
    (args.output / "manifest.json").write_text(json.dumps(manifest, indent=2))


if __name__ == "__main__":
    main()
