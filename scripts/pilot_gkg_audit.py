"""Fetch an explicitly bounded GDELT A/B/C cohort and stage a blinded audit."""

import argparse
import json
import resource
import time
from collections import Counter, defaultdict
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

import httpx

from quantcore.adapters.gdelt_pilot import ATTRIBUTION, BASE_URL, POLICY
from quantcore.core.enums import DataPermission
from quantcore.research.event_archive import publish, write_json
from quantcore.research.event_processor import check_policy
from quantcore.research.gkg_audit import assess, metrics, project_gkg, web_fingerprint
from quantcore.research.historical_events import parse_event, parse_mention

SUFFIXES = {"A": ".export.CSV", "B": ".mentions.CSV", "C": ".gkg.csv"}
MIB = 1024**2
STAGES = ("A", "B", "C")
AUDIT_POLICY = POLICY.model_copy(
    update={
        "usage_policy_id": "gdelt-audit-structured-v1",
        "dataset_scope": "gdelt-v2-events-mentions-gkg-structured-audit",
        "derived_data_allowed": DataPermission.ALLOWED,
        "export_allowed": DataPermission.ALLOWED,
    }
)


def fetch(client, member, scratch, budget):
    if budget <= 0:
        raise ValueError("GKG_PILOT_WIRE_BUDGET")
    path = scratch / member
    written = 0
    digest = sha256()
    time.sleep(0.55)
    with client.stream("GET", BASE_URL + member + ".zip") as res, path.open("xb") as file:
        res.raise_for_status()
        for data in res.iter_raw(65536):
            written += len(data)
            if written > min(budget, 12 * MIB):
                raise ValueError("GKG_PILOT_WIRE_BUDGET")
            digest.update(data)
            file.write(data)
    return path, written, digest.hexdigest()


def rows(path, member):
    with ZipFile(path) as archive:
        files = archive.infolist()
        if (
            len(files) != 1
            or files[0].filename.lower() != member.lower()
            or files[0].file_size > 96 * MIB
        ):
            raise ValueError("GKG_PILOT_ARCHIVE_SCHEMA")
        with archive.open(files[0]) as stream:
            for index, blob in enumerate(stream):
                if index >= 60000 or len(blob) > MIB:
                    raise ValueError("GKG_PILOT_ROW_BUDGET")
                yield blob.decode("utf8", errors="surrogateescape").rstrip("\r\n").split("\t")


def iso(slot):
    return datetime.strptime(slot, "%Y%m%d%H%M%S").replace(tzinfo=UTC).isoformat()


def process_slot(slot, inputs, plan):
    organizations = {name for row in plan["instruments"].values() for name in row["institutions"]}
    events = {
        e.identity: e
        for row in rows(inputs["A"], slot + SUFFIXES["A"])
        if (e := parse_event(row, v2=True))
    }
    gkg = defaultdict(set)
    locations = {}
    for row in rows(inputs["C"], slot + SUFFIXES["C"]):
        document = project_gkg(row, slot, organizations)
        if document is not None:
            gkg[document.fingerprint].add(document)
    joined = {}
    for row in rows(inputs["B"], slot + SUFFIXES["B"]):
        mention = parse_mention(row)
        key = web_fingerprint(row[3], row[5])
        if key is None or mention.identity not in events:
            continue
        if mention.mention_time > iso(slot):
            continue
        event = events[mention.identity]
        choices = gkg.get(key, set())
        document = next(iter(choices)) if len(choices) == 1 else None
        pair = (mention.identity, key)
        if pair not in joined:
            joined[pair] = {"event": event, "mention": mention, "document": document}
            # Only retained in process RAM for the blinded handoff.
            locations[key] = row[5]
        elif joined[pair]["mention"] != mention:
            joined[pair]["document"] = None
    result = []
    stamp = datetime.fromisoformat(iso(slot))
    for (event_id, key), evidence in joined.items():
        event, mention, doc = (evidence[k] for k in ("event", "mention", "document"))
        countries = {event.actor1_country, event.actor2_country} - {None}
        for instrument, rule in plan["instruments"].items():
            base = (
                "POTENTIAL"
                if countries.intersection(rule["event_countries"])
                else "LOW"
                if countries or event.actor1_kind or event.actor2_kind
                else "UNKNOWN"
            )
            result.append(
                {
                    "doc": key,
                    "event": event_id,
                    "scope": instrument,
                    "date": event.day,
                    "code": event.code,
                    "category": event.category,
                    "actors": [event.actor1_kind, event.actor2_kind],
                    "geo": sorted(countries),
                    "group": [
                        event.day,
                        event.code,
                        event.actor1_country,
                        event.actor2_country,
                        event.actor1_kind,
                        event.actor2_kind,
                    ],
                    "levels": assess(
                        base,
                        mention.confidence,
                        doc,
                        datetime.fromisoformat(mention.mention_time),
                        stamp,
                        min_confidence=plan["min_confidence"],
                        accepted_themes=set(plan["themes"]),
                        institutions=set(rule["institutions"]),
                        geography=set(rule["gkg_countries"]),
                    ),
                    "slot": slot,
                    "matched": doc is not None,
                    "confidence": mention.confidence,
                    "themes": sorted(doc.themes.intersection(plan["themes"])) if doc else [],
                }
            )
    return (
        result,
        locations,
        {
            "events": len(events),
            "gkg_documents": len(gkg),
            "event_document_pairs": len(joined),
            "joined_pairs": sum(r["document"] is not None for r in joined.values()),
        },
    )


def sample(evidence, plan):
    """Choose one row per document/instrument, prior to looking at GKG predictions."""
    by_stratum = defaultdict(list)
    unique = set()
    for item in sorted(
        evidence,
        key=lambda row: sha256(
            f"{plan['seed']}:{row['doc']}:{row['event']}:{row['scope']}".encode()
        ).digest(),
    ):
        key = item["doc"], item["scope"]
        if key not in unique:
            by_stratum[item["split"], item["levels"][0]].append(item)
            unique.add(key)
    return [item for rows in by_stratum.values() for item in rows[: plan["samples_per_stratum"]]]


def challenge_sample(evidence, plan):
    """Separate enrichment-screened challenge, excluded from blind base scores."""
    candidates = sorted(
        (row for row in evidence if row["themes"]),
        key=lambda row: (
            row["levels"][2] == row["levels"][0],
            row["levels"][2] != "HIGH",
            sha256(f"{plan['seed']}:{row['doc']}".encode()).digest(),
        ),
    )
    seen = set()
    result = []
    for row in candidates:
        key = row["doc"]
        if key not in seen:
            result.append(row)
            seen.add(key)
        if len(result) == 12:
            break
    return result


def reference_panel(evidence, plan):
    """Match independently selected public releases or reports, without title inference."""
    references = {}
    for entry in plan.get("references", ()):
        url = entry["url"]
        variants = (url, url.rstrip("/") + "/", url.replace("https:", "http:"))
        digests = {web_fingerprint("1", variant) for variant in variants}
        references[entry["id"]] = [
            row for row in evidence if row["doc"] in digests and row["scope"] == entry["scope"]
        ]
    return references


def run(plan, output, *, preview=False):
    if output.exists() or any((p / ".git").exists() for p in output.parents):
        raise ValueError("GKG_PRIVATE_NEW_OUTPUT")
    output.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    if output.parent.stat().st_mode & 0o077:
        raise ValueError("GKG_PRIVATE_NEW_OUTPUT")
    slots = [slot for members in plan["slots"].values() for slot in members]
    if (
        len(slots) != len(set(slots))
        or not 1 <= len(slots) <= 12
        or not 0 < plan["max_wire_bytes"] <= 100663296
        or any(
            slot[:6] != "202206"
            or len(slot) != 14
            or not slot.isascii()
            or not slot.isdigit()
            or slot[-2:] != "00"
            or int(slot[-4:-2]) % 15
            for slot in slots
        )
    ):
        raise ValueError("GKG_PILOT_PLAN_BOUNDS")
    now = datetime.now(UTC)
    check_policy(AUDIT_POLICY, now, now)
    receipts, evidence, locators, per_slot = [], [], {}, {}
    start, cpu = time.monotonic(), time.process_time()
    wire = 0
    with TemporaryDirectory(dir=output.parent) as tmp, httpx.Client(timeout=25) as client:
        stage = Path(tmp) / "publish"
        stage.mkdir(mode=0o700)
        for split, members in plan["slots"].items():
            for slot in members:
                with TemporaryDirectory(dir=tmp) as path:
                    inputs = {}
                    for key, suffix in SUFFIXES.items():
                        member = slot + suffix
                        inputs[key], n, digest = fetch(
                            client, member, Path(path), plan["max_wire_bytes"] - wire
                        )
                        wire += n
                        receipts.append(
                            {
                                "source": BASE_URL + member + ".zip",
                                "received_at": datetime.now(UTC).isoformat(),
                                "sha256": digest,
                                "bytes": n,
                            }
                        )
                    pending, urls, per_slot[slot] = process_slot(slot, inputs, plan)
                evidence.extend(item | {"split": split} for item in pending)
                locators.update(urls)
        selected = sample(evidence, plan)
        challenge = challenge_sample(evidence, plan)
        write_json(
            stage / "pilot.json",
            {
                "attribution": ATTRIBUTION,
                "policy": AUDIT_POLICY.usage_policy_id,
                "pit_eligible": False,
                "receipts": receipts,
                "coverage": per_slot,
                "sample": selected,
                "enrichment_challenge": challenge,
                "reference_panel": reference_panel(evidence, plan),
                "plan_sha256": sha256(
                    json.dumps(plan, sort_keys=True, separators=(",", ":")).encode()
                ).hexdigest(),
                "document_pairs": {
                    "distinct_documents": len(locators),
                    "matched_documents": len({r["doc"] for r in evidence if r["matched"]}),
                },
                "predictions": {
                    key: dict(Counter(item["levels"][idx] for item in evidence))
                    for idx, key in enumerate(STAGES)
                },
                "wall_seconds": time.monotonic() - start,
                "cpu_seconds": time.process_time() - cpu,
                "rss_bytes": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024,
            },
        )
        publish(stage, output)
    if preview:
        for i, row in enumerate(selected):
            print(i, row["split"], row["scope"], locators[row["doc"]].split("?", 1)[0])
        for i, row in enumerate(challenge):
            print(f"C{i}", row["split"], row["scope"], locators[row["doc"]].split("?", 1)[0])


def evaluate(pilot, labels):
    return {
        split: {
            stage: metrics(
                [
                    (labels.get(str(i)), row["levels"][idx])
                    for i, row in enumerate(pilot["sample"])
                    if row["split"] == split
                ]
            )
            for idx, stage in enumerate(STAGES)
        }
        for split in sorted({row["split"] for row in pilot["sample"]})
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--plan", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--allow-network", action="store_true")
    parser.add_argument("--blind-preview", action="store_true")
    parser.add_argument("--labels", type=Path)
    args = parser.parse_args()
    if args.labels:
        print(
            json.dumps(
                evaluate(
                    json.loads((args.output / "pilot.json").read_text()),
                    json.loads(args.labels.read_text()),
                ),
                indent=2,
            )
        )
    elif args.allow_network and args.plan:
        run(json.loads(args.plan.read_text()), args.output.resolve(), preview=args.blind_preview)
    else:
        parser.error("Provide --labels for offline scoring, or --allow-network and --plan.")


if __name__ == "__main__":
    main()
