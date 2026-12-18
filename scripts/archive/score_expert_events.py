"""Compare the previous entity audit with the frozen EUR/USD challenger."""

import argparse
import json
from collections import Counter
from datetime import date
from hashlib import sha256
from pathlib import Path

from quantcore.research.entity_mapping import EntityCatalog, EntityMapper
from quantcore.research.event_archive import checksum
from quantcore.research.expert_relevance import ResearchRules, report, screen
from scripts.archive.audit_entity_relevance import subject
from scripts.archive.sample_expert_events import schedule, signature

ROOT = Path(__file__).resolve().parents[2]
CONFIG = ROOT / "docs/research/EXPERT-EURUSD-V1.json"
CATALOG = ROOT / "docs/research/EVENT-ENTITY-CATALOG.json"
FREEZE = "d3707da5dd2c2b7d497c74362c170a9d6041cdbfe28eb686050457d4ac8b4d04"
RATINGS = "2394885b2a71de599b064d324b531fe340c54302573bb4898cfa08fc13d7dfdb"
# The archive relocation changed only the sampler's operational import.
SAMPLER_ORIGINAL = "6a02585f8e4daabfa5b6d9a0f16d153881fdfa7050f00aba51fadcccff1a4dbb"
SAMPLER_RELOCATED = "02f5c1b51977a860287e286f03cec872459cf47e4391a8b4a2581321c46b6593"


def verify(work):
    lock = work / "freeze.json"
    if checksum(lock) != FREEZE:
        raise ValueError("EXPERT_LOCK_CHANGED")
    paths = [
        ROOT / "src/quantcore/research/expert_relevance.py",
        CONFIG,
        CATALOG,
        ROOT / "scripts/archive/sample_expert_events.py",
        ROOT / "scripts/archive/audit_entity_relevance.py",
        work / "manifest.json",
        work / "legend.json",
        *(work / f"labels-{i:03}.txt" for i in range(0, 700, 50)),
    ]
    actual = {p.name: checksum(p) for p in paths}
    if actual["sample_expert_events.py"] == SAMPLER_RELOCATED:
        actual["sample_expert_events.py"] = SAMPLER_ORIGINAL
    if actual != json.loads(lock.read_bytes()):
        raise ValueError("EXPERT_FROZEN_INPUT_CHANGED")
    labels = b"".join((work / f"labels-{i:03}.txt").read_bytes() for i in range(0, 1000, 50))
    if sha256(labels).hexdigest() != RATINGS:
        raise ValueError("EXPERT_RATINGS_CHANGED")


def review(work):
    manifest = json.loads((work / "manifest.json").read_bytes())
    legend = json.loads((work / "legend.json").read_bytes())
    rows = []
    for i in range(0, 1000, 50):
        path = work / f"packet-{i:03}.json"
        if checksum(path) != manifest[path.name]:
            raise ValueError("EXPERT_PACKET_CHANGED")
        labels = (work / f"labels-{i:03}.txt").read_text().strip()
        if len(labels) != 50:
            raise ValueError("EXPERT_INCOMPLETE_BATCH")
        for row, key in zip(json.loads(path.read_bytes()), labels, strict=True):
            level, reason = legend[key].split("|", 1)
            if level not in {"LOW", "HIGH", "POTENTIAL", "UNKNOWN"} or not reason:
                raise ValueError("EXPERT_BAD_LABEL")
            rows.append((row, level, key))
    seen = set()
    recent = {}
    last = date.min
    for (i, day, stratum), (row, _, _) in zip(schedule(), rows, strict=True):
        observed = date.fromisoformat(row["event_day"])
        group = signature(row)
        if (
            row["i"] != i
            or row["stratum"] != stratum
            or observed <= last
            or abs((observed - day).days) > 2
            or observed.year > 2022
            or row["source_id"] in seen
            or (observed - recent.get(group, date.min)).days <= 30
        ):
            raise ValueError("EXPERT_SPLIT_INVALID")
        seen.add(row["source_id"])
        recent[group] = last = observed
    return rows


def compare(row, mapper, rules):
    actors = row["country1"], row["country2"]
    roles = row["organization1_kind"], row["organization2_kind"]
    geo = sorted(set(filter(None, actors)))
    base = (
        "POTENTIAL"
        if {"EUR", "USA"}.intersection(geo)
        else "LOW"
        if geo or any(roles)
        else "UNKNOWN"
    )
    data = dict(
        row,
        geo=geo,
        date=row["event_day"],
        scope=rules.instrument,
        levels=[base],
        slot=row.get("slot", row["event_day"].replace("-", "") + "000000"),
    )
    old = subject(data, mapper, data)
    new = screen(rules, date.fromisoformat(row["event_day"]), row["event_code"], actors, roles)
    return old.level, new.level, new.reason


def evaluate(work):
    verify(work)
    rows = review(work)
    mapper = EntityMapper(EntityCatalog.model_validate_json(CATALOG.read_bytes()))
    rules = ResearchRules.model_validate_json(CONFIG.read_bytes())
    results = {"development": Counter(v for _, v, _ in rows[:700]), "version": rules.version}
    predictions = [(r["stratum"], v, k, *compare(r, mapper, rules)) for r, v, k in rows[700:]]
    for group in ("r", "e", "p", "u", "epu", "repu"):
        scores = {}
        sample = [t for t in predictions if t[0] in group]
        for name, index in (("old", 3), ("new", 4)):
            stats = report([x[1] for x in sample], [x[index] for x in sample])
            stats["unresolved_candidates"] = sum(
                x[1] == "UNKNOWN" and x[index] in {"HIGH", "POTENTIAL"} for x in sample
            )
            scores[name] = stats
        results[group] = scores
    results["missed_channels"] = Counter(
        k
        for _, truth, k, _, pred, _ in predictions
        if truth in {"HIGH", "POTENTIAL"} and pred in {"UNKNOWN", "LOW"}
    )
    results["false_alarms"] = Counter(
        reason
        for _, truth, _, _, pred, reason in predictions
        if truth == "LOW" and pred in {"HIGH", "POTENTIAL"}
    )
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("work", type=Path)
    print(json.dumps(evaluate(parser.parse_args().work), indent=2))
