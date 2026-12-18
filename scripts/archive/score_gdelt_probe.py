"""Validate the independently entered ratings before looking at baseline selections."""

import argparse
import json
from collections import Counter
from pathlib import Path

from scripts.archive.score_expert_events import (
    CATALOG,
    EntityCatalog,
    EntityMapper,
    review,
    subject,
    verify,
)


def ratings(text, expected):
    result = {}
    for token in text.split():
        i = int(token[:-1])
        if i in result or token[-1] not in "xuclhfsEG":
            raise ValueError("INVALID_REVIEW")
        result[i] = token[-1]
    if set(result) != expected:
        raise ValueError("INCOMPLETE_REVIEW")
    return result


def audit(work, out):
    verify(work)
    selected = {r["i"]: r for r, lvl, _ in review(work)[700:] if lvl == "UNKNOWN"}
    labels = ratings((out / "manual.txt").read_text(), set(selected))
    mapper = EntityMapper(EntityCatalog.model_validate_json(CATALOG.read_bytes()))
    counts = Counter()
    for i, r in selected.items():
        key = labels[i]
        p = out / f"{i}.json"
        data = json.loads(p.read_bytes())
        docs = [d for d in data.get("docs", {}).values() if d]
        if not docs and key != "x":
            raise ValueError("MISSING_EVIDENCE")
        counts[key] += 1
        group = "random" if r["stratum"] == "r" else "targeted"
        strong = any((data["hits"][fp] or 0) >= 60 for fp, d in data["docs"].items() if d)
        if key not in "xu":
            counts[group] += 1
            counts["resolved60"] += strong
        counts["matched"] += bool(docs)
        counts["mentions"] += bool(data.get("hits"))
        for field in ("themes", "organizations", "persons", "locations", "gcam"):
            counts[field] += any(d[field] for d in docs)
        if key in "EG":
            geo = sorted(set(filter(None, [r["country1"], r["country2"]])))
            base = (
                "POTENTIAL"
                if {"EUR", "USA"}.intersection(geo)
                else "LOW"
                if geo or r["organization1_kind"] or r["organization2_kind"]
                else "UNKNOWN"
            )
            row = dict(
                r,
                scope="EUR/USD",
                geo=geo,
                date=r["event_day"],
                levels=[base],
                slot=r.get("slot", r["event_day"].replace("-", "") + "000000"),
            )
            missed = subject(row, mapper, row).level in {"UNKNOWN", "LOW"}
            counts["missed"] += missed
            counts["missed60"] += strong and missed
            counts["positive60"] += strong
            counts[group + "_positive"] += 1
    return counts


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("work", type=Path)
    parser.add_argument("out", type=Path)
    args = parser.parse_args()
    print(json.dumps(audit(args.work, args.out)))
