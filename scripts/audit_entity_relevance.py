"""Build a blinded event sample and score external labels on held-out documents."""

import argparse
import json
from collections import Counter, defaultdict
from datetime import UTC, date, datetime
from hashlib import sha256
from pathlib import Path

from quantcore.research.entity_mapping import Entity, EntityCatalog, EntityMapper
from quantcore.research.event_archive import write_json
from quantcore.research.gkg_audit import metrics

SAMPLE_PER_SPLIT = 320
SPLITS = ("development", "check")


def subject(row, mapper, extra=None):
    observed = date.fromisoformat(row["date"])
    nodes = (
        *[Entity(kind="country", key=key) for key in row["geo"]],
        Entity(kind="category", key=row["category"]),
    )
    if extra:
        nodes += mapper.document_entities(
            extra.get("document_geo", ()), extra.get("institutions", ()), extra.get("themes", ())
        )
    return mapper.assess(
        instrument=f"fx:ecb:reference:{row['scope']}",
        evidence=nodes,
        observed_on=observed,
        cutoff=datetime.strptime(row["slot"], "%Y%m%d%H%M%S").replace(tzinfo=UTC),
        baseline=row["levels"][0],
        retrospective=True,
    )


def evaluate_rows(rows, mapper):
    for row in rows:
        basic, augmented = subject(row, mapper), subject(row, mapper, row)
        yield row | {
            "new_levels": [row["levels"][0], basic.level, augmented.level],
            "reason": augmented.reason,
            "paths": augmented.edge_ids,
        }


def stratify(rows, targets):
    """Deduplicate independently of ratings, then sample both partitions by base level."""
    groups = {split: defaultdict(list) for split in SPLITS}
    seen_events, seen_docs = set(), set()
    order = sorted(
        rows,
        key=lambda row: sha256(
            f"entity-20261218:{row['event']}:{row['doc']}:{row['scope']}".encode()
        ).digest(),
    )
    split_by_doc, split_by_event = defaultdict(set), defaultdict(set)
    for row in rows:
        split_by_doc[row["doc"]].add(row["split"])
        split_by_event[row["event"]].add(row["split"])
    for row in order:
        if (
            row["split"] not in groups
            or len(split_by_doc[row["doc"]]) != 1
            or len(split_by_event[row["event"]]) != 1
            or row["event"] in seen_events
            or row["doc"] in seen_docs
        ):
            continue
        seen_events.add(row["event"])
        seen_docs.add(row["doc"])
        groups[row["split"]][row["new_levels"][0]].append(row)
    result = []
    for split, strata in groups.items():
        selected = []
        per_stratum = targets // len(strata)
        for group in strata.values():
            selected.extend(group[:per_stratum])
        if len(selected) < targets:
            remainder = sorted(
                (r for group in strata.values() for r in group[per_stratum:]),
                key=lambda r: sha256(f"fill:{r['doc']}".encode()).digest(),
            )
            selected.extend(remainder[: targets - len(selected)])
        if len(selected) != targets:
            raise ValueError("ENTITY_AUDIT_INSUFFICIENT_STRATA")
        result.extend(
            dict(
                row,
                review_id=sha256(
                    f"{split}:{row['event']}:{row['doc']}:{row['scope']}".encode()
                ).hexdigest(),
            )
            for row in selected
        )
    return result


def score(rows, labels):
    return {
        split: {
            stage: metrics(
                [
                    (labels.get(str(row.get("review_id", index))), row["new_levels"][i])
                    for index, row in enumerate(rows)
                    if row["split"] == split
                ]
            )
            for i, stage in enumerate(("legacy", "graph", "graph_gkg"))
        }
        for split in sorted({row["split"] for row in rows})
    }


def create_packet(cohort, catalog, out, references=()):
    if any((p / ".git").exists() for p in (out, *out.parents)):
        raise ValueError("ENTITY_AUDIT_PRIVATE_OUTPUT_REQUIRED")
    out.mkdir(mode=0o700, parents=True)
    predicted = list(evaluate_rows(cohort, EntityMapper(catalog)))
    selected = stratify(predicted, SAMPLE_PER_SPLIT)
    blind = [
        {key: row[key] for key in ("review_id", "doc", "split", "scope", "slot", "event")}
        for row in sorted(selected, key=lambda row: row["review_id"])
    ]
    write_json(out / "blinded-review.json", blind)
    if references:
        write_json(out / "economic-coverage-checks.json", list(references))
    write_json(out / "predictions.json", selected)
    write_json(out / "labels-template.json", {row["review_id"]: None for row in selected})
    stats = {
        "catalog_version": catalog.version,
        "rows": len(predicted),
        "sample": len(blind),
        "economic_coverage_controls": len(references),
        "sample_baseline": {
            split: dict(Counter(r["new_levels"][0] for r in selected if r["split"] == split))
            for split in SPLITS
        },
        "distribution": [
            dict(Counter(r["new_levels"][index] for r in predicted)) for index in range(3)
        ],
    }
    write_json(out / "summary.json", stats)
    return stats


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cohort", type=Path, required=True)
    parser.add_argument("--catalog", type=Path, required=True)
    parser.add_argument("--reference-plan", type=Path)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--packet", type=Path)
    group.add_argument("--labels", type=Path)
    args = parser.parse_args()
    rows = json.loads(args.cohort.read_text())
    catalog = EntityCatalog.model_validate_json(args.catalog.read_bytes())
    if args.packet:
        references = (
            json.loads(args.reference_plan.read_text())["references"] if args.reference_plan else ()
        )
        stats = create_packet(rows, catalog, args.packet.resolve(), references)
    else:
        labels = json.loads(args.labels.read_text())
        if not all(isinstance(value, bool) or value is None for value in labels.values()):
            raise ValueError("ENTITY_AUDIT_INVALID_LABEL")
        stats = score(list(evaluate_rows(rows, EntityMapper(catalog))), labels)
    print(json.dumps(stats, indent=2))


if __name__ == "__main__":
    main()
