"""Build private retrospective ECB examples and walk-forward transform manifests."""

import argparse
import json
import resource
import shutil
import time
from collections import Counter
from hashlib import file_digest, sha256
from pathlib import Path

from quantcore.research.baselines import (
    FIRST_FOLD,
    HOLDOUT_START,
    HORIZONS,
    TRAIN_START,
    VALIDATION_START,
)
from quantcore.research.training_data import (
    FACTOR,
    MODE,
    VERSION,
    DatasetConfig,
    build_examples,
    fit_transforms,
)
from scripts.acquire_ecb_history import POLICY
from scripts.evaluate_ecb_baselines import _read_preholdout


def build(root: Path, output: Path, config: DatasetConfig) -> dict:
    output = output.resolve()
    if any((path / ".git").exists() for path in (output, *output.parents)):
        raise ValueError("training_data_must_stay_outside_git")
    if output.exists():
        raise FileExistsError(output)
    started = time.monotonic()
    cpu = time.process_time()
    panel, digest = _read_preholdout(root)
    examples = build_examples(panel, config, source_sha256=digest, policy_id=POLICY)
    if not examples:
        raise ValueError("no_training_examples")
    transforms = fit_transforms(examples)
    output.mkdir(mode=0o700)
    try:
        by_split = {}
        for split in ("train", "validation"):
            path = output / f"{split}.jsonl"
            selected = [row for row in examples if row.split == split]
            with path.open("w", encoding="utf-8", newline="\n") as artifact:
                for row in selected:
                    artifact.write(row.model_dump_json() + "\n")
            by_split[split] = {
                "individual_rows": dict(sorted(Counter(row.horizon for row in selected).items())),
                "pooled_rows": dict(
                    sorted(
                        Counter(row.horizon for row in selected if row.matched_weight > 0).items()
                    )
                ),
                "matched_baseline_rows": dict(
                    sorted(
                        Counter(
                            row.horizon
                            for row in selected
                            if row.matched_weight > 0 and row.baseline_eligible
                        ).items()
                    )
                ),
            }
        with (output / "transforms.jsonl").open("w", encoding="utf-8", newline="\n") as artifact:
            for transform in transforms:
                artifact.write(transform.model_dump_json() + "\n")
        artifacts = {}
        for name in ("train.jsonl", "validation.jsonl", "transforms.jsonl"):
            path = output / name
            with path.open("rb") as artifact:
                artifacts[name] = {
                    "sha256": file_digest(artifact, "sha256").hexdigest(),
                    "bytes": path.stat().st_size,
                }
        manifest = {
            "version": VERSION,
            "mode": MODE,
            "point_in_time_eligible": False,
            "source_snapshot_sha256": digest,
            "policy_id": POLICY,
            "attribution": "Source: ECB statistics",
            "instruments": sorted(panel),
            "train_start": TRAIN_START.isoformat(),
            "validation_start": VALIDATION_START.isoformat(),
            "holdout_start_excluded": HOLDOUT_START.isoformat(),
            "evaluation_years": list(range(FIRST_FOLD, HOLDOUT_START.year)),
            "horizons_publications": HORIZONS,
            "target": "forward_log_return_same_calendar_year_complete_window",
            "decision_clock": "simulated_same_date_23:00Z",
            "feature_definition_id": config.features.definition_id,
            "feature_order": (*config.selected, FACTOR),
            "config": config.model_dump(mode="json"),
            "counts": by_split,
            "transforms": len(transforms),
            "artifacts": artifacts,
        }
        payload = json.dumps(manifest, sort_keys=True, separators=(",", ":"), allow_nan=False)
        manifest["dataset_sha256"] = sha256(payload.encode()).hexdigest()
        (output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    except BaseException:
        shutil.rmtree(output)
        raise
    return {
        "dataset_sha256": manifest["dataset_sha256"],
        "source_snapshot_sha256": digest,
        "feature_definition_id": config.features.definition_id,
        "counts": by_split,
        "transforms": len(transforms),
        "bytes": sum(path.stat().st_size for path in output.iterdir()),
        "cpu_seconds": time.process_time() - cpu,
        "wall_seconds": time.monotonic() - started,
        "peak_rss_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--config", type=Path)
    args = parser.parse_args()
    config = (
        DatasetConfig.model_validate_json(args.config.read_text())
        if args.config
        else DatasetConfig()
    )
    print(json.dumps(build(args.root, args.output, config), indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
