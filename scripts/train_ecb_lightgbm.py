"""Run predeclared retrospective ECB LightGBM experiments on a research workstation."""

import argparse
import json
import platform
import resource
import shutil
import time
from dataclasses import asdict
from hashlib import file_digest
from importlib.metadata import version
from pathlib import Path

from quantcore.research.baselines import HORIZONS
from quantcore.research.lightgbm_runner import Plan, final_fit, tune
from quantcore.research.validation import Experiment, evaluate, load_dataset


def _write(path: Path, payload: dict) -> None:
    path.write_text(json.dumps(payload, indent=2, allow_nan=False) + "\n", encoding="utf-8")


def _sha256(path: Path) -> str:
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def _write_manifest(output: Path, dataset_sha256: str, plan_sha256: str) -> None:
    artifacts = {
        file.relative_to(output).as_posix(): {
            "bytes": file.stat().st_size,
            "sha256": _sha256(file),
        }
        for file in sorted(output.rglob("*"))
        if file.is_file()
    }
    _write(
        output / "manifest.json",
        {
            "version": "task036-artifacts-1",
            "dataset_sha256": dataset_sha256,
            "plan_sha256": plan_sha256,
            "artifacts": artifacts,
        },
    )


def _version_info() -> dict:
    return {
        "python": platform.python_version(),
        "platform": platform.platform(),
        **{library: version(library) for library in ("lightgbm", "numpy", "scipy", "narwhals")},
    }


def run(root: Path, output: Path, plan: Plan) -> dict:
    output = output.resolve()
    if any((path / ".git").exists() for path in (output, *output.parents)):
        raise ValueError("model_artifacts_must_stay_outside_git")
    if output.exists():
        raise FileExistsError(output)
    started, cpu = time.monotonic(), time.process_time()
    dataset = load_dataset(root, expected_sha256=plan.dataset_sha256)
    experiments = tuple(
        Experiment(
            dataset_sha256=plan.dataset_sha256,
            scope=scope,
            horizon=horizon,
            candidate_id="lightgbm-l1-v1",
            candidate_config_sha256=plan.digest,
            use_peer_factor=factor,
            seed=plan.seed,
        )
        for horizon in HORIZONS
        for scope in ("individual", "pooled")
        for factor in (False, True)
    )
    output.mkdir(mode=0o700)
    try:
        # Finish and record every selection before evaluating any validation forecasts.
        choices = {}
        for trial in experiments:
            metrics, seconds = tune(dataset, trial, plan)
            choices[trial.experiment_id] = {"selection": metrics, "fit_seconds": seconds}
        _write(output / "tuning.json", choices)
        summaries = {}
        for trial in experiments:
            variant = (
                f"h{trial.horizon}-{trial.scope}-{'factor' if trial.use_peer_factor else 'base'}"
            )
            folder = output / variant
            folder.mkdir()
            predictions, models = final_fit(
                dataset, trial, plan, choices[trial.experiment_id]["selection"], folder
            )
            ledger = folder / "predictions.jsonl"
            with ledger.open("w", encoding="utf-8", newline="\n") as stream:
                for prediction in predictions:
                    stream.write(prediction.model_dump_json() + "\n")
            result = asdict(evaluate(dataset, trial, predictions))
            _write(
                folder / "models.json",
                {
                    "experiment": trial.model_dump(mode="json"),
                    "experiment_id": trial.experiment_id,
                    "mode": dataset.manifest.mode,
                    "point_in_time_eligible": False,
                    "policy_id": dataset.manifest.policy_id,
                    "attribution": dataset.manifest.attribution,
                    "source_snapshot_sha256": dataset.manifest.source_snapshot_sha256,
                    "feature_definition_id": dataset.manifest.feature_definition_id,
                    "predictions_sha256": _sha256(ledger),
                    "libraries": _version_info(),
                    "models": models,
                },
            )
            summaries[variant] = result | {
                "predeclared_primary": (
                    trial.horizon == plan.primary.horizon
                    and trial.scope == plan.primary.scope
                    and trial.use_peer_factor == plan.primary.use_peer_factor
                ),
                "tuning_fit_seconds": choices[trial.experiment_id]["fit_seconds"],
                "models": {
                    unit: {key: value for key, value in model.items() if key != "transforms"}
                    for unit, model in models.items()
                },
            }
        result = {
            "plan": plan.model_dump(mode="json"),
            "plan_sha256": plan.digest,
            "versions": _version_info(),
            "policy_id": dataset.manifest.policy_id,
            "mode": dataset.manifest.mode,
            "point_in_time_eligible": False,
            "holdout_read": False,
            "wall_seconds": time.monotonic() - started,
            "cpu_seconds": time.process_time() - cpu,
            "peak_rss_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
            "variants": summaries,
        }
        _write(output / "report.json", result)
        _write_manifest(output, plan.dataset_sha256, plan.digest)
    except BaseException:
        shutil.rmtree(output)
        raise
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--plan", type=Path, required=True)
    args = parser.parse_args()
    plan = Plan.model_validate_json(args.plan.read_text(encoding="utf-8"))
    result = run(args.root, args.output, plan)
    print(json.dumps({key: value for key, value in result.items() if key != "variants"}, indent=2))


if __name__ == "__main__":
    main()
