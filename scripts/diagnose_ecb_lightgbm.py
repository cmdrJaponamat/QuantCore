"""Summarize frozen TASK-036 artifacts without fitting models or opening holdout."""

import argparse
import json
from collections import defaultdict
from hashlib import sha256
from itertools import combinations
from pathlib import Path
from statistics import median

import numpy as np

from quantcore.research.baselines import HORIZONS
from quantcore.research.validation import Prediction, load_dataset


def _digest(data: bytes) -> str:
    return sha256(data).hexdigest()


def _artifact(root: Path, manifest: dict, name: str) -> bytes:
    info = manifest["artifacts"][name]
    with (root / name).open("rb") as stream:
        raw = stream.read(info["bytes"] + 1)
    if len(raw) != info["bytes"] or _digest(raw) != info["sha256"]:
        raise ValueError(f"experiment_artifact_mismatch:{name}")
    return raw


def _correlation(left: np.ndarray, right: np.ndarray) -> float | None:
    valid = np.isfinite(left) & np.isfinite(right)
    a, b = left[valid], right[valid]
    if len(a) < 3 or np.ptp(a) == 0 or np.ptp(b) == 0:
        return None
    return float(np.corrcoef(a, b)[0, 1])


def summarize(actual: np.ndarray, forecast: np.ndarray) -> dict:
    q05, q50, q95 = np.quantile(forecast, [0.05, 0.5, 0.95])
    scale = np.mean(np.abs(actual))
    return {
        "rows": len(actual),
        "forecast_quantiles": [float(q) for q in (q05, q50, q95)],
        "mean_absolute_forecast": float(np.mean(np.abs(forecast))),
        "mean_absolute_actual": float(scale),
        "absolute_scale_ratio": float(np.mean(np.abs(forecast)) / scale) if scale else None,
        "forecast_exact_zero_fraction": float(np.mean(forecast == 0)),
        "forecast_positive_fraction": float(np.mean(forecast > 0)),
        "correlation": _correlation(actual, forecast),
        "relative_mae_reduction": (
            float(1 - np.mean(np.abs(forecast - actual)) / scale) if scale else None
        ),
    }


def _feature_profile(rows, names: tuple[str, ...]) -> dict:
    """Compare within-instrument features, without confounding scale across series."""
    values = np.asarray([[row.values[name] for name in names] for row in rows], dtype=float)
    pairs = {}
    for i, j in combinations(range(len(names)), 2):
        value = _correlation(values[:, i], values[:, j])
        if value is not None:
            pairs[f"{names[i]} / {names[j]}"] = value
    return {
        "correlations": pairs,
        "constant_or_missing": [
            name
            for name, column in zip(names, values.T, strict=True)
            if np.unique(column[np.isfinite(column)]).size <= 1
        ],
    }


def diagnose(dataset_root: Path, experiment_root: Path, manifest_sha256: str) -> dict:
    raw = (experiment_root / "manifest.json").read_bytes()
    if _digest(raw) != manifest_sha256:
        raise ValueError("unexpected_experiment_manifest")
    manifest = json.loads(raw)
    report = json.loads(_artifact(experiment_root, manifest, "report.json"))
    data = load_dataset(dataset_root, expected_sha256=manifest["dataset_sha256"])
    names = data.manifest.feature_order
    training = defaultdict(list)
    for row in data.train:
        if row.horizon == 1 and row.baseline_eligible and row.matched_weight:
            training[row.instrument].append(row)
    thresholds = {}
    profiles = {}
    event_rates = {}
    for series, rows in training.items():
        volatility = [r.values["volatility"] for r in rows if r.values["volatility"] is not None]
        thresholds[series] = tuple(np.quantile(volatility, [1 / 3, 2 / 3]))
        magnitudes = np.abs([r.target_log_return for r in rows])
        # Used only for sizing the candidate tail-event target, no models scored for it.
        q90 = float(np.quantile(magnitudes, 0.9))
        matching = [
            r
            for r in data.validation
            if r.horizon == 1
            and r.instrument == series
            and r.baseline_eligible
            and r.matched_weight
        ]
        event_rates[series] = sum(abs(r.target_log_return) > q90 for r in matching) / len(matching)
        profiles[series] = _feature_profile(rows, names)
    variants = {}
    for horizon in HORIZONS:
        expected = {
            (row.instrument, row.origin): row
            for row in data.validation
            if row.horizon == horizon and row.baseline_eligible and row.matched_weight
        }
        for scope in ("individual", "pooled"):
            for factor in ("base", "factor"):
                name = f"h{horizon}-{scope}-{factor}"
                summary = report["variants"][name]
                content = _artifact(experiment_root, manifest, f"{name}/predictions.jsonl")
                ledger = {}
                for line in content.splitlines():
                    prediction = Prediction.model_validate_json(line)
                    key = prediction.instrument, prediction.origin
                    if prediction.experiment_id != summary["experiment_id"] or key in ledger:
                        raise ValueError("unexpected_prediction_identity")
                    ledger[key] = prediction.value
                if ledger.keys() != expected.keys():
                    raise ValueError("prediction_mask_mismatch")
                groups = defaultdict(list)
                for key, row in expected.items():
                    value = ledger[key]
                    actual = row.target_log_return
                    vol = row.values["volatility"]
                    low, high = thresholds[row.instrument]
                    regime = (
                        "unknown"
                        if vol is None
                        else "low"
                        if vol <= low
                        else "high"
                        if vol > high
                        else "middle"
                    )
                    pair = actual, value
                    for group in ("overall", regime, str(row.origin.year), row.instrument):
                        groups[group].append(pair)
                variants[name] = {
                    key: summarize(*np.asarray(rows).T) for key, rows in groups.items()
                }
    pair_medians = {
        pair: median(
            p["correlations"][pair] for p in profiles.values() if pair in p["correlations"]
        )
        for pair in set().union(*(p["correlations"] for p in profiles.values()))
    }
    return {
        "experiment_manifest_sha256": manifest_sha256,
        "dataset_sha256": manifest["dataset_sha256"],
        "train_feature_profiles": profiles,
        "median_within_instrument_correlations": dict(sorted(pair_medians.items())),
        "variants": variants,
        "validation_tail_event_rates_from_training_threshold": event_rates,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", required=True, type=Path)
    parser.add_argument("--experiment", required=True, type=Path)
    parser.add_argument("--manifest-sha256", required=True)
    args = parser.parse_args()
    print(json.dumps(diagnose(args.root, args.experiment, args.manifest_sha256), allow_nan=False))


if __name__ == "__main__":
    main()
