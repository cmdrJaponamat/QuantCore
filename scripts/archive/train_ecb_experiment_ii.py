"""Run predeclared one-publication ECB targets in a private research workspace."""

import argparse
import json
import platform
import resource
import shutil
import time
from collections import defaultdict, deque
from dataclasses import dataclass
from datetime import date
from hashlib import sha256
from importlib.metadata import version
from itertools import product
from pathlib import Path
from typing import Annotated, Literal

import lightgbm as lgb
import numpy as np
from pydantic import Field, StringConstraints

from quantcore.core.models import DomainModel
from quantcore.research.baselines import HOLDOUT_START, VALIDATION_START
from quantcore.research.experiment_metrics import (
    calibration,
    confidence_thresholds,
    expected_calibration_error,
    probability_metrics,
    ratio_intervals,
)
from quantcore.research.lightgbm_runner import Parameters, feature_matrix, fit_booster
from quantcore.research.training_data import FACTOR, Example
from quantcore.research.validation import (
    Batch,
    Dataset,
    Experiment,
    Scope,
    load_dataset,
    prepare_batches,
    prepare_tuning_batches,
)

Target = Literal["magnitude", "tail", "direction"]
TARGETS: tuple[Target, ...] = ("magnitude", "tail", "direction")
Key = tuple[str, date]


class Plan(DomainModel):
    version: Literal["ecb-experiment-ii-v1"]
    dataset_sha256: Annotated[str, StringConstraints(pattern=r"^[a-f0-9]{64}$")]
    horizon: Literal[1]
    inner_years: tuple[Literal[2017], Literal[2018], Literal[2019]]
    seed: int = Field(ge=0, le=2**31 - 1)
    threads: int = Field(ge=1, le=4)
    grid: tuple[Parameters, ...] = Field(min_length=1, max_length=4)
    scopes: tuple[Literal["individual"], Literal["pooled"]]
    peer_factor: tuple[Literal[False], Literal[True]]
    compact_features: tuple[str, ...] = Field(min_length=1)
    primary_variant: Literal["pooled-compact-base"]
    rolling_window: int = Field(ge=2, le=100)
    tail_quantile: float = Field(gt=0.5, lt=1)
    nominal_coverage: tuple[Literal[0.1], Literal[0.2], Literal[0.3], Literal[0.5], Literal[1.0]]
    bootstrap_block: int = Field(ge=2, le=40)
    bootstrap_draws: int = Field(ge=10_000, le=100_000)
    family_comparisons: Literal[96]
    relative_loss_reduction: float = Field(gt=0, lt=1)
    minimum_directional_gain: float = Field(gt=0, lt=1)
    minimum_signal_dates: int = Field(ge=1)
    minimum_signal_rows: int = Field(ge=1)
    minimum_tail_episodes: int = Field(ge=1)
    calibration_bins: int = Field(ge=2, le=20)


def _key(row: Example) -> Key:
    return row.instrument, row.origin


def _digest(content: bytes) -> str:
    return sha256(content).hexdigest()


def _write(path: Path, payload: dict) -> None:
    path.write_text(json.dumps(payload, indent=2, allow_nan=False) + "\n", encoding="utf-8")


class ResearchRows:
    def __init__(self, dataset: Dataset, plan: Plan):
        self.plan = plan
        self.train = tuple(row for row in dataset.train if row.horizon == plan.horizon)
        self.validation = tuple(row for row in dataset.validation if row.horizon == plan.horizon)
        self.series = tuple(sorted({r.instrument for r in self.train}))
        self.train_mask = {
            _key(r): r for r in self.train if r.baseline_eligible and r.matched_weight
        }
        self.validation_mask = {
            _key(r): r for r in self.validation if r.baseline_eligible and r.matched_weight
        }

    def tail_thresholds(self, year: int) -> dict[str, float]:
        return {
            instrument: float(
                np.quantile(
                    [
                        abs(r.target_log_return)
                        for r in self.train
                        if r.instrument == instrument and r.target_date < date(year, 1, 1)
                    ],
                    self.plan.tail_quantile,
                )
            )
            for instrument in self.series
        }


def _label(raw: np.ndarray, target: Target, threshold: np.ndarray) -> np.ndarray:
    if target == "magnitude":
        return abs(raw)
    if target == "tail":
        return (abs(raw) > threshold).astype(float)
    return (raw > 0).astype(float)


def baseline_forecasts(
    rows: tuple[Example, ...],
    inputs: tuple[Example, ...],
    target: Target,
    tail_thresholds: dict[str, float],
    window: int,
) -> dict[Key, dict[str, float]]:
    """Consume only labels complete by each origin, without moving the target threshold."""
    histories = defaultdict(list)
    for row in sorted(rows, key=lambda row: row.target_date):
        histories[row.instrument].append(row)
    result = {}
    for instrument, history in histories.items():
        next_label = 0
        all_values = []
        recent = deque(maxlen=window)
        successes = 0
        last_sign = None
        threshold = tail_thresholds.get(instrument, 0)
        for row in sorted(
            (r for r in inputs if r.instrument == instrument), key=lambda r: r.origin
        ):
            while next_label < len(history) and history[next_label].target_date <= row.origin:
                change = history[next_label].target_log_return
                next_label += 1
                if target == "magnitude":
                    outcome = abs(change)
                elif target == "tail":
                    outcome = int(abs(change) > threshold)
                elif change:
                    outcome = int(change > 0)
                    last_sign = outcome
                else:
                    continue
                all_values.append(outcome)
                recent.append(outcome)
                successes += outcome
            if target == "magnitude":
                values = {
                    "history": float(np.median(all_values)),
                    "rolling": float(np.median(recent)),
                }
            else:
                values = {
                    "history": (successes + 1) / (len(all_values) + 2),
                    "rolling": (sum(recent) + 1) / (len(recent) + 2),
                }
                if target == "direction":
                    values |= {"up": 1.0, "down": 0.0, "last": float(last_sign or 0)}
            result[_key(row)] = values
    return result


@dataclass(frozen=True)
class Variant:
    scope: Scope
    compact: bool
    factor: bool

    @property
    def name(self) -> str:
        return "-".join(
            (self.scope, "compact" if self.compact else "full", "factor" if self.factor else "base")
        )


@dataclass(frozen=True)
class Fold:
    train: lgb.Dataset
    inputs: np.ndarray
    keys: tuple[Key, ...]
    labels: np.ndarray
    eligible: np.ndarray


def _fold(
    batch: Batch,
    features: tuple[str, ...],
    target: Target,
    thresholds: dict[str, float],
    labels: dict,
) -> Fold:
    columns = [batch.feature_order.index(name) for name in features]
    fit_rows = tuple(line.inputs for line in batch.train)
    raw = np.asarray([line.target for line in batch.train])
    keep = raw != 0 if target == "direction" else np.ones(raw.size, dtype=bool)
    threshold = np.asarray([thresholds.get(row.instrument, 0) for row in fit_rows])
    train = lgb.Dataset(
        feature_matrix(fit_rows)[keep][:, columns],
        label=_label(raw, target, threshold)[keep],
        weight=np.asarray([r.weight for r in fit_rows])[keep],
        feature_name=list(features),
        params={"feature_pre_filter": False},
    )
    keys = tuple((row.instrument, row.origin) for row in batch.predict)
    actual = np.asarray([labels[key].target_log_return for key in keys])
    limits = np.asarray([thresholds.get(key[0], 0) for key in keys])
    return Fold(
        train,
        feature_matrix(batch.predict)[:, columns],
        keys,
        _label(actual, target, limits),
        actual != 0 if target == "direction" else np.ones(len(keys), dtype=bool),
    )


def _predict(model: lgb.Booster, matrix: np.ndarray, plan: Plan, target: Target) -> np.ndarray:
    values = model.predict(matrix, num_threads=plan.threads)
    return np.maximum(values, 0) if target == "magnitude" else values


def _fit(fold: Fold, parameters: Parameters, plan: Plan, target: Target) -> lgb.Booster:
    return fit_booster(
        fold.train,
        parameters,
        objective="regression_l1" if target == "magnitude" else "binary",
        threads=plan.threads,
        seed=plan.seed,
    )


def _fit_loss(y: np.ndarray, prediction: np.ndarray, target: Target) -> np.ndarray:
    return abs(y - prediction) if target == "magnitude" else (y - prediction) ** 2


def select(
    folds: tuple[Fold, ...], target: Target, plan: Plan
) -> tuple[Parameters, tuple[float, ...], list[float]]:
    scores = []
    predictions = []
    for parameters in plan.grid:
        fit = tuple(
            _predict(_fit(f, parameters, plan, target), f.inputs, plan, target) for f in folds
        )
        predictions.append(fit)
        losses = [
            _fit_loss(f.labels, p, target)[f.eligible] for f, p in zip(folds, fit, strict=True)
        ]
        scores.append(float(np.concatenate(losses).mean()))
    best = int(np.argmin(scores))
    cutoffs = (
        confidence_thresholds(np.concatenate(predictions[best]), plan.nominal_coverage)
        if target == "direction"
        else ()
    )
    return plan.grid[best], cutoffs, scores


def _baselines(
    research: ResearchRows, thresholds: dict[int, dict[str, float]], target: Target
) -> tuple[dict, str]:
    plan = research.plan
    tune = {}
    for year in plan.inner_years:
        past = tuple(r for r in research.train if r.origin.year <= year)
        match = tuple(r for r in research.train_mask.values() if r.origin.year == year)
        tune.update(baseline_forecasts(past, match, target, thresholds[year], plan.rolling_window))
    instruments = np.asarray([key[0] for key in tune])
    actual = np.asarray([research.train_mask[k].target_log_return for k in tune])
    limits = np.asarray([thresholds[k[1].year].get(k[0], 0) for k in tune])
    labels = _label(actual, target, limits)
    eligible = actual != 0 if target == "direction" else np.ones(len(actual), dtype=bool)
    scores = {}
    for name in next(iter(tune.values())):
        forecast = np.asarray([values[name] for values in tune.values()])
        loss = _fit_loss(labels, forecast, target)
        if target == "direction":
            loss = labels != (forecast >= 0.5)
        scores[name] = float(
            np.mean([loss[(instruments == series) & eligible].mean() for series in research.series])
        )
    return scores, min(scores, key=scores.__getitem__)


def _intervals(values: np.ndarray, dates: np.ndarray, calendar: tuple[date, ...], plan: Plan):
    daily = {day: values[dates == day].sum(axis=0) for day in sorted(set(dates))}
    return ratio_intervals(
        daily,
        calendar,
        block=plan.bootstrap_block,
        draws=plan.bootstrap_draws,
        family=plan.family_comparisons,
        seed=plan.seed,
    )


def _accuracy(actual: np.ndarray, predicted: np.ndarray, eligible: np.ndarray) -> float | None:
    return (
        float((actual[eligible] == (predicted[eligible] >= 0.5)).mean()) if eligible.any() else None
    )


def direction_scores(
    records: dict,
    y: np.ndarray,
    known: np.ndarray,
    dates: np.ndarray,
    calendar: tuple[date, ...],
    plan: Plan,
    baselines: dict[str, np.ndarray],
    champion: str,
) -> list[dict]:
    probabilities = np.asarray([r[0] for r in records.values()])
    outcomes = y == (probabilities >= 0.5)
    delta = outcomes.astype(float) - (y == (baselines[champion] >= 0.5))
    result = []
    for index, coverage in enumerate(plan.nominal_coverage):
        signal = abs(probabilities - 0.5) > np.asarray([r[1][index] for r in records.values()])
        mask = signal & known
        hit = _accuracy(y, probabilities, mask)
        base = {name: _accuracy(y, p, mask) for name, p in baselines.items()}
        intervals = _intervals(
            np.column_stack(((outcomes - 0.5) * mask, delta * mask, mask)), dates, calendar, plan
        )
        observed_days = len(set(dates[mask]))
        gain = hit - base[champion] if hit is not None else None
        result.append(
            {
                "nominal_coverage": coverage,
                "coverage_eligible": float(mask.sum() / known.sum()),
                "coverage_all": float(signal.mean()),
                "no_signal": int((~signal).sum()),
                "rows": int(mask.sum()),
                "signal_dates": observed_days,
                "accuracy": hit,
                "ece_selected": (
                    expected_calibration_error(
                        calibration(y[mask], probabilities[mask], plan.calibration_bins),
                        int(mask.sum()),
                    )
                    if mask.any()
                    else None
                ),
                "baseline_accuracy": base,
                "interval_vs_half": intervals[0],
                "interval_vs_baseline": intervals[1],
                "passes": bool(
                    gain is not None
                    and gain >= plan.minimum_directional_gain
                    and observed_days >= plan.minimum_signal_dates
                    and mask.sum() >= plan.minimum_signal_rows
                    and all(interval is not None and interval[0] > 0 for interval in intervals)
                ),
            }
        )
    return result


def _report(
    records: dict, research: ResearchRows, target: Target, thresholds: dict, champion: str
) -> dict:
    plan = research.plan
    mask = research.validation_mask
    if records.keys() != mask.keys():
        raise ValueError("unmatched_common_validation_mask")
    forecasts = baseline_forecasts(
        research.train + research.validation,
        tuple(mask.values()),
        target,
        thresholds,
        plan.rolling_window,
    )
    baselines = {
        name: np.asarray([forecasts[k][name] for k in records])
        for name in next(iter(forecasts.values()))
    }
    raw = np.asarray([mask[k].target_log_return for k in records])
    predicted = np.asarray([r[0] for r in records.values()])
    limits = np.asarray([thresholds.get(k[0], 0) for k in records])
    y = _label(raw, target, limits)
    known = raw != 0 if target == "direction" else np.ones(len(raw), dtype=bool)
    dates = np.asarray([key[1] for key in records])
    instruments = np.asarray([key[0] for key in records])
    calendar = tuple(sorted({d for r in research.validation for d in (r.origin, r.target_date)}))
    table = {}
    for name, values in {"model": predicted, **baselines}.items():
        if target == "magnitude":
            table[name] = {
                "mae": float(abs(y - values).mean()),
                "rmse": float(
                    np.mean(
                        [
                            np.sqrt(
                                np.mean(
                                    (y[instruments == series] - values[instruments == series]) ** 2
                                )
                            )
                            for series in research.series
                        ]
                    )
                ),
            }
        else:
            table[name] = probability_metrics(y[known], values[known], plan.calibration_bins)
            per_series = [known & (instruments == series) for series in research.series]
            table[name]["macro_ece"] = float(
                np.mean(
                    [
                        expected_calibration_error(
                            calibration(y[m], values[m], plan.calibration_bins), int(m.sum())
                        )
                        for m in per_series
                        if m.any()
                    ]
                )
            )
    counts = {"rows": int(known.sum()), "dates": len(set(dates)), "scores": table}
    if target == "direction":
        return counts | {
            "coverage": direction_scores(
                records, y, known, dates, calendar, plan, baselines, champion
            )
        }
    metric = "mae" if target == "magnitude" else "brier"
    relative = 1 - table["model"][metric] / table[champion][metric]
    difference = _fit_loss(y, predicted, target) - _fit_loss(y, baselines[champion], target)
    (interval,) = _intervals(np.column_stack((difference, np.ones(len(y)))), dates, calendar, plan)
    event_dates = set(dates[y == 1]) if target == "tail" else set()
    episodes = sum(
        day in event_dates and (i == 0 or calendar[i - 1] not in event_dates)
        for i, day in enumerate(calendar)
    )
    guard = "rmse" if target == "magnitude" else "log_loss"
    passes = (
        relative >= plan.relative_loss_reduction
        and interval is not None
        and interval[1] < 0
        and table["model"][guard] <= table[champion][guard]
        and (target == "magnitude" or episodes >= plan.minimum_tail_episodes)
    )
    return counts | {
        "interval": interval,
        "relative_reduction": relative,
        "passes": passes,
        "tail_episodes": episodes,
    }


def run(root: Path, output: Path, plan_path: Path) -> dict:
    content = plan_path.read_bytes()
    plan = Plan.model_validate_json(content)
    plan_sha = _digest(content)
    dataset = load_dataset(root, expected_sha256=plan.dataset_sha256)
    research = ResearchRows(dataset, plan)
    cutoff = VALIDATION_START.year
    years = range(cutoff, HOLDOUT_START.year)
    thresholds = {year: research.tail_thresholds(year) for year in (*plan.inner_years, cutoff)}
    variants = [
        Variant(scope, compact, factor)
        for scope, compact, factor in product(plan.scopes, (False, True), plan.peer_factor)
    ]
    names = dataset.manifest.feature_order
    if not set(plan.compact_features) < set(names) - {FACTOR} or len(
        set(plan.compact_features)
    ) != len(plan.compact_features):
        raise ValueError("invalid_compact_features")
    output = output.resolve()
    if any((path / ".git").exists() for path in (output, *output.parents)):
        raise ValueError("model_artifacts_must_stay_outside_git")
    output.mkdir(mode=0o700)
    try:
        started, cpu = time.monotonic(), time.process_time()
        baseline_selection = {
            target: _baselines(
                research,
                thresholds if target == "tail" else dict.fromkeys(plan.inner_years, {}),
                target,
            )
            for target in TARGETS
        }
        selections = {}
        for variant in variants:
            experiment = Experiment(
                dataset_sha256=plan.dataset_sha256,
                scope=variant.scope,
                horizon=plan.horizon,
                candidate_id="experiment-ii",
                candidate_config_sha256=plan_sha,
                use_peer_factor=variant.factor,
                seed=plan.seed,
            )
            inner = defaultdict(list)
            for year in plan.inner_years:
                for batch, _ in prepare_tuning_batches(dataset, experiment, year):
                    inner[batch.unit].append(batch)
            for target in TARGETS:
                for unit, batches in inner.items():
                    features = batches[0].feature_order
                    if variant.compact:
                        features = tuple(
                            n for n in features if n in plan.compact_features or n == FACTOR
                        )
                    folds = tuple(
                        _fold(
                            batch,
                            features,
                            target,
                            thresholds[batch.evaluation_year] if target == "tail" else {},
                            research.train_mask,
                        )
                        for batch in batches
                    )
                    parameters, boundaries, loss = select(folds, target, plan)
                    selections[(variant.name, target, unit)] = (
                        features,
                        parameters,
                        boundaries,
                        loss,
                    )
        tuning_seconds = time.monotonic() - started
        _write(
            output / "selections.json",
            {
                "/".join(key): {
                    "features": v[0],
                    "parameters": v[1].model_dump(),
                    "confidence": v[2],
                    "oof_losses": v[3],
                }
                for key, v in selections.items()
            },
        )
        summaries = {}
        models = {}
        fitting_seconds = 0.0
        for variant in variants:
            experiment = Experiment(
                dataset_sha256=plan.dataset_sha256,
                scope=variant.scope,
                horizon=plan.horizon,
                candidate_id="experiment-ii",
                candidate_config_sha256=plan_sha,
                use_peer_factor=variant.factor,
                seed=plan.seed,
            )
            slices = [prepare_batches(dataset, experiment, year) for year in years]
            for target in TARGETS:
                records = {}
                limits = thresholds[cutoff] if target == "tail" else {}
                for unit_index, batches in enumerate(zip(*slices, strict=True)):
                    first = batches[0]
                    if any(b.train != first.train for b in batches):
                        raise ValueError("validation_train_changed")
                    features, parameters, confidence, _ = selections[
                        (variant.name, target, first.unit)
                    ]
                    combined = Batch(
                        first.unit,
                        cutoff,
                        first.feature_order,
                        first.train,
                        tuple(r for b in batches for r in b.predict),
                    )
                    fold = _fold(combined, features, target, limits, research.validation_mask)
                    mark = time.perf_counter()
                    model = _fit(fold, parameters, plan, target)
                    fitting_seconds += time.perf_counter() - mark
                    filename = f"{variant.name}-{target}-{unit_index}.txt"
                    path = output / filename
                    model.save_model(str(path))
                    values = _predict(model, fold.inputs, plan, target)
                    for key, value in zip(fold.keys, values, strict=True):
                        records[key] = (float(value), confidence)
                    model_bytes = path.read_bytes()
                    models[filename] = {"sha256": _digest(model_bytes), "bytes": len(model_bytes)}
                ledger_path = output / f"{variant.name}-{target}.jsonl"
                with ledger_path.open("w", encoding="utf-8") as ledger:
                    for (series, origin), (predicted, confidence) in records.items():
                        ledger.write(
                            json.dumps([series, origin.isoformat(), predicted, confidence]) + "\n"
                        )
                summaries[f"{target}/{variant.name}"] = _report(
                    records, research, target, limits, baseline_selection[target][1]
                ) | {"ledger_sha256": _digest(ledger_path.read_bytes())}
        result = {
            "dataset_sha256": plan.dataset_sha256,
            "plan_sha256": plan_sha,
            "policy_id": dataset.manifest.policy_id,
            "mode": "EXPLORATORY_RETROSPECTIVE",
            "holdout_read": False,
            "point_in_time_eligible": False,
            "versions": {
                "python": platform.python_version(),
                **{lib: version(lib) for lib in ("lightgbm", "numpy", "scipy", "narwhals")},
            },
            "threads": plan.threads,
            "wall_seconds": time.monotonic() - started,
            "cpu_seconds": time.process_time() - cpu,
            "tuning_seconds": tuning_seconds,
            "final_fit_seconds": fitting_seconds,
            "peak_rss_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
            "tail_thresholds": thresholds[cutoff],
            "baseline_selection": baseline_selection,
            "models": models,
            "variants": summaries,
        }
        _write(output / "report.json", result)
    except BaseException:
        shutil.rmtree(output)
        raise
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--plan", type=Path, required=True)
    options = parser.parse_args()
    report = run(options.root, options.output, options.plan)
    print(
        json.dumps(
            {key: value for key, value in report.items() if key not in {"variants", "models"}},
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
