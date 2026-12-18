"""Bounded train-only model selection and reversible CPU inference artifacts."""

from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from statistics import median
from time import perf_counter
from typing import Annotated, Literal, Self

import lightgbm as lgb
import numpy as np
from pydantic import Field, StringConstraints, model_validator

from quantcore.core.models import DomainModel
from quantcore.research.baselines import FIRST_FOLD, HOLDOUT_START, VALIDATION_START
from quantcore.research.validation import (
    Batch,
    Dataset,
    Experiment,
    Input,
    Prediction,
    Scope,
    prepare_batches,
    prepare_tuning_batches,
)


class Parameters(DomainModel):
    num_leaves: int = Field(strict=True, ge=2, le=31)
    min_data_in_leaf: int = Field(strict=True, ge=2, le=500)
    learning_rate: float = Field(gt=0, le=0.2)
    rounds: int = Field(strict=True, ge=1, le=200)


class Primary(DomainModel):
    horizon: Literal[1]
    scope: Scope
    use_peer_factor: bool


class Plan(DomainModel):
    version: Literal["task036-1"]
    dataset_sha256: Annotated[str, StringConstraints(pattern=r"^[a-f0-9]{64}$")]
    tuning_years: tuple[int, ...] = Field(min_length=1, max_length=5)
    seed: int = Field(ge=0, le=2**31 - 1)
    threads: int = Field(ge=1, le=4)
    primary: Primary
    grid: tuple[Parameters, ...] = Field(min_length=1, max_length=4)

    @model_validator(mode="after")
    def check_grid(self) -> Self:
        if (
            self.tuning_years != tuple(sorted(set(self.tuning_years)))
            or any(not FIRST_FOLD <= year < VALIDATION_START.year for year in self.tuning_years)
            or len({p.model_dump_json() for p in self.grid}) != len(self.grid)
        ):
            raise ValueError("invalid_tuning_plan")
        return self

    @property
    def digest(self) -> str:
        return sha256(self.model_dump_json().encode()).hexdigest()


def feature_matrix(rows: tuple[Input, ...]) -> np.ndarray:
    return np.asarray(
        [[np.nan if value is None else value for value in row.features] for row in rows],
        dtype=np.float64,
    )


@dataclass(frozen=True)
class Fit:
    model: lgb.Booster
    seconds: float


def _fit(batch: Batch, parameters: Parameters, plan: Plan) -> Fit:
    started = perf_counter()
    train = lgb.Dataset(
        feature_matrix(tuple(row.inputs for row in batch.train)),
        label=[row.target for row in batch.train],
        weight=[row.inputs.weight for row in batch.train],
        feature_name=list(batch.feature_order),
    )
    model = fit_booster(
        train, parameters, objective="regression_l1", threads=plan.threads, seed=plan.seed
    )
    return Fit(model, perf_counter() - started)


def fit_booster(
    train: lgb.Dataset,
    parameters: Parameters,
    *,
    objective: Literal["regression_l1", "binary"],
    threads: int,
    seed: int,
) -> lgb.Booster:
    """Common bounded deterministic training settings for research experiments."""
    return lgb.train(
        {
            **parameters.model_dump(exclude={"rounds"}),
            "objective": objective,
            "device_type": "cpu",
            "deterministic": True,
            "force_col_wise": True,
            "num_threads": threads,
            "seed": seed,
            "data_random_seed": seed,
            "verbosity": -1,
        },
        train,
        num_boost_round=parameters.rounds,
    )


def _mae(actual: tuple[float, ...], predicted: np.ndarray) -> float:
    return float(np.mean(np.abs(np.asarray(actual) - predicted)))


def tune(dataset: Dataset, experiment: Experiment, plan: Plan) -> tuple[dict, float]:
    """Choose one grid member per unit from expanding folds ending in 2019."""
    results = {}
    elapsed = 0.0
    for year in plan.tuning_years:
        for batch, targets in prepare_tuning_batches(dataset, experiment, year):
            inputs = feature_matrix(batch.predict)
            trials = results.setdefault(batch.unit, [[] for _ in plan.grid])
            for parameters, trial in zip(plan.grid, trials, strict=True):
                fit = _fit(batch, parameters, plan)
                elapsed += fit.seconds
                predictions = fit.model.predict(inputs, num_threads=plan.threads)
                trial.append(
                    {
                        "year": year,
                        "fit_rows": len(batch.train),
                        "score_rows": len(targets),
                        "mae": _mae(targets, predictions),
                    }
                )
    return {
        unit: {
            "selected": min(
                range(len(trials)), key=lambda i: np.mean([r["mae"] for r in trials[i]])
            ),
            "trials": trials,
        }
        for unit, trials in results.items()
    }, elapsed


def _timings(model: lgb.Booster, matrix: np.ndarray, threads: int) -> dict:
    sizes = (1, min(256, len(matrix)))
    result = {}
    for key, size in zip(("single", "batch"), sizes, strict=True):
        sample = matrix[:size]
        model.predict(sample, num_threads=threads)
        timings = []
        for _ in range(25):
            start = perf_counter()
            model.predict(sample, num_threads=threads)
            timings.append(perf_counter() - start)
        seconds = median(timings)
        result[key] = {"rows": size, "median_seconds": seconds, "rows_per_second": size / seconds}
    return result


def final_fit(
    dataset: Dataset, experiment: Experiment, plan: Plan, choices: dict, output: Path
) -> tuple[tuple[Prediction, ...], dict]:
    """Refit once on the frozen train slice and predict untouched validation."""
    folds = [
        {batch.unit: batch for batch in prepare_batches(dataset, experiment, year)}
        for year in range(VALIDATION_START.year, HOLDOUT_START.year)
    ]
    predictions = []
    summaries = {}
    for index, (unit, first) in enumerate(folds[0].items()):
        if any(fold[unit].train != first.train for fold in folds):
            raise ValueError("validation_train_changed")
        selected = choices[unit]["selected"]
        params = plan.grid[selected]
        fit = _fit(first, params, plan)
        filename = f"model-{index}.txt"
        model_path = output / filename
        fit.model.save_model(str(model_path))
        content = model_path.read_bytes()
        restored = lgb.Booster(model_file=str(model_path))
        inputs = tuple(row for fold in folds for row in fold[unit].predict)
        matrix = feature_matrix(inputs)
        values = fit.model.predict(matrix, num_threads=plan.threads)
        if not np.array_equal(values, restored.predict(matrix, num_threads=plan.threads)):
            raise ValueError("model_roundtrip_mismatch")
        predictions.extend(
            Prediction(
                experiment_id=experiment.experiment_id,
                instrument=row.instrument,
                origin=row.origin,
                value=float(value),
            )
            for row, value in zip(inputs, values, strict=True)
        )
        training_prediction = fit.model.predict(
            feature_matrix(tuple(row.inputs for row in first.train)), num_threads=plan.threads
        )
        tuning_mae = float(np.mean([r["mae"] for r in choices[unit]["trials"][selected]]))
        summaries[unit] = {
            "artifact": filename,
            "bytes": len(content),
            "sha256": sha256(content).hexdigest(),
            "features": first.feature_order,
            "parameters": params.model_dump(),
            "training_rows": len(first.train),
            "training_mae": _mae(tuple(row.target for row in first.train), training_prediction),
            "inner_oof_mae": tuning_mae,
            "fit_seconds": fit.seconds,
            "trees": fit.model.num_trees(),
            "importance_gain": dict(
                zip(
                    first.feature_order,
                    fit.model.feature_importance(importance_type="gain").tolist(),
                    strict=True,
                )
            ),
            "inference": _timings(restored, matrix, plan.threads),
            "transforms": [
                dataset.transforms[
                    i, experiment.horizon, VALIDATION_START.year, experiment.scope
                ].model_dump(mode="json")
                for i in sorted({row.inputs.instrument for row in first.train})
            ],
        }
    return tuple(predictions), summaries
