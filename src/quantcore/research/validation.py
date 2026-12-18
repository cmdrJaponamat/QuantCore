"""Verified retrospective fold inputs and evaluator for the First ML MVP."""

import json
from collections import defaultdict
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date
from hashlib import sha256
from pathlib import Path
from statistics import mean
from typing import Annotated, Literal

from pydantic import Field, FiniteFloat, StringConstraints

from quantcore.core.models import DomainModel, Id
from quantcore.research.baselines import (
    FIRST_FOLD,
    HOLDOUT_START,
    HORIZONS,
    TRAIN_START,
    VALIDATION_START,
    Forecast,
    Method,
    Metrics,
    block_interval,
    score,
    synchronized_errors,
)
from quantcore.research.training_data import (
    FACTOR,
    MODE,
    VERSION,
    DatasetConfig,
    Example,
    Transform,
    fit_transforms,
)

PROTOCOL = "task033-1"
POLICY = "ecb-own-exr-retrospective-20261217-v1"
INSTRUMENTS = tuple(
    f"fx:ecb:reference:EUR/{currency}"
    for currency in ("AUD", "CAD", "CHF", "GBP", "JPY", "NZD", "SEK", "USD")
)
ARTIFACTS = ("train.jsonl", "validation.jsonl", "transforms.jsonl")
type Digest = Annotated[str, StringConstraints(pattern=r"^[a-f0-9]{64}$")]
type Scope = Literal["individual", "pooled"]
type Key = tuple[str, date]


def _digest(payload: object) -> str:
    return sha256(
        json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    ).hexdigest()


class Artifact(DomainModel):
    sha256: Digest
    bytes: int = Field(strict=True, gt=0, le=64 * 1024**2)


class DatasetManifest(DomainModel):
    version: Literal["task032-1"]
    mode: Literal["RETROSPECTIVE_EXPERIMENT"]
    point_in_time_eligible: Literal[False]
    source_snapshot_sha256: Digest
    dataset_sha256: Digest
    policy_id: Literal["ecb-own-exr-retrospective-20261217-v1"]
    attribution: Literal["Source: ECB statistics"]
    instruments: tuple[Id, ...]
    train_start: date
    validation_start: date
    holdout_start_excluded: date
    evaluation_years: tuple[int, ...]
    horizons_publications: tuple[int, ...]
    target: Literal["forward_log_return_same_calendar_year_complete_window"]
    decision_clock: Literal["simulated_same_date_23:00Z"]
    feature_definition_id: Digest
    feature_order: tuple[Id, ...]
    config: DatasetConfig
    counts: dict[str, dict[str, dict[int, int]]]
    transforms: int
    artifacts: dict[str, Artifact]


class Experiment(DomainModel):
    dataset_sha256: Digest
    scope: Scope
    horizon: Literal[1, 5, 20]
    candidate_id: Id
    candidate_config_sha256: Digest
    use_peer_factor: bool = True
    seed: int = 35

    @property
    def experiment_id(self) -> str:
        return _digest({"protocol": PROTOCOL, **self.model_dump(mode="json")})


class Prediction(DomainModel):
    experiment_id: Digest
    instrument: Id
    origin: date
    value: FiniteFloat


@dataclass(frozen=True)
class Dataset:
    manifest: DatasetManifest
    train: tuple[Example, ...]
    validation: tuple[Example, ...]
    transforms: Mapping[tuple[str, int, int, str], Transform]


@dataclass(frozen=True)
class Input:
    instrument: str
    origin: date
    features: tuple[float | None, ...]
    weight: float


@dataclass(frozen=True)
class TrainingInput:
    inputs: Input
    target: float


@dataclass(frozen=True)
class Batch:
    unit: str
    evaluation_year: int
    feature_order: tuple[str, ...]
    train: tuple[TrainingInput, ...]
    predict: tuple[Input, ...]


def _verified_rows[T: DomainModel](
    root: Path, name: str, artifact: Artifact, row_type: type[T]
) -> tuple[T, ...]:
    with (root / name).open("rb") as stream:
        body = stream.read(artifact.bytes + 1)
    if len(body) != artifact.bytes or sha256(body).hexdigest() != artifact.sha256:
        raise ValueError(f"artifact_checksum_mismatch:{name}")
    return tuple(row_type.model_validate_json(line) for line in body.splitlines())


def _check_examples(rows: tuple[Example, ...], split: str, feature_order: tuple[str, ...]) -> None:
    seen: set[tuple[int, date, str]] = set()
    groups: dict[tuple[int, date], list[Example]] = defaultdict(list)
    for row in rows:
        key = row.horizon, row.origin, row.instrument
        if (
            key in seen
            or row.split != split
            or row.instrument not in INSTRUMENTS
            or tuple(row.values) != feature_order
            or (row.origin < VALIDATION_START) != (split == "train")
        ):
            raise ValueError("invalid_dataset_partition")
        seen.add(key)
        groups[row.horizon, row.origin].append(row)
    for group in groups.values():
        complete = len(group) == len(INSTRUMENTS)
        if any(row.matched_weight != (1 / len(INSTRUMENTS) if complete else 0) for row in group):
            raise ValueError("invalid_date_weights")
        if len({row.target_date for row in group}) != 1:
            raise ValueError("inconsistent_publication_horizon")


def load_dataset(root: Path, *, expected_sha256: str) -> Dataset:
    """Open only the four named task032 artifacts and verify their lineage."""
    with (root / "manifest.json").open("rb") as stream:
        raw = json.loads(stream.read(64 * 1024 + 1))
    manifest = DatasetManifest.model_validate(raw)
    # task032 hashes counts with integer horizon keys before encoding JSON.
    del raw["dataset_sha256"]
    raw["counts"] = manifest.counts
    if (
        expected_sha256 != manifest.dataset_sha256
        or _digest(raw) != expected_sha256
        or manifest.version != VERSION
        or manifest.mode != MODE
        or manifest.policy_id != POLICY
        or set(manifest.artifacts) != set(ARTIFACTS)
        or tuple(sorted(INSTRUMENTS))
        != tuple(f"fx:ecb:reference:EUR/{currency}" for currency in manifest.instruments)
        or manifest.feature_order != (*manifest.config.selected, FACTOR)
        or manifest.feature_definition_id != manifest.config.features.definition_id
        or (manifest.train_start, manifest.validation_start, manifest.holdout_start_excluded)
        != (TRAIN_START, VALIDATION_START, HOLDOUT_START)
        or manifest.horizons_publications != HORIZONS
        or manifest.evaluation_years != tuple(range(FIRST_FOLD, HOLDOUT_START.year))
    ):
        raise ValueError("dataset_manifest_mismatch")
    train = _verified_rows(root, "train.jsonl", manifest.artifacts["train.jsonl"], Example)
    validation = _verified_rows(
        root, "validation.jsonl", manifest.artifacts["validation.jsonl"], Example
    )
    _check_examples(train, "train", manifest.feature_order)
    _check_examples(validation, "validation", manifest.feature_order)
    transforms = _verified_rows(
        root, "transforms.jsonl", manifest.artifacts["transforms.jsonl"], Transform
    )
    # Recompute from train alone, including every validation transform.
    if transforms != fit_transforms(train) or len(transforms) != manifest.transforms:
        raise ValueError("transform_training_lineage_mismatch")
    return Dataset(
        manifest,
        train,
        validation,
        {(t.instrument, t.horizon, t.evaluation_year, t.scope): t for t in transforms},
    )


def _input(
    dataset: Dataset, row: Example, year: int, scope: Scope, names: tuple[str, ...]
) -> Input:
    transform = dataset.transforms[row.instrument, row.horizon, year, scope]
    return Input(
        row.instrument,
        row.origin,
        tuple(transform.scales[key].apply(row.values[key]) for key in names),
        row.matched_weight if scope == "pooled" else 1.0,
    )


def _expected(dataset: Dataset, experiment: Experiment, year: int) -> tuple[Example, ...]:
    return tuple(
        row
        for row in dataset.validation
        if row.horizon == experiment.horizon
        and row.origin.year == year
        and row.baseline_eligible
        and row.matched_weight > 0
    )


def prepare_batches(dataset: Dataset, experiment: Experiment, year: int) -> tuple[Batch, ...]:
    """Freeze train before validation; inference inputs carry no targets."""
    if experiment.dataset_sha256 != dataset.manifest.dataset_sha256 or year not in range(
        VALIDATION_START.year, HOLDOUT_START.year
    ):
        raise ValueError("unexpected_experiment_or_fold")
    return _prepare_batches(dataset, experiment, year, _expected(dataset, experiment, year))


def prepare_tuning_batches(
    dataset: Dataset, experiment: Experiment, year: int
) -> tuple[tuple[Batch, tuple[float, ...]], ...]:
    """Evaluate parameter candidates exclusively inside train."""
    if experiment.dataset_sha256 != dataset.manifest.dataset_sha256 or not (
        FIRST_FOLD <= year < VALIDATION_START.year
    ):
        raise ValueError("unexpected_tuning_fold")
    rows = tuple(
        row
        for row in dataset.train
        if row.horizon == experiment.horizon
        and row.origin.year == year
        and row.baseline_eligible
        and row.matched_weight > 0
    )
    labels = {(row.instrument, row.origin): row.target_log_return for row in rows}
    return tuple(
        (batch, tuple(labels[row.instrument, row.origin] for row in batch.predict))
        for batch in _prepare_batches(dataset, experiment, year, rows)
    )


def _prepare_batches(
    dataset: Dataset, experiment: Experiment, year: int, predict: tuple[Example, ...]
) -> tuple[Batch, ...]:
    names = tuple(
        name
        for name in dataset.manifest.feature_order
        if experiment.use_peer_factor or name != FACTOR
    )
    boundary = min(date(year, 1, 1), VALIDATION_START)
    train = tuple(
        row
        for row in dataset.train
        if row.horizon == experiment.horizon
        and row.target_date < boundary
        and (experiment.scope == "individual" or row.matched_weight > 0)
    )
    units = INSTRUMENTS if experiment.scope == "individual" else ("pooled",)
    result = []
    for unit in units:
        fit = tuple(
            TrainingInput(
                _input(dataset, row, year, experiment.scope, names), row.target_log_return
            )
            for row in train
            if unit == "pooled" or row.instrument == unit
        )
        inputs = tuple(
            _input(dataset, row, year, experiment.scope, names)
            for row in predict
            if unit == "pooled" or row.instrument == unit
        )
        if not fit or not inputs:
            raise ValueError("empty_fold_training_or_validation")
        result.append(Batch(unit, year, names, fit, inputs))
    return tuple(result)


@dataclass(frozen=True)
class Evaluation:
    experiment_id: str
    mode: str
    point_in_time_eligible: bool
    matched_dates: int
    coverage: dict[str, float]
    baseline: Metrics
    candidate: Metrics
    by_instrument: dict[str, tuple[Metrics, Metrics]]
    by_year: dict[int, tuple[Metrics, Metrics]]
    paired_mae_interval: tuple[float, float] | None
    relative_mae_reduction: float | None
    primary_gate_passed: bool


def _macro(groups: list[list[Forecast]], method: Method) -> Metrics:
    items = [score(group, method) for group in groups]
    balanced = [item.balanced_accuracy for item in items if item.balanced_accuracy is not None]
    return Metrics(
        sum(x.count for x in items),
        mean(x.mae for x in items),
        mean(x.rmse for x in items),
        mean(x.directional_accuracy for x in items),
        mean(balanced) if balanced else None,
    )


def evaluate(
    dataset: Dataset, experiment: Experiment, predictions: tuple[Prediction, ...]
) -> Evaluation:
    """Compare the candidate and Zero on the same synchronized publication dates."""
    if experiment.dataset_sha256 != dataset.manifest.dataset_sha256:
        raise ValueError("unexpected_experiment_or_fold")
    years = range(VALIDATION_START.year, HOLDOUT_START.year)
    expected = {
        (row.instrument, row.origin): row
        for year in years
        for row in _expected(dataset, experiment, year)
    }
    received: dict[Key, float] = {}
    identity = experiment.experiment_id
    for prediction in predictions:
        key = prediction.instrument, prediction.origin
        if prediction.experiment_id != identity or key not in expected or key in received:
            raise ValueError("unexpected_or_duplicate_prediction")
        received[key] = prediction.value
    expected_by_date: dict[date, set[str]] = defaultdict(set)
    for instrument, day in expected:
        expected_by_date[day].add(instrument)
    matched = {
        day
        for day, instruments in expected_by_date.items()
        if instruments == set(INSTRUMENTS) and all((i, day) in received for i in instruments)
    }
    if not matched or any(not any(day.year == year for day in matched) for year in years):
        raise ValueError("incomplete_validation_folds")
    groups: dict[str, list[Forecast]] = defaultdict(list)
    for (instrument, day), row in sorted(expected.items()):
        if day in matched:
            groups[instrument].append(
                Forecast(
                    day,
                    row.target_date,
                    row.target_log_return,
                    {Method.ZERO: 0.0, Method.HISTORICAL: received[instrument, day]},
                )
            )
    coverage = {
        instrument: len(groups[instrument]) / sum(key[0] == instrument for key in expected)
        for instrument in INSTRUMENTS
    }
    # Reuse TASK-035 scoring. The second Forecast slot holds the supplied candidate.
    zero, contender = Method.ZERO, Method.HISTORICAL
    baseline, candidate = (_macro(list(groups.values()), method) for method in (zero, contender))
    by_instrument = {
        key: (score(rows, zero), score(rows, contender)) for key, rows in groups.items()
    }
    by_year = {}
    for year in years:
        subsets = [[row for row in rows if row.origin.year == year] for rows in groups.values()]
        by_year[year] = (_macro(subsets, zero), _macro(subsets, contender))
    calendar = tuple(
        sorted({day for row in dataset.validation for day in (row.origin, row.target_date)})
    )
    interval = block_interval(
        synchronized_errors(groups, contender),
        calendar,
        block=max(20, experiment.horizon),
        family=1 if experiment.horizon == 1 else 3,
    )
    reduction = 1 - candidate.mae / baseline.mae if baseline.mae else None
    return Evaluation(
        identity,
        MODE,
        False,
        len(matched),
        coverage,
        baseline,
        candidate,
        by_instrument,
        by_year,
        interval,
        reduction,
        primary_gate_passed=(
            experiment.horizon == 1
            and reduction is not None
            and reduction >= 0.02
            and interval is not None
            and interval[1] < 0
            and candidate.rmse <= baseline.rmse
            and min(coverage.values()) >= 0.95
            and sum(c.mae < b.mae for b, c in by_instrument.values()) >= 5
            and all(c.mae <= b.mae * 1.05 for b, c in by_year.values())
        ),
    )
