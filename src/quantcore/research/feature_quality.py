"""TASK-031 registry, slice identity, masks and train-only normalization audit."""

from datetime import datetime
from hashlib import sha256
from math import isfinite
from statistics import mean, stdev
from typing import Literal

from pydantic import Field, model_validator

from quantcore.core.models import DomainModel, Id, Instant
from quantcore.research.features import FeatureConfig, FeatureRow
from quantcore.research.models import SampleStatus, SeriesSpec

FEATURE_GROUPS = {
    "return_relative_1": "return",
    "return_log_1": "return",
    "sma_ratio": "level",
    "price_zscore": "level",
    "momentum": "momentum",
    "rsi": "momentum",
    "return_mean": "window",
    "return_std": "window",
    "return_median": "window",
    "return_min": "window",
    "return_max": "window",
    "volatility": "volatility",
    "regime_vol_ratio": "regime",
    "shock_zscore": "shock",
    "shock_candidate": "shock",
    "weekday_sin": "seasonality",
    "weekday_cos": "seasonality",
    "hour_sin": "seasonality",
    "hour_cos": "seasonality",
    "coverage": "quality",
    "missing_count": "quality",
    "age_seconds": "quality",
    "quality_known": "quality",
    "liquidity_ratio": "liquidity",
}
Mode = Literal["RETROSPECTIVE_EXPERIMENT"]


class FeatureDefinition(DomainModel):
    name: Id
    group: Id
    formula_version: Id
    config_id: Id
    nullable: bool = True
    requires_liquidity: bool = False


def registry(config: FeatureConfig) -> tuple[FeatureDefinition, ...]:
    return tuple(
        FeatureDefinition(
            name=name,
            group=group,
            formula_version=config.definition_version,
            config_id=config.definition_id,
            requires_liquidity=name == "liquidity_ratio",
        )
        for name, group in sorted(FEATURE_GROUPS.items())
    )


class FeatureSlice(DomainModel):
    slice_id: Id
    mode: Mode
    source_snapshot_sha256: Id
    series_id: Id
    definition_id: Id
    cutoff: Instant
    provenance_id: Id | None
    usage_policy_id: Id | None
    missing_mask: dict[Id, bool]


def identify_slice(
    row: FeatureRow,
    spec: SeriesSpec,
    *,
    source_snapshot_sha256: str,
    mode: Mode,
) -> FeatureSlice:
    if row.series_id != spec.series_id or set(row.values) != set(FEATURE_GROUPS):
        raise ValueError("feature_registry_mismatch")
    if len(source_snapshot_sha256) != 64 or any(
        c not in "0123456789abcdef" for c in source_snapshot_sha256
    ):
        raise ValueError("invalid_source_snapshot_sha256")
    payload = "|".join(
        (
            spec.model_dump_json(),
            row.cutoff.isoformat(),
            row.definition_id,
            source_snapshot_sha256,
            mode,
            row.provenance_id or "",
        )
    )
    return FeatureSlice(
        slice_id=sha256(payload.encode()).hexdigest(),
        mode=mode,
        source_snapshot_sha256=source_snapshot_sha256,
        series_id=row.series_id,
        definition_id=row.definition_id,
        cutoff=row.cutoff,
        provenance_id=row.provenance_id,
        usage_policy_id=row.usage_policy_id,
        missing_mask={name: value is None for name, value in row.values.items()},
    )


class FeatureQuality(DomainModel):
    feature: Id
    applicable: bool
    train_non_missing: int = Field(ge=0)
    train_missing: int = Field(ge=0)
    validation_non_missing: int = Field(ge=0)
    validation_missing: int = Field(ge=0)
    train_mean: float | None = None
    train_std: float | None = None


class FeatureAudit(DomainModel):
    series_id: Id
    definition_id: Id
    source_snapshot_sha256: Id
    mode: Mode
    train_end: Instant
    holdout_start: Instant
    rows_train: int
    rows_validation: int
    observed_train: int
    observed_validation: int
    features: tuple[FeatureQuality, ...]
    horizon_eligible: dict[int, tuple[int, int]]

    @model_validator(mode="after")
    def check_split(self):
        if self.train_end >= self.holdout_start:
            raise ValueError("invalid_research_split")
        return self


def _horizon_count(rows: tuple[FeatureRow, ...], horizon: int) -> int:
    return sum(
        all(row.status == SampleStatus.OBSERVED for row in rows[index : index + horizon + 1])
        for index in range(max(0, len(rows) - horizon))
    )


def audit_features(
    rows: tuple[FeatureRow, ...],
    spec: SeriesSpec,
    config: FeatureConfig,
    *,
    source_snapshot_sha256: str,
    mode: Mode,
    train_end: datetime,
    holdout_start: datetime,
    horizons: tuple[int, ...] = (1, 5, 20),
) -> FeatureAudit:
    if (
        not rows
        or train_end >= holdout_start
        or any(row.cutoff >= holdout_start for row in rows)
        or any(a.cutoff >= b.cutoff for a, b in zip(rows, rows[1:]))
        or not horizons
        or any(h <= 0 for h in horizons)
    ):
        raise ValueError("invalid_feature_research_split")
    if any(row.definition_id != config.definition_id for row in rows):
        raise ValueError("feature_definition_changed")
    for row in rows:
        identify_slice(row, spec, source_snapshot_sha256=source_snapshot_sha256, mode=mode)
    train = tuple(row for row in rows if row.cutoff < train_end)
    validation = tuple(row for row in rows if train_end <= row.cutoff < holdout_start)
    qualities = []
    for definition in registry(config):
        name = definition.name
        values = [row.values[name] for row in train if row.values[name] is not None]
        if any(not isfinite(value) for value in values):
            raise ValueError("non_finite_feature")
        validation_count = sum(row.values[name] is not None for row in validation)
        qualities.append(
            FeatureQuality(
                feature=name,
                applicable=not definition.requires_liquidity or spec.liquidity_metric is not None,
                train_non_missing=len(values),
                train_missing=len(train) - len(values),
                validation_non_missing=validation_count,
                validation_missing=len(validation) - validation_count,
                train_mean=mean(values) if values else None,
                train_std=stdev(values) if len(values) >= 2 else None,
            )
        )
    return FeatureAudit(
        series_id=spec.series_id,
        definition_id=config.definition_id,
        source_snapshot_sha256=source_snapshot_sha256,
        mode=mode,
        train_end=train_end,
        holdout_start=holdout_start,
        rows_train=len(train),
        rows_validation=len(validation),
        observed_train=sum(row.status == SampleStatus.OBSERVED for row in train),
        observed_validation=sum(row.status == SampleStatus.OBSERVED for row in validation),
        features=tuple(qualities),
        horizon_eligible={
            h: (_horizon_count(train, h), _horizon_count(validation, h)) for h in horizons
        },
    )


def normalize(value: float | None, quality: FeatureQuality) -> float | None:
    """Apply frozen train moments; zero variance and missing values stay missing."""
    if value is None or quality.train_mean is None or not quality.train_std:
        return None
    return (value - quality.train_mean) / quality.train_std
