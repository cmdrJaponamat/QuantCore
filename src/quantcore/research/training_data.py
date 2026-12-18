"""Retrospective-only supervised ECB examples and fold-scoped transforms."""

from collections import defaultdict
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from statistics import mean, stdev
from typing import Literal, Self

from pydantic import Field, FiniteFloat, model_validator

from quantcore.core.models import DomainModel, Id
from quantcore.research.baselines import (
    FIRST_FOLD,
    HOLDOUT_START,
    HORIZONS,
    TRAIN_START,
    VALIDATION_START,
    forecasts,
)
from quantcore.research.feature_quality import FEATURE_GROUPS, identify_slice
from quantcore.research.features import FeatureConfig, compute_features
from quantcore.research.models import PriceObservation, PriceSeries, SampleStatus, SeriesSpec

MODE = "RETROSPECTIVE_EXPERIMENT"
VERSION = "task032-1"
FACTOR = "peer_eur_log_return_1"
DAY = timedelta(days=1)


class DatasetConfig(DomainModel):
    features: FeatureConfig = FeatureConfig(window=20, rsi_window=14, regime_window=20)
    selected: tuple[Id, ...] = (
        "return_log_1",
        "sma_ratio",
        "price_zscore",
        "momentum",
        "rsi",
        "volatility",
        "regime_vol_ratio",
        "shock_zscore",
        "weekday_sin",
        "weekday_cos",
        "coverage",
        "missing_count",
    )

    @model_validator(mode="after")
    def check_selection(self) -> Self:
        if (
            not self.selected
            or len(set(self.selected)) != len(self.selected)
            or not set(self.selected) <= FEATURE_GROUPS.keys()
        ):
            raise ValueError("invalid_feature_selection")
        return self


class Example(DomainModel):
    instrument: Id
    origin: date
    target_date: date
    horizon: int
    split: Literal["train", "validation"]
    feature_slice_id: Id
    values: dict[str, FiniteFloat | None]
    target_log_return: FiniteFloat
    baseline_eligible: bool
    matched_weight: FiniteFloat = Field(default=0, ge=0, le=1)

    @model_validator(mode="after")
    def check_target(self) -> Self:
        if (
            not TRAIN_START <= self.origin < self.target_date < HOLDOUT_START
            or self.origin.year != self.target_date.year
            or self.horizon not in HORIZONS
            or (self.split == "train") != (self.origin < VALIDATION_START)
        ):
            raise ValueError("invalid_target_window")
        return self


class Scale(DomainModel):
    count: int
    mean: FiniteFloat | None
    std_dev: FiniteFloat | None

    def apply(self, value: float | None) -> float | None:
        if value is None or self.mean is None or not self.std_dev:
            return None
        return (value - self.mean) / self.std_dev


class Transform(DomainModel):
    instrument: Id
    horizon: int
    evaluation_year: int
    scope: Literal["individual", "pooled"]
    fit_rows: int
    last_target_date: date
    scales: dict[str, Scale]


def _projection(day: date) -> datetime:
    return datetime.combine(day, time(23), UTC)


def _spec(currency: str) -> SeriesSpec:
    return SeriesSpec(
        series_id=f"ecb-retro:EUR/{currency}",
        market_class="fx",
        market_id="ecb",
        market_segment_id="fx:ecb:reference",
        instrument_id=f"fx:ecb:reference:EUR/{currency}",
        source_id="ecb:exr",
        price_semantics="REFERENCE",
        price_metric="reference_rate",
        price_unit="EUR",
        quote_currency=currency,
        timeframe="1d",
        aggregation_method="ecb-exr-daily",
        calendar_id="ecb-reported-weekdays-v1",
        max_age=2 * DAY,
    )


def build_examples(
    panel: dict[str, dict[date, Decimal | None]],
    config: DatasetConfig,
    *,
    source_sha256: str,
    policy_id: str,
) -> tuple[Example, ...]:
    """Build instrument-local features and a separately named, causal peer diagnostic."""
    if len(panel) < 2:
        raise ValueError("requires_peer_panel")
    days = tuple(sorted(next(iter(panel.values()))))
    if not days or days[0] < TRAIN_START or days[-1] >= HOLDOUT_START:
        raise ValueError("invalid_preholdout_calendar")
    calendar = set(days)
    if any(values.keys() != calendar for values in panel.values()):
        raise ValueError("inconsistent_publication_calendar")
    cutoffs = tuple(_projection(day) for day in days)
    all_features = {}
    specs = {}
    for currency, series in sorted(panel.items()):
        spec = specs[currency] = _spec(currency)
        points = tuple(
            PriceObservation(
                observed_at=datetime.combine(day, time(12), UTC),
                available_at=cutoff,
                price=series[day],
                provenance_id=f"ecb-retro:{source_sha256}:{currency}:{day}",
                usage_policy_id=policy_id,
            )
            for day, cutoff in zip(days, cutoffs, strict=True)
        )
        all_features[currency] = compute_features(
            PriceSeries(spec=spec, observations=points),
            cutoffs,
            config.features,
            as_of=cutoffs[-1],
        )
    groups: dict[tuple[int, date], list[Example]] = defaultdict(list)
    for currency, rows in all_features.items():
        prices = tuple(panel[currency][day] for day in days)
        logs = tuple(float(value.ln()) if value is not None else None for value in prices)
        baseline_origins = {
            horizon: {point.origin for point in forecasts(days, prices, horizon)}
            for horizon in HORIZONS
        }
        for i, row in enumerate(rows):
            if row.status != SampleStatus.OBSERVED:
                continue
            origin = days[i]
            horizon_set = tuple(
                horizon
                for horizon in HORIZONS
                if i + horizon < len(days)
                and days[i + horizon].year == origin.year
                and all(value is not None for value in logs[i + 1 : i + horizon + 1])
            )
            if not horizon_set:
                continue
            feature_slice = identify_slice(
                row, specs[currency], source_snapshot_sha256=source_sha256, mode=MODE
            )
            peers = [
                r[i].values["return_log_1"] for key, r in all_features.items() if key != currency
            ]
            values = {key: row.values[key] for key in config.selected}
            values[FACTOR] = mean(v for v in peers if v is not None) if None not in peers else None
            for horizon in horizon_set:
                old, new = logs[i], logs[i + horizon]
                assert old is not None and new is not None
                groups[horizon, origin].append(
                    Example(
                        instrument=specs[currency].instrument_id,
                        origin=origin,
                        target_date=days[i + horizon],
                        horizon=horizon,
                        split="train" if origin < VALIDATION_START else "validation",
                        feature_slice_id=feature_slice.slice_id,
                        values=values,
                        target_log_return=new - old,
                        baseline_eligible=origin in baseline_origins[horizon],
                    )
                )
    return tuple(
        row.model_copy(update={"matched_weight": 1 / len(panel) if len(group) == len(panel) else 0})
        for _, group in sorted(groups.items())
        for row in group
    )


def _fit(train: list[Example]) -> dict[str, Scale]:
    scales = {}
    for key in train[0].values:
        valid = [row.values[key] for row in train if row.values[key] is not None]
        scales[key] = Scale(
            count=len(valid),
            mean=mean(valid) if valid else None,
            std_dev=stdev(valid) if len(valid) > 1 else None,
        )
    return scales


def fit_transforms(examples: tuple[Example, ...]) -> tuple[Transform, ...]:
    """Expand within train, then freeze the final train transform for validation."""
    groups: dict[tuple[str, int], list[Example]] = defaultdict(list)
    for row in examples:
        groups[row.instrument, row.horizon].append(row)
    result = []
    for (instrument, horizon), rows in sorted(groups.items()):
        for year in range(FIRST_FOLD, HOLDOUT_START.year):
            fit_before = min(date(year, 1, 1), VALIDATION_START)
            eligible = [row for row in rows if row.target_date < fit_before]
            for scope, train in (
                ("individual", eligible),
                ("pooled", [row for row in eligible if row.matched_weight > 0]),
            ):
                if not train:
                    continue
                result.append(
                    Transform(
                        instrument=instrument,
                        horizon=horizon,
                        evaluation_year=year,
                        scope=scope,
                        fit_rows=len(train),
                        last_target_date=max(row.target_date for row in train),
                        scales=_fit(train),
                    )
                )
    return tuple(result)
