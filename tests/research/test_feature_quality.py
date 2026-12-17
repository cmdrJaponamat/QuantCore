"""TASK-031 slice lineage, split quality and leakage checks on synthetic prices."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from quantcore.research.feature_quality import (
    audit_features,
    identify_slice,
    normalize,
    registry,
)
from quantcore.research.features import FeatureConfig, compute_features
from quantcore.research.models import PriceObservation, PriceSeries, SeriesSpec

START = datetime(2020, 1, 1, 12, tzinfo=UTC)
DAY = timedelta(days=1)
SHA = "a" * 64


def series(prices: tuple[str | None, ...]) -> PriceSeries:
    spec = SeriesSpec(
        series_id="synthetic:EUR/USD",
        market_class="fx",
        market_id="synthetic",
        market_segment_id="synthetic-reference",
        instrument_id="synthetic:EUR/USD",
        source_id="synthetic",
        price_semantics="REFERENCE",
        price_metric="reference_rate",
        price_unit="EUR",
        quote_currency="USD",
        timeframe="1d",
        calendar_id="daily-test",
        max_age=timedelta(days=2),
    )
    return PriceSeries(
        spec=spec,
        observations=tuple(
            PriceObservation(
                observed_at=START + index * DAY,
                available_at=START + index * DAY + timedelta(hours=1),
                price=Decimal(value) if value is not None else None,
                provenance_id=f"synthetic:{index}",
                usage_policy_id="synthetic-policy",
            )
            for index, value in enumerate(prices)
        ),
    )


def rows(prices):
    source = series(prices)
    config = FeatureConfig(window=2, rsi_window=2, regime_window=2)
    cutoffs = tuple(START + i * DAY + timedelta(hours=2) for i in range(len(prices)))
    return source, config, compute_features(source, cutoffs, config, as_of=cutoffs[-1])


def test_registry_and_snapshot_lineage_change_with_source_version():
    source, config, result = rows(("1", "2", None, "4", "5"))
    assert set(result[0].values) == {item.name for item in registry(config)}
    first = identify_slice(
        result[2], source.spec, source_snapshot_sha256=SHA, mode="RETROSPECTIVE_EXPERIMENT"
    )
    changed = identify_slice(
        result[2], source.spec, source_snapshot_sha256="b" * 64, mode="RETROSPECTIVE_EXPERIMENT"
    )
    assert first.slice_id != changed.slice_id
    assert first.missing_mask["return_log_1"] is True
    assert first.provenance_id == "synthetic:2"


def test_audit_uses_train_only_and_keeps_missing_values():
    source, config, result = rows(("1", "2", None, "4", "5", "6", "7", "8"))
    split = START + 5 * DAY
    holdout = START + 8 * DAY
    audit = audit_features(
        result,
        source.spec,
        config,
        source_snapshot_sha256=SHA,
        mode="RETROSPECTIVE_EXPERIMENT",
        train_end=split,
        holdout_start=holdout,
        horizons=(1, 5),
    )
    assert audit.rows_train == 5
    assert audit.rows_validation == 3
    assert audit.horizon_eligible[1][0] < audit.rows_train - 1
    log_quality = next(item for item in audit.features if item.feature == "return_log_1")
    assert log_quality.train_missing > 0
    assert normalize(None, log_quality) is None
    changed = list(result)
    changed[-1] = changed[-1].model_copy(
        update={"values": {**changed[-1].values, "return_log_1": 1_000_000.0}}
    )
    other = audit_features(
        tuple(changed),
        source.spec,
        config,
        source_snapshot_sha256=SHA,
        mode="RETROSPECTIVE_EXPERIMENT",
        train_end=split,
        holdout_start=holdout,
    )
    assert (
        next(item for item in other.features if item.feature == "return_log_1").train_mean
        == log_quality.train_mean
    )


def test_holdout_and_definition_change_fail_closed():
    source, config, result = rows(("1", "2", "3", "4"))
    kwargs = dict(
        source_snapshot_sha256=SHA,
        mode="RETROSPECTIVE_EXPERIMENT",
        train_end=START + 2 * DAY,
        holdout_start=START + 3 * DAY,
    )
    with pytest.raises(ValueError, match="invalid_feature_research_split"):
        audit_features(result, source.spec, config, **kwargs)
    with pytest.raises(ValueError, match="feature_definition_changed"):
        audit_features(
            result[:3],
            source.spec,
            FeatureConfig(window=3, rsi_window=2, regime_window=2),
            **kwargs,
        )
