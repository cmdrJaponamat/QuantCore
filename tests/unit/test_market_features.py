"""Causal features for heterogeneous price semantics and revision timing."""

from datetime import UTC, datetime, timedelta
from math import isclose, log

import pytest

from quantcore.core.bars import MarketBar
from quantcore.core.enums import DataQualityStatus
from quantcore.research.features import FeatureConfig, FeatureEngine, compute_features
from quantcore.research.models import PriceObservation, PriceSeries, SampleStatus, SeriesSpec

START = datetime(2024, 1, 1, tzinfo=UTC)
DAY = timedelta(days=1)


def point(index, price, **changes):
    fields = dict(
        observed_at=START + index * DAY,
        available_at=START + index * DAY,
        price=str(price) if price is not None else None,
        provenance_id=f"synthetic-{index}",
        usage_policy_id="synthetic-policy",
    )
    return PriceObservation(**(fields | changes))


def series(prices, *, semantics="REFERENCE", points=None, scale=1):
    metric = (
        "reference_rate"
        if semantics == "REFERENCE"
        else "close"
        if semantics == "TRADE"
        else "offer_price"
    )
    spec = SeriesSpec(
        series_id=f"synthetic-{semantics}",
        market_class="fx"
        if semantics == "REFERENCE"
        else "crypto"
        if semantics == "TRADE"
        else "wow",
        market_id="synthetic",
        market_segment_id="synthetic",
        instrument_id=f"synthetic-{semantics}",
        source_id="synthetic",
        price_semantics=semantics,
        price_metric=metric,
        price_unit="base",
        quote_currency="USD",
        timeframe="1d",
        calendar_id="synthetic-daily",
        max_age=2 * DAY,
    )
    return PriceSeries(
        spec=spec,
        observations=tuple(points)
        if points is not None
        else tuple(
            point(i, value * scale if value is not None else None) for i, value in enumerate(prices)
        ),
    )


def cutoffs(count):
    return tuple(START + i * DAY for i in range(count))


def config():
    return FeatureConfig(window=2, rsi_window=2, regime_window=2)


def test_known_returns_momentum_rsi_and_scale_invariance():
    low = compute_features(series([100, 110, 121, 133.1]), cutoffs(4), config())
    high = compute_features(series([100, 110, 121, 133.1], scale=1000), cutoffs(4), config())
    assert isclose(low[1].values["return_relative_1"], 0.1)
    assert isclose(low[1].values["return_log_1"], log(1.1))
    assert isclose(low[2].values["momentum"], 0.21)
    assert low[2].values["rsi"] == 100
    for left, right in zip(low, high, strict=True):
        for name in (
            "return_relative_1",
            "return_log_1",
            "sma_ratio",
            "momentum",
            "rsi",
            "price_zscore",
        ):
            if left.values[name] is not None:
                assert isclose(left.values[name], right.values[name], rel_tol=1e-10)


def test_missing_revision_and_future_data_are_causal():
    original = point(0, 100)
    late = point(0, 105, available_at=START + 3 * DAY, revision=2, provenance_id="late")
    source = series([], points=(original, point(1, None), point(2, 110), late))
    rows = compute_features(source, cutoffs(4), config())
    assert rows[0].status == SampleStatus.OBSERVED
    assert rows[0].values["return_relative_1"] is None
    assert rows[1].status == SampleStatus.MISSING_PRICE
    assert rows[1].values["coverage"] == 0.5
    assert rows[2].values["return_relative_1"] is None
    assert rows[3].status == SampleStatus.REPEATED
    assert rows[3].values["return_relative_1"] is None
    assert rows[0].provenance_id == "synthetic-0"


def test_future_price_and_later_revision_cannot_change_prior_features():
    base = series([100, 101, 102, 103])
    revised = series(
        [],
        points=base.observations[:3]
        + (
            point(3, 900),
            point(1, 999, available_at=START + 4 * DAY, revision=2, provenance_id="late"),
        ),
    )
    baseline = compute_features(base, cutoffs(3), config())
    changed = compute_features(revised, cutoffs(3), config())
    assert baseline == changed
    assert changed[-1].values["momentum"] is not None


def test_expired_data_are_unavailable_even_for_earlier_cutoff():
    source = series([], points=(point(0, 100, expires_at=START + DAY),))
    result = compute_features(source, (START,), config(), as_of=START + 2 * DAY)
    assert result[0].status == SampleStatus.EXPIRED
    assert result[0].values["return_relative_1"] is None
    with pytest.raises(ValueError, match="cutoffs_must_be_aware_and_increasing"):
        compute_features(source, (START + 3 * DAY,), config(), as_of=START + 2 * DAY)


def test_batch_and_incremental_match_with_shock_and_quality():
    source = series([100, 101, 102, 103, 104, 150, None, 152])
    source = source.model_copy(
        update={
            "observations": source.observations[:-1]
            + (source.observations[-1].model_copy(update={"quality": DataQualityStatus.SUSPECT}),)
        }
    )
    times = cutoffs(8)
    batch = compute_features(source, times, config())
    engine = FeatureEngine(source, config())
    incremental = tuple(engine.advance(time) for time in times)
    assert batch == incremental
    assert batch[5].values["shock_candidate"] == 1
    assert batch[6].status == SampleStatus.MISSING_PRICE
    assert batch[7].status == SampleStatus.QUALITY_REJECTED
    assert batch[7].values["return_log_1"] is None
    assert batch[7].values["liquidity_ratio"] is None
    with pytest.raises(ValueError, match="cutoffs_must_be_aware_and_increasing"):
        engine.advance(times[-1])


@pytest.mark.parametrize("semantics", ["REFERENCE", "TRADE", "OFFER"])
def test_series_semantics_are_kept_separate(semantics):
    result = compute_features(series([10, 11, 12], semantics=semantics), cutoffs(3), config())
    assert result[-1].series_id == f"synthetic-{semantics}"
    assert result[-1].values["liquidity_ratio"] is None
    assert result[-1].values["return_relative_1"] is not None


def test_closed_crypto_bar_uses_source_availability_and_volume():
    bar = MarketBar(
        source_id="synthetic",
        market_segment_id="synthetic",
        instrument_id="synthetic-TRADE",
        timeframe="1d",
        open_time=START,
        close_time=START + DAY,
        open="100",
        high="115",
        low="95",
        close="110",
        quote_currency="USD",
        volume="12",
        volume_unit="base",
        price_semantics="TRADE_BASED",
        price_metric="executed_trade_price",
        is_closed=True,
        received_at=START + DAY,
        available_at=START + 2 * DAY,
        provenance={
            "source_id": "synthetic",
            "source_market_id": "synthetic",
            "source_market_namespace": "synthetic",
            "source_market_mapping_id": "mapping",
            "provenance_id": "bar",
            "source_type": "SYNTHETIC",
            "endpoint": "synthetic",
            "response_id": "bar",
            "requested_at": START + DAY,
            "received_at": START + DAY,
            "usage_policy_id": "synthetic-policy",
            "normalizer_version": "test",
            "domain_schema_version": "test",
        },
    )
    spec = series([], semantics="TRADE").spec.model_copy(
        update={
            "price_semantics": "TRADE_BASED",
            "price_metric": "executed_trade_price",
            "liquidity_metric": "traded_volume",
            "liquidity_unit": "base",
        }
    )
    data = PriceSeries.from_bars(spec, (bar,))
    rows = compute_features(data, cutoffs(3), config())
    assert rows[1].status == SampleStatus.UNAVAILABLE
    assert rows[2].status == SampleStatus.OBSERVED
    assert rows[2].values["liquidity_ratio"] is None  # one bar cannot fill the window
