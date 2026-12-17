"""Synthetic statistical patterns, independent holdout and typed market semantics."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from math import exp, sin
from random import Random

import pytest
from pydantic import ValidationError

from quantcore.core.bars import MarketBar
from quantcore.core.enums import DataQualityStatus, PriceDomain
from quantcore.research.analysis import analyze
from quantcore.research.models import (
    ComparisonScope,
    InferenceStatus,
    PriceObservation,
    PriceSeries,
    ResearchPlan,
    ResearchReport,
    ReturnKind,
    SampleStatus,
    Seasonality,
    SeriesSpec,
    ShockStatus,
)

START = datetime(2024, 1, 1, tzinfo=UTC)
DAY = timedelta(days=1)


def day(index):
    return START + index * DAY


def spec(series_id="primary", **overrides):
    options = {
        "series_id": series_id,
        "market_class": "fx",
        "market_id": "reference",
        "market_segment_id": "daily",
        "instrument_id": series_id,
        "source_id": "synthetic",
        "price_semantics": "REFERENCE",
        "price_metric": "reference_rate",
        "quote_currency": "USD",
        "price_unit": "base_unit",
        "timeframe": "1d",
        "calendar_id": "synthetic-daily",
        "max_age": DAY,
    }
    return SeriesSpec(**(options | overrides))


def point(index, price, **overrides):
    options = {
        "observed_at": day(index),
        "available_at": day(index),
        "price": str(price) if price is not None else None,
        "provenance_id": f"synthetic-{index}",
        "usage_policy_id": "synthetic-policy",
    }
    return PriceObservation(**(options | overrides))


def series(values, series_id="primary", **overrides):
    return PriceSeries(
        spec=spec(series_id, **overrides),
        observations=tuple(point(index, price) for index, price in enumerate(values)),
    )


def plan(size, **overrides):
    options = {
        "cutoffs": tuple(day(i) for i in range(size)),
        "holdout_start": day(size),
        "as_of": day(size),
    }
    return ResearchPlan(**(options | overrides))


def trajectory(changes, anchor=100.0):
    prices = [anchor]
    for change in changes:
        prices.append(prices[-1] * exp(change))
    return prices


def test_trend_and_exact_decimal_changes():
    values = (Decimal("1000000000000.0000000001"), Decimal("1000000000000.0000000003"))
    report = analyze((series(values),), plan(2, return_kind=ReturnKind.ABSOLUTE))
    result = report.instruments[0]
    assert result.returns == (None, 2e-10)
    assert result.level_slope_per_slot == 2e-10
    assert result.distribution.count == 1
    assert result.distribution.std_dev is None
    assert ResearchReport.model_validate_json(report.model_dump_json()) == report
    trending = analyze((series(range(100, 140)),), plan(40)).instruments[0]
    assert trending.level_slope_per_slot == pytest.approx(1.0)
    assert trending.distribution.p05 > 0


@pytest.mark.parametrize("kind", [ReturnKind.RELATIVE, ReturnKind.LOG])
def test_relative_changes_are_scale_invariant_and_signed_domain_is_explicit(kind):
    x = series([2, 4, 3], "small")
    y = series([20_000, 40_000, 30_000], "large")
    result = analyze((x, y), plan(3, return_kind=kind))
    assert result.instruments[0].returns == pytest.approx(result.instruments[1].returns)
    values = series([2, 0, -1, 4], price_domain=PriceDomain.SIGNED)
    report = analyze((values,), plan(4, return_kind=kind)).instruments[0]
    assert report.undefined_returns == 3
    assert report.distribution.count == 0
    absolute = analyze((values,), plan(4, return_kind=ReturnKind.ABSOLUTE)).instruments[0]
    assert absolute.returns == (None, -2.0, -1.0, 5.0)


def test_random_walk_and_mean_reversion():
    random = Random(87)
    walk = [100.0]
    reverting = [100.0]
    for _ in range(500):
        walk.append(walk[-1] + random.gauss(0, 1))
        reverting.append(100 + 0.35 * (reverting[-1] - 100) + random.gauss(0, 1))
    outcome = analyze(
        (series(walk, "walk"), series(reverting, "reverting")),
        plan(len(walk), return_kind=ReturnKind.ABSOLUTE),
    )
    reversion, walk_report = outcome.instruments
    assert abs(walk_report.autocorrelation[0].correlation) < 0.15
    assert abs(walk_report.level_vs_next_change.correlation) < 0.2
    assert reversion.level_vs_next_change.correlation < -0.5
    assert reversion.autocorrelation[0].correlation < -0.2


def test_seasonality_and_volatility_clustering_are_separate_diagnostics():
    changes = [0.02 if day(i).weekday() == 0 else -0.005 for i in range(1, 81)]
    outcome = analyze((series(trajectory(changes)),), plan(81)).instruments[0]
    buckets = {bucket.bucket: bucket.returns for bucket in outcome.seasonality}
    assert buckets[0].mean == pytest.approx(0.02)
    assert buckets[1].mean == pytest.approx(-0.005)
    assert outcome.autocorrelation[-1].lag == 5

    clustered = [(-1) ** i * (0.001 if i // 20 % 2 == 0 else 0.03) for i in range(120)]
    result = analyze((series(trajectory(clustered)),), plan(121)).instruments[0]
    assert result.volatility_clustering[0].correlation > 0.8
    assert result.rolling_volatility[40] > 15 * result.rolling_volatility[20]


def test_hourly_seasonality_uses_local_session_time_across_dst():
    instants = (
        datetime(2024, 3, 10, 6, tzinfo=UTC),
        datetime(2024, 3, 10, 7, tzinfo=UTC),
        datetime(2024, 3, 10, 8, tzinfo=UTC),
    )
    points = tuple(
        point(i, 100 + i, observed_at=when, available_at=when) for i, when in enumerate(instants)
    )
    sample = PriceSeries(
        spec=spec(session_timezone="America/New_York", timeframe="1h"),
        observations=points,
    )
    config = plan(
        3,
        cutoffs=instants,
        as_of=instants[-1],
        holdout_start=instants[-1] + DAY,
        seasonality=Seasonality.HOUR,
    )
    result = analyze((sample,), config).instruments[0]
    assert [bucket.bucket for bucket in result.seasonality] == [3, 4]


def test_shock_detection_uses_only_trailing_baseline_and_censors_holdout_recovery():
    values = [100 + 0.2 * sin(index) for index in range(22)] + [80, 90, 100.5, 101]
    data = series(values)
    config = plan(len(values), shock_window=8, shock_z=8)
    report = analyze((data,), config).instruments[0]
    shock = report.shocks[0]
    assert shock.detected_at == day(22)
    assert shock.z_score < -8
    assert shock.status == ShockStatus.RECOVERED
    assert shock.recovered_at == day(24)
    withheld = (
        analyze((data,), config.model_copy(update={"holdout_start": day(24)}))
        .instruments[0]
        .shocks[0]
    )
    assert withheld.z_score == shock.z_score
    assert withheld.status == ShockStatus.CENSORED
    assert withheld.recovered_at is None
    assert withheld.evaluated_through == day(23)
    limited = analyze((data,), config.model_copy(update={"recovery_steps": 1}))
    assert limited.instruments[0].shocks[0].status == ShockStatus.NOT_RECOVERED


def test_pair_comparisons_and_common_currency_factor():
    random = Random(819)
    usd = [random.gauss(0, 0.023) for _ in range(160)]
    values_x = [u + random.gauss(0, 0.006) for u in usd]
    values_y = [-u + random.gauss(0, 0.006) for u in usd]
    separate = [random.gauss(0, 0.01) for _ in usd]
    x = series(trajectory(values_x), "x")
    y = series(trajectory(values_y), "y")
    z = series(trajectory(separate), "z", market_class="crypto", market_id="venue")
    factor = series(trajectory(usd), "usd")
    config = plan(len(usd) + 1, seed=91)
    result = analyze((y, z, x), config, factor=factor)
    assert result == analyze((x, y, z), config, factor=factor)
    assert result.hypothesis_count == 6
    xy, xz, _ = result.pairs
    assert xy.scope == ComparisonScope.SAME_MARKET
    assert xy.correlation.coefficient < -0.85
    assert xy.correlation.inference == InferenceStatus.ESTIMATED
    assert xy.correlation.confidence_interval[1] < -0.8
    assert xy.correlation.adjusted_p_value == pytest.approx(xy.correlation.p_value * 6)
    assert xy.correlation.significant
    assert abs(xy.partial_correlation.coefficient) < 0.2
    assert not xy.partial_correlation.significant
    assert xz.scope == ComparisonScope.CROSS_CLASS
    assert abs(xz.correlation.coefficient) < 0.2
    assert not xz.correlation.significant
    assert {summary.market_class for summary in result.classes} == {"crypto", "fx"}


def test_gapped_or_short_series_never_report_fabricated_inference():
    data = [100 + i + sin(i) for i in range(80)]
    with_gap = data.copy()
    with_gap[40] = None
    result = analyze((series(data, "x"), series(with_gap, "y")), plan(80))
    estimate = result.pairs[0].correlation
    assert estimate.pairs == 77
    assert estimate.inference == InferenceStatus.GAPPED
    assert estimate.p_value is None
    short = analyze((series(data[:12], "x"), series(data[:12], "y")), plan(12))
    assert short.pairs[0].correlation.inference == InferenceStatus.TOO_FEW_BLOCKS
    flat = analyze((series([100] * 80, "x"), series(data, "y")), plan(80))
    assert flat.pairs[0].correlation.inference == InferenceStatus.UNDEFINED


def test_point_in_time_revision_gaps_and_holdout():
    points = [point(i, 100 + i, revision=1) for i in range(7) if i != 3]
    revision = point(2, 160, revision=2, available_at=day(4))
    late = point(4, 800, revision=2, available_at=day(7))
    config = plan(8, holdout_start=day(6))
    original = analyze((PriceSeries(spec=spec(), observations=tuple(points)),), config)
    changed = analyze(
        (
            PriceSeries(
                spec=spec(),
                observations=(*points, revision, late, point(7, 100_000)),
            ),
        ),
        config,
    )
    assert original == changed
    samples = changed.instruments[0].samples
    assert len(samples) == 6
    assert samples[2].observation.price == 102
    assert samples[3].status == SampleStatus.REPEATED
    assert changed.instruments[0].returns[4] is None
    assert changed.instruments[0].returns[5] == pytest.approx(0.00956945101615)


def test_visible_revision_and_expiration_do_not_restore_old_value():
    points = (
        point(0, 100),
        point(1, 101, revision=1),
        point(1, 115, revision=2, expires_at=day(3)),
        point(2, 116, quality=DataQualityStatus.INCOMPLETE),
    )
    data = PriceSeries(spec=spec(), observations=points)
    current = analyze((data,), plan(3, as_of=day(2))).instruments[0]
    assert current.samples[1].observation.price == 115
    assert current.samples[2].status == SampleStatus.QUALITY_REJECTED
    expired = analyze((data,), plan(3)).instruments[0]
    assert expired.samples[1].status == SampleStatus.EXPIRED
    assert expired.samples[1].observation is None
    assert expired.distribution.count == 0


def test_availability_liquidity_and_mixed_units():
    data = PriceSeries(
        spec=spec(liquidity_metric="listed_quantity", liquidity_unit="units", minimum_liquidity=5),
        observations=(
            point(0, 100, available_at=day(1), liquidity=10),
            point(2, 101, liquidity=3),
            point(3, 102, liquidity=7),
        ),
    )
    other = series([90, 91, 92, 93], "other", quote_currency="EUR")
    outcome = analyze((data, other), plan(4, return_kind=ReturnKind.ABSOLUTE))
    samples = outcome.instruments[1].samples
    assert [sample.status for sample in samples] == [
        SampleStatus.UNAVAILABLE,
        SampleStatus.OBSERVED,
        SampleStatus.LIQUIDITY_REJECTED,
        SampleStatus.OBSERVED,
    ]
    assert outcome.pairs[0].correlation.inference == InferenceStatus.INCOMPATIBLE_UNIT
    assert outcome.classes[0].instrument_weighted_mean is None


def test_duplicate_is_idempotent_but_conflicting_version_is_rejected():
    one = point(1, 101)
    replay = one.model_copy(update={"available_at": day(2), "provenance_id": "replayed"})
    data = PriceSeries(spec=spec(), observations=(point(0, 100), one, replay))
    assert analyze((data,), plan(3)).instruments[0].samples[1].observation == one
    with pytest.raises(ValueError, match="conflicting_observation_revision"):
        analyze((PriceSeries(spec=spec(), observations=(one, point(1, 500))),), plan(3))


def test_validates_time_and_contract_rejects_mixed_marketbar_series():
    with pytest.raises(ValidationError, match="availability_precedes_observation"):
        point(2, 100, available_at=day(1))
    with pytest.raises(ValidationError, match="cutoffs_must_be_strictly_increasing"):
        plan(2, cutoffs=(day(1), day(0)))
    bar = MarketBar(
        source_id="synthetic",
        market_segment_id="daily",
        instrument_id="primary",
        timeframe="1d",
        open_time=day(0),
        close_time=day(1),
        open="100",
        high="115",
        low="95",
        close="110",
        quote_currency="USD",
        volume="12",
        volume_unit="base_unit",
        price_semantics="TRADE_BASED",
        price_metric="executed_trade_price",
        is_closed=True,
        received_at=day(1),
        available_at=day(2),
        provenance={
            "source_id": "synthetic",
            "source_market_id": "local",
            "source_market_namespace": "local",
            "source_market_mapping_id": "mapping",
            "provenance_id": "test-bar",
            "source_type": "SYNTHETIC",
            "endpoint": "synthetic",
            "response_id": "test",
            "requested_at": day(1),
            "received_at": day(1),
            "usage_policy_id": "synthetic-policy",
            "normalizer_version": "test",
            "domain_schema_version": "test",
        },
    )
    with pytest.raises(ValueError, match="incompatible_bar_series"):
        PriceSeries.from_bars(spec(), (bar,))
    matching = spec(
        price_semantics="TRADE_BASED",
        price_metric="executed_trade_price",
        liquidity_metric="traded_volume",
        liquidity_unit="base_unit",
    )
    converted = PriceSeries.from_bars(matching, (bar,))
    result = analyze((converted,), plan(3)).instruments[0]
    assert result.samples[1].status == SampleStatus.UNAVAILABLE
    assert result.samples[2].observation.provenance_id == "test-bar"
    assert result.samples[2].observation.liquidity == 12
