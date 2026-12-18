"""Pre-holdout calendar and conservative version availability."""

from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from runpy import run_path

import pytest

from quantcore.core.enums import DataPermission
from quantcore.research.analysis import analyze
from quantcore.research.features import FeatureConfig, compute_features
from quantcore.research.models import PriceObservation, PriceSeries, SeriesSpec
from quantcore.storage.base import StoragePolicyError
from quantcore.storage.policy import StoragePermission, authorize

protocol = run_path(
    str(Path(__file__).resolve().parents[2] / "scripts/archive/research_task051.py")
)
decision_calendar = protocol["decision_calendar"]
research_plan = protocol["research_plan"]
verified_availability = protocol["verified_availability"]
HOLDOUT = protocol["HOLDOUT"]
POLICY = protocol["POLICY"]


def test_version_is_available_only_after_last_modified_local_day():
    actual = verified_availability(date(2012, 3, 5), "Mon, 12 Mar 2012 20:18:14 GMT", 20_000, 0)
    assert actual == datetime(2012, 3, 13, 4, tzinfo=UTC)
    with pytest.raises(ValueError, match="unproven_page_version"):
        verified_availability(date(2012, 3, 5), "Mon, 08 Nov 2010 21:19:36 GMT", 1, 0)
    with pytest.raises(ValueError, match="source_budget_exceeded"):
        verified_availability(
            date(2012, 3, 5), "Mon, 12 Mar 2012 20:18:14 GMT", 1, 10 * 1024 * 1024
        )


def test_final_holdout_cannot_enter_study_or_features():
    cutoffs = decision_calendar()
    assert len(cutoffs) == 12
    assert all(time < HOLDOUT for time in cutoffs)
    plan = research_plan(cutoffs, datetime(2026, 12, 17, tzinfo=UTC))
    with pytest.raises(ValueError, match="final_holdout_is_excluded"):
        research_plan(cutoffs + (HOLDOUT,), plan.as_of)
    spec = SeriesSpec(
        series_id="synthetic",
        market_class="fx",
        market_id="synthetic",
        market_segment_id="synthetic",
        instrument_id="synthetic",
        source_id="synthetic",
        price_semantics="REFERENCE",
        price_metric="reference_rate",
        price_unit="EUR",
        quote_currency="USD",
        timeframe="1d",
        calendar_id="weekly",
        max_age=timedelta(days=15),
    )
    points = tuple(
        PriceObservation(
            observed_at=time - timedelta(days=4),
            available_at=time - timedelta(days=1),
            price=str(100 + index),
            provenance_id=f"synthetic-{index}",
            usage_policy_id="synthetic",
        )
        for index, time in enumerate(cutoffs)
    )
    future = PriceObservation(
        observed_at=datetime(2024, 3, 8, tzinfo=UTC),
        available_at=datetime(2024, 3, 12, tzinfo=UTC),
        price="9999",
        provenance_id="holdout",
        usage_policy_id="synthetic",
    )
    baseline = PriceSeries(spec=spec, observations=points)
    with_holdout = PriceSeries(spec=spec, observations=points + (future,))
    assert analyze((baseline,), plan).instruments == analyze((with_holdout,), plan).instruments
    assert compute_features(
        baseline, cutoffs, FeatureConfig(), as_of=plan.as_of
    ) == compute_features(with_holdout, cutoffs, FeatureConfig(), as_of=plan.as_of)


def test_unknown_derivative_permission_blocks_research():
    now = datetime(2026, 12, 17, tzinfo=UTC)
    with pytest.raises(StoragePolicyError):
        authorize(
            POLICY.model_copy(update={"derived_data_allowed": DataPermission.UNKNOWN}),
            (StoragePermission.STATISTICAL, StoragePermission.DERIVED),
            received_at=now,
            now=now,
        )
