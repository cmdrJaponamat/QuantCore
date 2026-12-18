"""Regression checks for selective forecasts and time-aligned research scoring."""

import importlib
from datetime import date, timedelta
from pathlib import Path

import pytest

from quantcore.research.training_data import Example

np = pytest.importorskip("numpy")
metrics = importlib.import_module("quantcore.research.experiment_metrics")


def test_rank_metrics_handle_ties_and_all_negative():
    tied = metrics.probability_metrics(np.array([1, 0, 0, 0]), np.full(4, 0.25), 10)
    assert tied["roc_auc"] == 0.5
    assert tied["pr_auc"] == 0.25
    assert tied["ece"] == 0.0
    perfect = metrics.probability_metrics(np.array([1, 0]), np.array([1.0, 0.0]), 10)
    assert perfect["roc_auc"] == 1
    assert perfect["pr_auc"] == 1
    assert perfect["reliability"][-1]["count"] == 1
    negative = metrics.probability_metrics(np.zeros(4), np.full(4, 0.25), 10)
    assert negative["roc_auc"] is None
    assert negative["pr_auc"] is None


def test_confidence_ties_abstain_and_full_coverage_predicts():
    scores = np.full(10, 0.5)
    half, full = metrics.confidence_thresholds(scores, (0.5, 1.0))
    assert not (abs(scores - 0.5) > half).any()
    assert (abs(scores - 0.5) > full).all()


def test_bootstrap_retains_zero_signal_days_and_resamples_the_ratio():
    calendar = tuple(date(2020, 1, 1) + timedelta(days=i) for i in range(120))
    totals = {
        day: np.array([2.0, 4.0, 8]) if i % 3 == 0 else np.zeros(3)
        for i, day in enumerate(calendar)
    }
    options = {"block": 20, "draws": 1000, "family": 96, "seed": 36}
    assert metrics.ratio_intervals(totals, calendar, **options) == [(0.25, 0.25), (0.5, 0.5)]
    del totals[calendar[2]]
    assert metrics.ratio_intervals(totals, calendar, **options) == [None, None]


def test_baseline_reads_only_completed_targets(monkeypatch):
    pytest.importorskip("lightgbm")
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2]))
    experiment = importlib.import_module("scripts.archive.train_ecb_experiment_ii")

    def example(day, value):
        return Example(
            instrument="ecb:example",
            origin=date(2020, 1, day),
            target_date=date(2020, 1, day + 1),
            horizon=1,
            split="validation",
            feature_slice_id="example",
            values={},
            target_log_return=value,
            baseline_eligible=True,
        )

    initial, next_row, forecast = example(1, -0.5), example(2, 0.1), example(3, 5)
    rows = (initial, next_row, forecast)
    inputs = (next_row, forecast)
    magnitude = experiment.baseline_forecasts(rows, inputs, "magnitude", {}, 20)
    assert magnitude["ecb:example", next_row.origin]["history"] == 0.5
    assert magnitude["ecb:example", forecast.origin]["history"] == 0.3
    tail = experiment.baseline_forecasts(rows, inputs, "tail", {"ecb:example": 0.5}, 20)
    assert tail["ecb:example", next_row.origin]["history"] == pytest.approx(1 / 3)
    assert tail["ecb:example", forecast.origin]["history"] == 0.25
