"""Causality, matched comparisons and physical holdout exclusion."""

import csv
import importlib
import json
from datetime import date, timedelta
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
from statistics import mean

import pytest

from quantcore.research.baselines import (
    Forecast,
    Method,
    block_interval,
    forecasts,
    score,
    synchronized_errors,
)

DAY = timedelta(days=1)


@pytest.fixture
def dates():
    first = date(2019, 10, 1)
    return tuple(first + DAY * i for i in range(430))


@pytest.mark.parametrize("horizon", [1, 5, 20])
def test_forecast_does_not_read_future_and_purges_every_fold(dates, horizon):
    cutoff = date(2020, 6, 1)
    original = tuple(Decimal(100 + i % 23) for i in range(len(dates)))
    changed = tuple(value if day <= cutoff else value * 7 for day, value in zip(dates, original))
    before = {row.origin: row for row in forecasts(dates, original, horizon)}
    after = {row.origin: row for row in forecasts(dates, changed, horizon)}
    assert cutoff in before and cutoff in after
    assert before[cutoff].predictions == after[cutoff].predictions
    assert before[cutoff].actual != after[cutoff].actual
    assert all(row.origin.year == row.target.year for row in before.values())
    assert all((row.target - row.origin) == horizon * DAY for row in before.values())
    assert mean(row.predictions[Method.ZERO] for row in before.values()) == 0


def test_gap_excludes_target_and_resets_rolling_history(dates):
    prices = [Decimal(100 + i % 11) for i in range(len(dates))]
    gap = len(dates) // 2
    prices[gap] = None
    outcome = forecasts(dates, tuple(prices), 5)
    assert not any(row.origin <= dates[gap] <= row.target for row in outcome)
    first_after = min(row.origin for row in outcome if row.origin > dates[gap])
    assert first_after >= dates[gap + 25]


def test_constant_series_and_single_class_balanced_accuracy(dates):
    rows = forecasts(dates, (Decimal("1.2345"),) * len(dates), 5)
    for method in Method:
        result = score(rows, method)
        assert result.mae == result.rmse == 0
        assert result.directional_accuracy == 1
        assert result.balanced_accuracy is None


def test_holdout_rejected_by_core(dates):
    with pytest.raises(ValueError, match="invalid_preholdout_series"):
        forecasts((*dates, date(2023, 1, 1)), (Decimal(10),) * (len(dates) + 1), 1)


def test_paired_uncertainty_uses_dates_and_is_reproducible():
    dates = tuple(date(2021, 1, 1) + i * DAY for i in range(150))
    a = [Forecast(day, day + DAY, 1, {Method.MOMENTUM: 0.8}) for day in dates]
    b = [Forecast(day, day + DAY, 2, {Method.MOMENTUM: 1.5}) for day in dates[1:]]
    errors = synchronized_errors({"a": a, "b": b}, Method.MOMENTUM)
    assert len(errors) == len(dates) - 1
    assert list(errors.values()) == pytest.approx([-1.15] * (len(dates) - 1))
    first = block_interval(errors, dates, block=20)
    assert first == block_interval(errors, dates, block=20)
    assert first == pytest.approx((-1.15, -1.15))
    assert block_interval(errors, dates, block=40) is None


def test_reader_opens_only_hash_verified_preholdout_files(tmp_path, monkeypatch):
    # The CLI runner is executed as a module from the repository root.
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2]))
    runner = importlib.import_module("scripts.evaluate_ecb_baselines")
    years = {}
    for year in range(2010, 2023):
        path = tmp_path / f"ecb-exr-{year}.csv"
        with path.open("w", newline="") as stream:
            writer = csv.writer(stream)
            writer.writerow(
                (
                    "KEY",
                    "FREQ",
                    "CURRENCY",
                    "CURRENCY_DENOM",
                    "EXR_TYPE",
                    "EXR_SUFFIX",
                    "TIME_PERIOD",
                    "OBS_VALUE",
                    "OBS_STATUS",
                    "SOURCE_AGENCY",
                )
            )
            for currency in runner.CURRENCIES:
                writer.writerow(
                    (
                        f"EXR.D.{currency}.EUR.SP00.A",
                        "D",
                        currency,
                        "EUR",
                        "SP00",
                        "A",
                        f"{year}-01-04",
                        "1.25",
                        "A",
                        "4F0",
                    )
                )
        years[str(year)] = {
            "url": runner.URL,
            "params": {"startPeriod": f"{year}-01-01", "endPeriod": f"{year}-12-31"},
            "sha256": sha256(path.read_bytes()).hexdigest(),
        }
    years["2023"] = {"unreadable": True}
    (tmp_path / "manifest.json").write_text(
        json.dumps(
            {
                "mode": "RETROSPECTIVE_ONLY",
                "point_in_time_eligible": False,
                "policy_id": runner.POLICY,
                "years": years,
            }
        )
    )
    # Would raise on open rather than quietly filtering after reading.
    (tmp_path / "ecb-exr-2023.csv").mkdir()
    panel, digest = runner._read_preholdout(tmp_path)
    assert len(panel) == 8 and all(len(series) == 13 for series in panel.values())
    assert len(digest) == 64
    (tmp_path / "ecb-exr-2015.csv").write_text("corrupt")
    with pytest.raises(ValueError, match="invalid_preholdout_lineage"):
        runner._read_preholdout(tmp_path)
