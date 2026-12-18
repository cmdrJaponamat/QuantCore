"""Causal feature preparation and local artifact safety."""

from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

import pytest

from quantcore.research.training_data import FACTOR, DatasetConfig, build_examples, fit_transforms

SHA = "a" * 64
START = date(2019, 10, 1)


def panel():
    return {
        currency: {
            START + timedelta(days=index): Decimal(100 + index * 2 + (index + offset) % 7)
            for index in range(165)
        }
        for currency, offset in (("USD", 0), ("CHF", 1), ("JPY", 2))
    }


def build(values):
    return build_examples(values, DatasetConfig(), source_sha256=SHA, policy_id="synthetic")


def by_key(rows):
    return {(r.instrument, r.horizon, r.origin): r for r in rows}


def test_future_mutation_changes_label_without_changing_causal_features():
    data = panel()
    day = date(2020, 1, 15)
    key = ("fx:ecb:reference:EUR/USD", 5, day)
    before = by_key(build(data))[key]
    data["USD"][before.target_date] *= 3
    data["CHF"][before.target_date] *= 5
    after = by_key(build(data))[key]
    assert before.feature_slice_id == after.feature_slice_id
    assert before.values == after.values
    assert before.target_log_return != after.target_log_return


def test_factor_excludes_instrument_and_matched_weights_sum_to_one():
    data = panel()
    date_here = date(2020, 1, 20)
    rows = build(data)
    before = [r for r in rows if r.origin == date_here and r.horizon == 1]
    assert sum(r.matched_weight for r in before) == pytest.approx(1.0)
    key = ("fx:ecb:reference:EUR/USD", 1, date_here)
    value = by_key(rows)[key].values[FACTOR]
    data["USD"][date_here] *= 2
    assert by_key(build(data))[key].values[FACTOR] == value
    data["CHF"][date_here] = None
    after = by_key(build(data))[key]
    assert after.values[FACTOR] is None
    assert after.matched_weight == 0


def test_fold_and_holdout_boundaries():
    data = panel()
    rows = build(data)
    assert {r.horizon for r in rows} == {1, 5, 20}
    assert {r.split for r in rows} == {"train", "validation"}
    assert all(r.origin.year == r.target_date.year for r in rows)
    assert all(r.target_date < date(2020, 1, 1) for r in rows if r.split == "train")
    assert all(r.origin >= date(2020, 1, 1) for r in rows if r.split == "validation")
    for series in data.values():
        series[date(2023, 1, 1)] = Decimal("1.2")
    with pytest.raises(ValueError, match="invalid_preholdout_calendar"):
        build(data)


def test_validation_never_changes_transform_fitted_on_train():
    data = panel()
    before = fit_transforms(build(data))
    for day in data["USD"]:
        if day.year == 2020:
            data["USD"][day] *= 2
    after = fit_transforms(build(data))
    assert before == after
    assert {t.scope for t in after} == {"individual", "pooled"}
    assert {t.evaluation_year for t in after} == {2020, 2021, 2022}
    assert all(t.last_target_date < date(2020, 1, 1) for t in after)
    assert all(t.scales[FACTOR].apply(None) is None for t in after)


def test_cli_exports_are_deterministic_private_and_git_excluded(tmp_path, monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2]))
    from scripts import build_ecb_training_data as runner

    monkeypatch.setattr(runner, "_read_preholdout", lambda _: (panel(), SHA))
    left = tmp_path / "left"
    right = tmp_path / "right"
    a = runner.build(tmp_path, left, DatasetConfig())
    b = runner.build(tmp_path, right, DatasetConfig())
    assert a["dataset_sha256"] == b["dataset_sha256"]
    assert {p.name: p.read_bytes() for p in left.iterdir()} == {
        p.name: p.read_bytes() for p in right.iterdir()
    }
    assert left.stat().st_mode & 0o777 == 0o700
    (tmp_path / ".git").mkdir()
    with pytest.raises(ValueError, match="training_data_must_stay_outside_git"):
        runner.build(tmp_path, tmp_path / "git-output", DatasetConfig())
