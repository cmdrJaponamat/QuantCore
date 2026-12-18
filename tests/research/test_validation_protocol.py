"""Regression tests for the frozen split and the paired validation gate."""

import importlib
import json
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

import pytest

from quantcore.research.training_data import FACTOR, DatasetConfig
from quantcore.research.validation import (
    Experiment,
    Prediction,
    evaluate,
    load_dataset,
    prepare_batches,
)


@pytest.fixture(scope="module")
def bundle(tmp_path_factory):
    root = tmp_path_factory.mktemp("task033")
    with pytest.MonkeyPatch.context() as monkeypatch:
        monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2]))
        builder = importlib.import_module("scripts.build_ecb_training_data")
        dates = tuple(
            date(year, 1, 1) + timedelta(days=i) for year in range(2019, 2023) for i in range(160)
        )
        panel = {
            c: {day: Decimal(100 + (index * (offset + 2)) % 67) for index, day in enumerate(dates)}
            for offset, c in enumerate(("AUD", "CAD", "CHF", "GBP", "JPY", "NZD", "SEK", "USD"))
        }
        monkeypatch.setattr(builder, "_read_preholdout", lambda _: (panel, "a" * 64))
        output = root / "artifacts"
        summary = builder.build(root, output, DatasetConfig())
    # A legacy workspace may contain a holdout artifact; the verifier must ignore it.
    (output / "holdout.jsonl").mkdir()
    digest = summary["dataset_sha256"]
    return output, digest, load_dataset(output, expected_sha256=digest)


def experiment(bundle, *, scope="pooled", horizon=1, use_peer_factor=True):
    return Experiment(
        dataset_sha256=bundle[1],
        scope=scope,
        horizon=horizon,
        candidate_id="synthetic",
        candidate_config_sha256="b" * 64,
        use_peer_factor=use_peer_factor,
    )


def test_pin_scope_transform_and_checksum(bundle, tmp_path):
    source, digest, _ = bundle
    with pytest.raises(ValueError, match="dataset_manifest_mismatch"):
        load_dataset(source, expected_sha256="0" * 64)
    for artifact in ("manifest.json", "train.jsonl", "transforms.jsonl", "validation.jsonl"):
        (tmp_path / artifact).write_bytes((source / artifact).read_bytes())
    with (tmp_path / "validation.jsonl").open("ab") as stream:
        stream.write(b"altered")
    with pytest.raises(ValueError, match="artifact_checksum_mismatch"):
        load_dataset(tmp_path, expected_sha256=digest)


def test_batches_freeze_train_dates_group_and_exclude_predict_targets(bundle):
    data = bundle[2]
    pooled = experiment(bundle, use_peer_factor=False)
    (first,) = prepare_batches(data, pooled, 2020)
    (final,) = prepare_batches(data, pooled, 2022)
    assert first.train == final.train
    assert all(row.inputs.origin.year == 2019 for row in final.train)
    assert all(row.origin.year == 2022 and not hasattr(row, "target") for row in final.predict)
    same_date = final.predict[:8]
    assert len({row.origin for row in same_date}) == 1
    assert sum(row.weight for row in same_date) == 1
    assert FACTOR not in final.feature_order
    independent = prepare_batches(data, experiment(bundle, scope="individual"), 2022)
    assert len(independent) == 8
    for batch in independent:
        assert all(row.inputs.instrument == batch.unit for row in batch.train)
        assert all(row.instrument == batch.unit for row in batch.predict)
        assert all(row.weight == 1 for row in batch.predict)
    assert FACTOR in independent[0].feature_order
    with pytest.raises(ValueError, match="unexpected_experiment_or_fold"):
        prepare_batches(data, pooled, 2023)


def predictions(bundle, trial, *, zero=False):
    data = bundle[2]
    labels = {
        (r.instrument, r.origin): r.target_log_return
        for r in data.validation
        if r.horizon == trial.horizon
    }
    return tuple(
        Prediction(
            experiment_id=trial.experiment_id,
            instrument=row.instrument,
            origin=row.origin,
            value=0.0 if zero else labels[row.instrument, row.origin],
        )
        for year in (2020, 2021, 2022)
        for batch in prepare_batches(data, trial, year)
        for row in batch.predict
    )


def test_matched_gate_is_reproducible_and_zero_does_not_pass(bundle):
    trial = experiment(bundle)
    data = bundle[2]
    zero = evaluate(data, trial, predictions(bundle, trial, zero=True))
    assert zero.baseline == zero.candidate
    assert zero.paired_mae_interval == (0.0, 0.0)
    assert not zero.primary_gate_passed
    ideal = predictions(bundle, trial)
    report = evaluate(data, trial, ideal)
    assert report == evaluate(data, trial, tuple(reversed(ideal)))
    assert report.primary_gate_passed
    assert report.relative_mae_reduction == 1
    assert report.paired_mae_interval[1] < 0
    assert not report.point_in_time_eligible
    assert set(report.by_year) == {2020, 2021, 2022}
    assert len(report.by_instrument) == 8


def test_repeated_tampered_and_missing_predictions(bundle):
    trial = experiment(bundle)
    data = bundle[2]
    rows = predictions(bundle, trial)
    first = rows[0]
    with pytest.raises(ValueError, match="unexpected_or_duplicate_prediction"):
        evaluate(data, trial, (first, *rows))
    with pytest.raises(ValueError, match="unexpected_or_duplicate_prediction"):
        evaluate(data, trial, (first.model_copy(update={"origin": date(2023, 1, 1)}), *rows))
    report = evaluate(data, trial, rows[1:])
    assert report.matched_dates == len(rows) // 8 - 1
    assert len(set(report.coverage.values())) == 1
    assert report.baseline.count == report.candidate.count == report.matched_dates * 8
    with pytest.raises(ValueError, match="incomplete_validation_folds"):
        evaluate(data, trial, tuple(row for row in rows if row.origin.year != 2020))


def test_manifest_cannot_switch_to_confirmed_pit(bundle, tmp_path):
    source, digest, _ = bundle
    manifest = json.loads((source / "manifest.json").read_text())
    manifest["point_in_time_eligible"] = True
    (tmp_path / "manifest.json").write_text(json.dumps(manifest))
    with pytest.raises(ValueError, match="point_in_time_eligible"):
        load_dataset(tmp_path, expected_sha256=digest)
