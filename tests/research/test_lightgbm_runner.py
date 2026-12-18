"""Small deterministic CPU experiments on a synthetic, isolated ECB-shaped fixture."""

from dataclasses import replace
from hashlib import sha256

import pytest

from quantcore.research.training_data import FACTOR
from quantcore.research.validation import Experiment, evaluate, prepare_tuning_batches


@pytest.fixture
def runner():
    pytest.importorskip("lightgbm")
    from quantcore.research import lightgbm_runner

    return lightgbm_runner


@pytest.fixture
def plan(bundle, runner):
    return runner.Plan.model_validate(
        {
            "version": "task036-1",
            "dataset_sha256": bundle[1],
            "tuning_years": [2017, 2018, 2019],
            "seed": 36,
            "threads": 1,
            "primary": {"horizon": 1, "scope": "pooled", "use_peer_factor": True},
            "grid": [
                {"num_leaves": 4, "min_data_in_leaf": 15, "learning_rate": 0.05, "rounds": 2},
                {"num_leaves": 8, "min_data_in_leaf": 8, "learning_rate": 0.05, "rounds": 3},
            ],
        }
    )


def _trial(plan, *, factor=True):
    return Experiment(
        dataset_sha256=plan.dataset_sha256,
        scope="pooled",
        horizon=1,
        candidate_id="synthetic-lightgbm",
        candidate_config_sha256=plan.digest,
        use_peer_factor=factor,
        seed=plan.seed,
    )


def test_tuning_is_independent_of_validation(runner, plan, bundle):
    data = bundle[2]
    trial = _trial(plan)
    ((batch, targets),) = prepare_tuning_batches(data, trial, 2018)
    assert all(row.inputs.origin.year < 2018 for row in batch.train)
    assert all(row.origin.year == 2018 and not hasattr(row, "target") for row in batch.predict)
    assert len(targets) == len(batch.predict)
    with pytest.raises(ValueError, match="unexpected_tuning_fold"):
        prepare_tuning_batches(data, trial, 2020)
    full, _ = runner.tune(data, trial, plan)
    isolated, _ = runner.tune(replace(data, validation=()), trial, plan)
    assert full == isolated


@pytest.mark.parametrize("factor", [True, False])
def test_final_fit_and_reload_are_reproducible(runner, plan, bundle, tmp_path, factor):
    data = bundle[2]
    trial = _trial(plan, factor=factor)
    choices, _ = runner.tune(data, trial, plan)
    runs = []
    for dirname in ("one", "two"):
        out = tmp_path / dirname
        out.mkdir()
        predictions, models = runner.final_fit(data, trial, plan, choices, out)
        model = models["pooled"]
        assert (FACTOR in model["features"]) is factor
        assert model["sha256"] == sha256((out / model["artifact"]).read_bytes()).hexdigest()
        assert {prediction.origin.year for prediction in predictions} == {2020, 2021, 2022}
        report = evaluate(data, trial, predictions)
        assert not report.point_in_time_eligible
        assert len(report.by_instrument) == 8
        runs.append((predictions, report, model["sha256"]))
    assert runs[0] == runs[1]


def test_plan_rejects_validation_folds(plan, runner):
    with pytest.raises(ValueError, match="invalid_tuning_plan"):
        runner.Plan.model_validate(plan.model_dump() | {"tuning_years": [2019, 2020]})
