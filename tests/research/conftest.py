"""Synthetic pre-holdout training bundle shared by research tests."""

import importlib
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

import pytest

from quantcore.research.training_data import DatasetConfig
from quantcore.research.validation import load_dataset


@pytest.fixture(scope="module")
def bundle(tmp_path_factory):
    root = tmp_path_factory.mktemp("task033")
    with pytest.MonkeyPatch.context() as monkeypatch:
        monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2]))
        builder = importlib.import_module("scripts.research.build_ecb_training_data")
        dates = tuple(
            date(year, 1, 1) + timedelta(days=i) for year in range(2016, 2023) for i in range(160)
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
