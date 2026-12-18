"""Synthetic ECB pilot validation without external data or network."""

import csv
import json
from pathlib import Path

import pytest


def test_ecb_pilot_offline_idempotence_and_period_guard(tmp_path, monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2]))
    from scripts.archive.pilot_ecb_exr import CURRENCIES, pilot

    raw = tmp_path / "ecb-exr-2019-q1.csv"
    with raw.open("w", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(
            [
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
            ]
        )
        for currency in sorted(CURRENCIES):
            writer.writerow(
                [
                    f"EXR.D.{currency}.EUR.SP00.A",
                    "D",
                    currency,
                    "EUR",
                    "SP00",
                    "A",
                    "2019-01-02",
                    "1.2345",
                    "A",
                    "ECB",
                ]
            )

    first = pilot(tmp_path, offline=True)
    second = pilot(tmp_path, offline=True)
    assert first["rows"] == second["rows"] == 6
    assert second["network_bytes"] == 0
    assert second["point_in_time_eligible"] == 0
    assert second["by_currency"] == dict.fromkeys(sorted(CURRENCIES), 1)
    assert json.loads((tmp_path / "report.json").read_text())["mode"] == "RETROSPECTIVE_ONLY"

    raw.write_text(raw.read_text().replace("2019-01-02", "2024-01-02"))
    with pytest.raises(ValueError, match="holdout_or_period_violation"):
        pilot(tmp_path, offline=True)
