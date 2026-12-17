"""Synthetic checks for the bounded ECB history importer."""

import csv
import hashlib
import importlib.util
import io
import json
from datetime import date
from pathlib import Path

import pytest

_SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "acquire_ecb_history.py"
_SPEC = importlib.util.spec_from_file_location("acquire_ecb_history", _SCRIPT)
assert _SPEC is not None and _SPEC.loader is not None
_MODULE = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(_MODULE)
CURRENCIES = _MODULE.CURRENCIES
POLICY = _MODULE.POLICY
URL = _MODULE.URL
acquire = _MODULE.acquire
parse_year = _MODULE.parse_year


def annual_csv(*, bad_direction=False, duplicate=False) -> bytes:
    buffer = io.StringIO()
    fields = [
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
    writer = csv.DictWriter(buffer, fieldnames=fields)
    writer.writeheader()
    for currency in CURRENCIES:
        for day in ("2010-01-04", "2010-01-05"):
            row = {
                "KEY": f"EXR.D.{currency}.EUR.SP00.A",
                "FREQ": "D",
                "CURRENCY": currency,
                "CURRENCY_DENOM": "USD" if bad_direction else "EUR",
                "EXR_TYPE": "SP00",
                "EXR_SUFFIX": "A",
                "TIME_PERIOD": day,
                "OBS_VALUE": "" if currency == "USD" and day.endswith("05") else "1.25",
                "OBS_STATUS": "H" if currency == "USD" and day.endswith("05") else "A",
                "SOURCE_AGENCY": "4F0",
            }
            writer.writerow(row)
            if duplicate and currency == "USD" and day.endswith("04"):
                writer.writerow(row)
    return buffer.getvalue().encode()


def test_offline_snapshot_preserves_missing_and_checkpoint(tmp_path):
    raw = annual_csv()
    digest = hashlib.sha256(raw).hexdigest()
    (tmp_path / "ecb-exr-2010.csv").write_bytes(raw)
    (tmp_path / "manifest.json").write_text(
        json.dumps(
            {
                "source": "ECB EXR",
                "mode": "RETROSPECTIVE_ONLY",
                "point_in_time_eligible": False,
                "policy_id": POLICY,
                "years": {
                    "2010": {
                        "url": URL,
                        "params": {"startPeriod": "2010-01-01", "endPeriod": "2010-12-31"},
                        "sha256": digest,
                        "bytes": len(raw),
                    }
                },
            }
        )
    )
    report = acquire(tmp_path, offline=True, first=2010, last=2010)
    assert report["rows"] == 16
    assert report["by_currency"]["USD"]["missing_values"] == 1
    assert report["status_counts"] == {"A": 15, "H": 1}
    assert report["network_bytes_this_run"] == 0
    assert acquire(tmp_path, offline=True, first=2010, last=2010)["rows"] == 16
    (tmp_path / "ecb-exr-2010.csv").write_bytes(raw + b"\n")
    with pytest.raises(ValueError, match="untracked_or_modified_snapshot"):
        acquire(tmp_path, offline=True, first=2010, last=2010)


@pytest.mark.parametrize(
    "options,error",
    [
        ({"bad_direction": True}, "unexpected_series_or_direction"),
        ({"duplicate": True}, "duplicate_observation"),
    ],
)
def test_rejects_wrong_direction_and_duplicate(options, error):
    with pytest.raises(ValueError, match=error):
        parse_year(annual_csv(**options), 2010, "synthetic")


def test_prospective_capture_validates_source_before_saving(monkeypatch):
    monkeypatch.syspath_prepend(str(_SCRIPT.parent))
    from capture_ecb_current import validate_capture

    start, end = date(2010, 1, 4), date(2010, 1, 5)
    assert validate_capture(annual_csv(), start, end) == 16
    with pytest.raises(ValueError, match="unexpected_series_or_direction"):
        validate_capture(annual_csv(bad_direction=True), start, end)
