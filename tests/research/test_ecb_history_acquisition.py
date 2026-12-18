"""Synthetic checks for the bounded ECB history importer."""

import csv
import hashlib
import importlib.util
import io
import json
from datetime import date
from pathlib import Path

import httpx
import pytest

from quantcore.adapters import ecb_exr
from quantcore.adapters.ecb_prospective import parse_response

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


def test_shared_exr_validation_preserves_contracts(monkeypatch):
    monkeypatch.syspath_prepend(str(_SCRIPT.parent))
    from capture_ecb_current import validate_capture

    start, end = date(2010, 1, 4), date(2010, 1, 5)
    raw = annual_csv()
    annual = parse_year(raw, 2010, "synthetic")
    assert tuple(row[1:5] for row in annual) == parse_response(raw, start, end)
    assert len(annual) == validate_capture(raw, start, end)

    empty = raw.splitlines(keepends=True)[0]
    with pytest.raises(ValueError, match="^empty_snapshot$"):
        validate_capture(empty, start, end)
    with pytest.raises(ValueError, match="^missing_currency$"):
        parse_year(empty, 2010, "synthetic")
    with pytest.raises(ValueError, match="^missing_currency$"):
        parse_response(empty, start, end)

    with pytest.raises(ValueError, match="^unexpected_ecb_series$"):
        parse_response(raw, start, start)
    with pytest.raises(ValueError, match="^unexpected_series_or_direction$"):
        validate_capture(raw, start, start)


def test_download_csv_retries_http_errors_but_rejects_non_csv_immediately(monkeypatch):
    request = httpx.Request("GET", "https://example.test/exr")
    responses = iter(
        [
            httpx.Response(503, request=request),
            httpx.Response(429, request=request),
            httpx.Response(
                200,
                request=request,
                headers={"content-type": "text/csv; charset=utf-8"},
                content=b"csv",
            ),
        ]
    )
    waits = []
    monkeypatch.setattr(ecb_exr.time, "sleep", waits.append)
    raw, receipt = ecb_exr.download_csv(lambda: next(responses))
    assert (raw, receipt.status_code, waits) == (b"csv", 200, [2, 4])
    responses = iter([httpx.Response(200, request=request)])
    with pytest.raises(ValueError, match="^unexpected_content_type$"):
        ecb_exr.download_csv(lambda: next(responses))
    assert waits == [2, 4]
