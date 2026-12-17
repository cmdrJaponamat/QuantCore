"""Synthetic receipt, revision, restart and Scheduler integration checks."""

import csv
import io
import sqlite3
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import httpx
import pytest

from quantcore.adapters.ecb_prospective import (
    CURRENCIES,
    URL,
    ProspectiveECBStore,
    capture_once,
    parse_response,
)
from quantcore.scheduler.models import JobStatus
from quantcore.scheduler.state import StateStore


def response_csv(*, usd: str = "1.25", denominator: str = "EUR") -> bytes:
    buffer = io.StringIO()
    columns = (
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
    writer = csv.DictWriter(buffer, fieldnames=columns)
    writer.writeheader()
    for currency in CURRENCIES:
        writer.writerow(
            {
                "KEY": f"EXR.D.{currency}.EUR.SP00.A",
                "FREQ": "D",
                "CURRENCY": currency,
                "CURRENCY_DENOM": denominator,
                "EXR_TYPE": "SP00",
                "EXR_SUFFIX": "A",
                "TIME_PERIOD": "2026-12-17",
                "OBS_VALUE": usd if currency == "USD" else "1.50",
                "OBS_STATUS": "A",
                "SOURCE_AGENCY": "4F0",
            }
        )
    return buffer.getvalue().encode()


def test_capture_deduplicates_and_preserves_receipt_revisions(tmp_path):
    first = datetime(2026, 12, 17, 18, tzinfo=UTC)
    later = datetime(2026, 12, 18, 18, tzinfo=UTC)
    params = {"startPeriod": "2026-12-10", "endPeriod": "2026-12-17"}
    raw = response_csv()
    rows = parse_response(raw, date(2026, 12, 10), date(2026, 12, 17))
    with ProspectiveECBStore(tmp_path) as store:
        assert store.save(raw, rows, received_at=first, http_date=None, params=params) == (8, 0, 0)
        assert store.save(raw, rows, received_at=later, http_date=None, params=params) == (0, 8, 0)
    revised = response_csv(usd="1.26")
    revised_rows = parse_response(revised, date(2026, 12, 10), date(2026, 12, 17))
    with ProspectiveECBStore(tmp_path) as store:
        assert store.save(
            revised, revised_rows, received_at=later, http_date=None, params=params
        ) == (1, 7, 1)
        versions = store.db.execute(
            "SELECT revision, value, first_received_at FROM observations "
            "WHERE currency='USD' ORDER BY revision"
        ).fetchall()
        assert versions == [(0, "1.25", first.isoformat()), (1, "1.26", later.isoformat())]
        assert store.db.execute("SELECT count(*) FROM snapshots").fetchone()[0] == 2
        assert store.db.execute("SELECT count(*) FROM receipts").fetchone()[0] == 3
    assert len(list((tmp_path / "raw").glob("*.csv"))) == 2


def test_capture_rejects_wrong_direction(tmp_path):
    raw = response_csv(denominator="USD")
    with pytest.raises(ValueError, match="unexpected_ecb_series"):
        parse_response(raw, date(2026, 12, 10), date(2026, 12, 17))
    assert not list(tmp_path.iterdir())


def test_capture_records_actual_response_receipt(tmp_path):
    times = iter(
        (datetime(2026, 12, 17, 17, tzinfo=UTC), datetime(2026, 12, 17, 17, 0, 2, tzinfo=UTC))
    )
    raw = response_csv()

    def fetch(url, **kwargs):
        assert url == URL
        assert kwargs["params"]["endPeriod"] == "2026-12-17"
        return httpx.Response(
            200,
            content=raw,
            headers={"content-type": "text/csv", "date": "Thu, 17 Dec 2026 17:00:01 GMT"},
            request=httpx.Request("GET", URL),
        )

    with ProspectiveECBStore(tmp_path) as store:
        assert capture_once(store, clock=lambda: next(times), fetch=fetch) == (8, 0, 0)
        received = store.db.execute("SELECT received_at FROM snapshots").fetchone()[0]
        assert received == "2026-12-17T17:00:02+00:00"


def test_scheduler_runner_recovers_after_restart(tmp_path, monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2] / "scripts"))
    import run_ecb_prospective

    config = Path(__file__).resolve().parents[2] / "docs/config/ECB_PROSPECTIVE_SCHEDULER.json"
    raw = response_csv()
    stamp = datetime(2026, 12, 17, 18, tzinfo=UTC)
    rows = parse_response(raw, date(2026, 12, 10), date(2026, 12, 17))
    calls = 0

    def fake_capture(store, **_):
        nonlocal calls
        calls += 1
        return store.save(
            raw,
            rows,
            received_at=stamp + timedelta(seconds=calls),
            http_date=None,
            params={"startPeriod": "2026-12-10", "endPeriod": "2026-12-17"},
        )

    monkeypatch.setattr(run_ecb_prospective, "capture_once", fake_capture)
    workspace = tmp_path / "workspace"
    assert (
        run_ecb_prospective.run(config, workspace, allow_network=True, once=True, duration=5) == 0
    )
    assert (
        run_ecb_prospective.run(config, workspace, allow_network=True, once=True, duration=5) == 0
    )
    with sqlite3.connect(workspace / "prospective/prospective.sqlite3") as db:
        assert db.execute("SELECT count(*) FROM observations").fetchone()[0] == 8
        assert db.execute("SELECT count(*) FROM snapshots").fetchone()[0] == 1
        assert db.execute("SELECT count(*) FROM receipts").fetchone()[0] == 2
    with StateStore(workspace / "scheduler.sqlite3") as state:
        assert state.load("ecb-exr-immediate").last_report.status == JobStatus.NO_UPDATE
