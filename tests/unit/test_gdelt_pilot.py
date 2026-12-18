"""Offline checks for the bounded GDELT research pilot."""

import sqlite3
from contextlib import closing
from datetime import UTC, datetime, timedelta
from io import BytesIO
from zipfile import ZipFile

import httpx
import pytest

from quantcore.adapters import gdelt_pilot as pilot
from quantcore.core.enums import DataPermission
from quantcore.core.execution import ExecutionHooks, execution_scope
from quantcore.storage.base import StoragePolicyError

SLOT = datetime(2022, 6, 27, 13, tzinfo=UTC)
RECEIVED = datetime(2026, 12, 18, 9, tzinfo=UTC)


def make_zip(slot=SLOT, *, name=None, invalid=False):
    row = [""] * 61
    row[0], row[1], row[7], row[26] = "123", "20220627", "USA", "010"
    row[59] = slot.strftime("%Y%m%d%H%M%S")
    row[60] = "https://example.test/never-stored"
    out = BytesIO()
    with ZipFile(out, "w") as archive:
        archive.writestr(name or pilot.archive_name(slot), "\t".join(row[:-1] if invalid else row))
    return out.getvalue()


def test_gdelt_parse_and_bounds(monkeypatch):
    (event,) = pilot.parse_archive(make_zip(), SLOT)
    assert event.source_event_id == "123"
    assert event.provider_added_at == SLOT
    assert event.actor1_country == "USA"
    assert event.actor2_country is None
    assert "example.test" not in event.model_dump_json()
    with pytest.raises(ValueError, match="ZIP_SCHEMA"):
        pilot.parse_archive(make_zip(name="../escape"), SLOT)
    with pytest.raises(ValueError, match="ROW_SCHEMA"):
        pilot.parse_archive(make_zip(invalid=True), SLOT)
    monkeypatch.setattr(pilot, "MAX_EXPANDED", 1)
    with pytest.raises(ValueError, match="ZIP_SCHEMA"):
        pilot.parse_archive(make_zip(), SLOT)


def test_gdelt_receipt_deduplication_revision_and_attribution(tmp_path):
    target = tmp_path / "pilot.sqlite3"
    rows = pilot.parse_archive(make_zip(), SLOT)
    options = {"historical": True, "compressed_bytes": 100}
    assert pilot.save(target, SLOT, "sha1", RECEIVED, rows, **options) == (1, 0)
    assert pilot.save(target, SLOT, "sha1", RECEIVED + timedelta(hours=1), rows, **options) == (
        0,
        1,
    )
    assert pilot.save(target, SLOT, "sha2", RECEIVED + timedelta(hours=1), rows, **options) == (
        1,
        0,
    )
    with closing(sqlite3.connect(target)) as db:
        batches = db.execute("SELECT received_at, historical, attribution FROM batches").fetchall()
        assert batches[0] == (RECEIVED.isoformat(), 1, pilot.ATTRIBUTION)
        assert len(batches) == 2
        assert db.execute("SELECT count(*) FROM events").fetchone() == (2,)


def test_gdelt_request_budget_and_prohibited_policy(monkeypatch, tmp_path):
    target = tmp_path / "pilot.sqlite3"
    requests = []

    def authorize_request(endpoint):
        requests.append(endpoint)
        return 2

    def upstream(request):
        assert request.url.host == "data.gdeltproject.org"
        assert request.url.path.endswith("/20220627130000.export.CSV.zip")
        return httpx.Response(200, content=make_zip())

    with (
        httpx.Client(transport=httpx.MockTransport(upstream)) as client,
        execution_scope(ExecutionHooks(lambda: None, authorize_request)),
    ):
        assert pilot.capture(target, SLOT, historical=True, client=client) == (1, 0)
        with pytest.raises(ValueError, match="OUTSIDE_RESEARCH_SCOPE"):
            pilot.capture(target, SLOT.replace(year=2023), historical=True, client=client)
        monkeypatch.setattr(
            pilot,
            "POLICY",
            pilot.POLICY.model_copy(update={"normalized_storage_allowed": DataPermission.UNKNOWN}),
        )
        with pytest.raises(StoragePolicyError):
            pilot.capture(tmp_path / "blocked.sqlite3", SLOT, historical=True, client=client)
    assert requests == ["events-export"]
    assert not (tmp_path / "blocked.sqlite3").exists()
