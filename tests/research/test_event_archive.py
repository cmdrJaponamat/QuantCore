"""Offline checks for archived GDELT shapes, checkpoints and exploratory labels."""

import importlib
import sqlite3
from contextlib import closing
from datetime import date, timedelta
from pathlib import Path
from zipfile import ZipFile

import duckdb
import httpx
import pytest

from quantcore.research.event_archive import (
    SCHEMA,
    ArchivePlan,
    checksum,
    create_views,
    initialize,
    inventory,
    project,
    project_zip,
    publish,
    register,
    restore,
    save_parquet,
    write_json,
)
from quantcore.research.event_association import future_event_occurrences, residuals, response

ROOT = Path(__file__).resolve().parents[2]


def fields(early=True, *, action="190"):
    row = [""] * (57 if early else 58)
    row[0], row[1], row[7], row[12], row[26] = "123", "20100101", "USA", "GOV", action
    row[56] = "20130203" if early else "20130401"
    return row


def test_catalog_periods_and_both_historical_layouts():
    (early,) = inventory(2010, 1)
    daily, *_ = inventory(2013, 4)
    projected = project(fields(), early, "20100101", "20221231")
    assert projected is not None
    uncoded = project(fields(action="---"), early, "20100101", "20221231")
    assert uncoded is not None and uncoded[3:5] == ("---", "unknown")
    with pytest.raises(ValueError, match="INVALID_FIELDS"):
        project(fields(action="oops"), early, "20100101", "20221231")
    assert projected[1:6] == ("20100101", "20130203", "190", "fight", "reported_event")
    assert project(fields(False), daily, "20100101", "20221231") == (
        "123",
        "20100101",
        "20130401",
        "190",
        "fight",
        "reported_event",
        "USA",
        "",
        "government",
        "",
    )
    assert project(fields(False), daily, "20110101", "20221231") is None
    with pytest.raises(ValueError, match="PARTITION"):
        project(fields(), inventory(2010, 2)[0], "20100101", "20221231")
    with pytest.raises(ValueError, match="OUTSIDE"):
        inventory(2023, 1)


def test_dedup_restore_after_checkpoint_failure_and_checksum(tmp_path, monkeypatch):
    core = importlib.import_module("quantcore.research.event_archive")
    monkeypatch.setattr(core, "resource_check", lambda *_: None)
    from datetime import UTC, datetime

    plan = ArchivePlan.model_validate_json(
        (ROOT / "docs/research/GDELT-ARCHIVE-PLAN.json").read_bytes()
    )
    raw, tsv = tmp_path / "source.zip", tmp_path / "out.tsv"
    final, staging = tmp_path / "final", tmp_path / "publish"
    staging.mkdir()
    (item,) = inventory(2010, 1)
    with ZipFile(raw, "w") as archive:
        archive.writestr(item.member, "\n".join("\t".join(fields()) for _ in range(2)) + "\n")
    rows, kept, _ = project_zip(raw, tsv, item, plan, tmp_path)
    assert (rows, kept) == (2, 2)
    receipt = {
        "name": item.name,
        "month": item.month,
        "schema": SCHEMA,
        "source_schema": "fixture",
        "sha256": checksum(raw),
        "received_at": datetime.now(UTC).isoformat(),
    }
    output = staging / "events.parquet"
    with duckdb.connect() as db:
        assert save_parquet(db, tsv, output, receipt, kept) == 1
        assert db.execute(
            "SELECT pit_eligible,published_at FROM read_parquet(?)", [str(output)]
        ).fetchone() == (False, None)
    receipt["parquet_sha256"] = checksum(output)
    write_json(staging / "receipt.json", receipt)
    publish(staging, final)
    output = final / output.name
    with closing(sqlite3.connect(":memory:")) as state:
        initialize(state)
        assert restore(state, final, item.name) == receipt
        assert restore(state, final, item.name) == receipt
        assert state.execute("SELECT count(*) FROM parts").fetchone() == (1,)
        output.write_bytes(b"damaged")
        with pytest.raises(ValueError, match="INTEGRITY"):
            restore(state, final, item.name)


def test_network_budget_is_carried_in_sqlite(tmp_path, monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT))
    script = importlib.import_module("scripts.import_gdelt_archive")
    monkeypatch.setattr(script, "require_policy", lambda *_: None)
    monkeypatch.setattr(script, "resource_check", lambda *_: None)
    plan = ArchivePlan.model_validate_json(
        (ROOT / "docs/research/GDELT-ARCHIVE-PLAN.json").read_bytes()
    )
    plan = plan.model_copy(update={"wire_bytes": 4})
    transport = httpx.MockTransport(lambda req: httpx.Response(200, content=b"1234"))
    with closing(sqlite3.connect(":memory:")) as state, httpx.Client(transport=transport) as client:
        initialize(state)
        downloader = script.Downloader(state, client, plan, tmp_path)
        downloader.get("fixture.zip", tmp_path / "once", limit=4)
        assert downloader.used() == 4
        with pytest.raises(ValueError, match="BUDGET"):
            downloader.get("fixture.zip", tmp_path / "twice", limit=4)


def test_market_association_censors_and_never_uses_future_to_make_current_label():
    assert residuals({"a": 1.0, "b": 2.0, "c": 3.0}) == {"a": -1.5, "b": 0.0, "c": 1.5}
    assert response((0.2, -0.3, 0, 0, 0), 0.1).recovery == 1
    assert response((-0.2, 0.01, 0.02, 0.03, 0.04), 0.1).recovery is None
    days = tuple(date(2010, 1, 1) + timedelta(days=i) for i in range(5))
    assert future_event_occurrences(
        days, dict(zip(days, [99, 0, 12, 0, 0], strict=True)), 10, (1, 2)
    ) == {
        1: (1, 4),
        2: (2, 3),
    }


def test_rate_limit_retry_after_is_bounded_and_shares_traffic_state(tmp_path, monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT))
    script = importlib.import_module("scripts.import_gdelt_archive")
    monkeypatch.setattr(script, "require_policy", lambda *_: None)
    monkeypatch.setattr(script, "resource_check", lambda *_: None)
    delays = []
    monkeypatch.setattr(script.time, "sleep", delays.append)
    plan = ArchivePlan.model_validate_json(
        (ROOT / "docs/research/GDELT-ARCHIVE-PLAN.json").read_bytes()
    )
    responses = iter(
        [
            httpx.Response(429, headers={"Retry-After": "9"}),
            httpx.Response(200, content=b"ok"),
            httpx.Response(429, headers={"Retry-After": "600"}),
        ]
    )
    transport = httpx.MockTransport(lambda req: next(responses))
    with closing(sqlite3.connect(":memory:")) as state, httpx.Client(transport=transport) as client:
        initialize(state)
        downloader = script.Downloader(state, client, plan, tmp_path)
        downloader.get("fixture.zip", tmp_path / "once", limit=8)
        assert downloader.used() == 2
        assert 9 in delays
        with pytest.raises(httpx.HTTPStatusError):
            downloader.get("fixture.zip", tmp_path / "twice", limit=8)
        assert 600 not in delays


def test_archive_keeps_colliding_monthly_ids_and_deduplicates_daily_versions(tmp_path):
    with duckdb.connect() as db:
        for period, name, schema, received in (
            ("201001", "201001.zip", "gdelt-v1-57", "2026-01-01"),
            ("201002", "201002.zip", "gdelt-v1-57", "2026-01-02"),
            ("20130401", "20130401.export.CSV.zip", "gdelt-daily-58", "2026-01-03"),
            ("20130402", "20130402.export.CSV.zip", "gdelt-daily-58", "2026-01-04"),
        ):
            target = tmp_path / "events" / period[:6] / period / "events.parquet"
            target.parent.mkdir(parents=True)
            db.execute(
                """
                COPY (SELECT 123 AS source_id, ? AS source_package, ? AS source_schema,
                      ?::TIMESTAMPTZ AS received_at) TO ? (FORMAT PARQUET)
                """,
                [name, schema, received, str(target)],
            )
        create_views(db, tmp_path)
        assert db.execute(
            "SELECT source_package FROM events_archive ORDER BY source_package"
        ).fetchall() == [("201001.zip",), ("201002.zip",), ("20130402.export.CSV.zip",)]


def test_reaction_groups_and_novelty_use_only_prior_days(tmp_path, monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT))
    script = importlib.import_module("scripts.archive.study_gdelt_ecb_association")
    with closing(sqlite3.connect(tmp_path / "ingest.sqlite3")) as state, duckdb.connect() as db:
        initialize(state)
        for month, rows in (
            (1, "('2010-01-30', '010'), ('2010-01-30', '010')"),
            (2, "('2010-02-01', '010'), ('2010-02-01', '020')"),
            (3, "('2010-03-15', '010')"),
        ):
            month_key = f"2010-{month:02}"
            period = f"2010{month:02}"
            target = tmp_path / "events" / month_key / period / "events.parquet"
            target.parent.mkdir(parents=True)
            db.execute(
                f"""
                COPY (SELECT day::DATE AS event_day, code AS event_code, 'USA' AS country1,
                      NULL::VARCHAR AS country2, 'government' AS organization1_kind,
                      NULL::VARCHAR AS organization2_kind FROM (VALUES {rows}) AS fixture(day,code))
                TO ? (FORMAT PARQUET)
                """,
                [str(target)],
            )
            register(state, {"month": month_key, "name": f"{period}.zip"})
        with pytest.raises(ValueError, match="FULL_ARCHIVE_YEAR"):
            script.daily_counts(tmp_path, 2010, 28)
        with state:
            state.execute("INSERT INTO checkpoints VALUES (2010,'{}')")
        counts, countries, novelty = script.daily_counts(tmp_path, 2010, 28)
        assert counts[date(2010, 1, 30)] == countries["USA"][date(2010, 1, 30)] == 1
        assert novelty == (3, 4)
