"""Regression coverage for timestamp, enrichment and reaction boundaries."""

import importlib
from collections import Counter
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from zipfile import ZipFile

import duckdb
import pytest

from quantcore.research.event_archive import ArchivePlan, inventory, project_zip, save_parquet
from quantcore.research.event_intelligence import (
    ReleaseValue,
    earlier_move,
    path_outcomes,
    release_surprise,
)

ROOT = Path(__file__).resolve().parents[2]


def test_surprise_rejects_late_forecasts_and_mismatched_target():
    t = datetime(2019, 7, 26, 12, 30, tzinfo=UTC)
    actual = ReleaseValue("gdp", "2019Q2", "qoq_saar_pct", Decimal("2.1"), t)
    late = ReleaseValue("gdp", "2019Q2", "qoq_saar_pct", Decimal("1.0"), t)
    annual = ReleaseValue("gdp", "2019Q2", "yoy_pct", Decimal("1.7"), t - timedelta(hours=5))
    prior = ReleaseValue("gdp", "2019Q2", "qoq_saar_pct", Decimal("2.0"), t - timedelta(minutes=5))
    assert release_surprise(actual, (late, annual)) is None
    assert release_surprise(actual, (late, annual, prior)) == Decimal("0.1")


def test_path_recovery_and_state_availability():
    d = date(2019, 7, 25)
    assert earlier_move({d: (d + timedelta(days=1), {"USD": -0.02})}, d, "USD") is None
    assert earlier_move({d: (d, {"USD": -0.02})}, d, "USD") == 0.02
    assert path_outcomes((0.2, -0.3, 0.8), 0.25)[-2:] == (1, 1)
    assert path_outcomes((0.2, 0.3, 0.8), 0.25)[-2:] == (0, 2)


def test_archive_keeps_missing_date_and_structured_content(tmp_path, monkeypatch):
    core = importlib.import_module("quantcore.research.event_archive")
    monkeypatch.setattr(core, "resource_check", lambda *_: None)
    item, *_ = inventory(2013, 9)
    fields = [""] * 58
    fields[0], fields[1], fields[7], fields[26] = "123", "20130901", "USA", "172"
    fields[27], fields[28] = "172", "17"
    fields[29:35] = ["4", "-5.0", "7", "2", "3", "-0.123456"]
    fields[51], fields[56] = "US", ""
    archive, projected = tmp_path / "source.zip", tmp_path / "projection.tsv"
    with ZipFile(archive, "w") as package:
        package.writestr(item.member, "\t".join(fields) + "\n")
    plan = ArchivePlan.model_validate_json(
        (ROOT / "docs/research/GDELT-ARCHIVE-PLAN.json").read_bytes()
    )
    rejected = Counter()
    assert project_zip(archive, projected, item, plan, tmp_path, rejected=rejected)[:2] == (1, 1)
    receipt = {
        "name": item.name,
        "sha256": "fixture",
        "received_at": "2026-01-01T00:00:00Z",
        "source_schema": "gdelt-daily-58",
    }
    output = tmp_path / "events.parquet"
    with duckdb.connect() as db:
        assert save_parquet(db, projected, output, receipt, 1) == 1
        assert db.execute(
            """
            SELECT provider_added_day,pit_eligible,event_base_code,quad_class,goldstein,
              mention_count, source_count,article_count,average_tone,action_country_fips
            FROM read_parquet(?)
            """,
            [str(output)],
        ).fetchone() == (
            None,
            False,
            "172",
            4,
            Decimal("-5.000"),
            7,
            2,
            3,
            Decimal("-0.123456"),
            "US",
        )
    fields[0] = ""
    with ZipFile(archive, "w") as package:
        package.writestr(item.member, "\t".join(fields) + "\n")
    with pytest.raises(ValueError, match="QUALITY_BUDGET"):
        project_zip(archive, projected, item, plan, tmp_path, rejected=Counter())


def test_archive_report_distinguishes_complete_months_from_partial(tmp_path, monkeypatch):
    import sqlite3
    from contextlib import closing

    from quantcore.research.event_archive import initialize, register

    monkeypatch.syspath_prepend(str(ROOT))
    inspector = importlib.import_module("scripts.inspect_event_archive")
    plan = ArchivePlan.model_validate_json(
        (ROOT / "docs/research/GDELT-ARCHIVE-PLAN.json").read_bytes()
    )
    with closing(sqlite3.connect(tmp_path / "ingest.sqlite3")) as db:
        initialize(db)
        register(db, {"name": "201001.zip", "rows": 16, "month": "2010-01", "parquet_bytes": 2048})
        with db:
            db.execute("INSERT INTO traffic(name,reserved,actual) VALUES ('x',100,70)")
            db.execute("INSERT INTO traffic(name,reserved) VALUES ('y',100)")
    snapshot = inspector.report(tmp_path, plan)
    assert snapshot["first_incomplete_month"] == "2010-02"
    assert snapshot["totals"]["rows"] == 16
    assert snapshot["wire_received_bytes"] == 70
    assert snapshot["wire_reserved_bytes"] == 100
    assert not snapshot["complete"]
