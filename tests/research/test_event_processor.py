"""Regression checks for deterministic linkage, revisions and policy gates."""

import importlib
from datetime import UTC, datetime, timedelta

import duckdb
import pytest

from quantcore.research.event_archive import checksum
from quantcore.research.event_processor import (
    PROFILE_VERSION,
    Rules,
    Selection,
    build_profiles,
    query_research,
)
from quantcore.storage.base import StoragePolicyError


def test_relevance_controls_and_asof(tmp_path, monkeypatch):
    monkeypatch.syspath_prepend(".")
    runner = importlib.import_module("scripts.process_event_archive")
    key = runner.PROCESSING_POLICY.usage_policy_id
    cutoff = datetime(2026, 12, 19, tzinfo=UTC)
    rules = Rules.model_validate(
        {
            "version": "fixture-v1",
            "novelty_days": 28,
            "control_percent": 100,
            "instruments": [{"instrument": "asset", "countries": ["USA"]}],
        }
    )
    with duckdb.connect() as db:
        db.execute(
            """
            CREATE TABLE event_deliveries AS
            SELECT id AS source_identity, revision AS source_fingerprint, ? AS policy_id,
              DATE '2022-01-02' event_day, stamp::TIMESTAMPTZ AS received_at,
              stamp::TIMESTAMPTZ AS available_at, NULL::TIMESTAMPTZ AS published_at,
              false AS pit_eligible, 'feed' cohort, category,
              '01' subcategory, 'observed' assertion,
              countries, []::VARCHAR[] currencies, []::VARCHAR[] organizations,
              []::VARCHAR[] sectors, instruments, NULL::DOUBLE tone, 1 conflict_class,
              NULL::DOUBLE severity_proxy, NULL::DOUBLE physical_scale,
              5 reported_sources, 10 mention_count, NULL::DOUBLE surprise,
              CASE WHEN id='f' THEN '[null,USA]' ELSE '[USA,null]' END AS actor_direction
            FROM (VALUES
               ('a','1','2026-12-18T02:00:00Z','statement',['USA'],['asset']),
               ('a','2','2026-12-20T02:00:00Z','revised',['USA'],['asset']),
               ('b','1','2026-12-18T02:00:00Z','statement',['USA'],[]),
               ('c','1','2026-12-18T02:00:00Z','statement',['GBR'],[]),
               ('d','1','2026-12-18T02:00:00Z','statement',[],[]),
               ('e','1','2026-12-18T02:00:00Z','statement',['USA'],[]),
               ('f','1','2026-12-18T02:00:00Z','statement',['USA'],[])
            ) AS f(id,revision,stamp,category,countries,instruments)
        """,
            [key],
        )
        with pytest.raises(StoragePolicyError, match="UNTRUSTED"):
            build_profiles(db, rules, cutoff, {}, cutoff + timedelta(days=2))
        build_profiles(db, rules, cutoff, runner.POLICIES, cutoff + timedelta(days=2))
        assert db.execute("SELECT count(*) FROM event_members").fetchone()[0] == 6
        assert db.execute("SELECT max(reports) FROM event_profiles").fetchone()[0] == 2
        assert db.execute("SELECT level FROM event_relevance ORDER BY 1").fetchall() == [
            ("HIGH",),
            ("LOW",),
            ("POTENTIAL",),
            ("POTENTIAL",),
            ("UNKNOWN",),
        ]
        artifacts = {}
        for table in ("event_profiles", "event_relevance"):
            path = tmp_path / f"{table}.parquet"
            db.execute(f"COPY {table} TO ? (FORMAT PARQUET)", [str(path)])
            artifacts[path.name] = checksum(path)
        manifest = {
            "snapshot_at": cutoff.isoformat(),
            "policies": [key],
            "version": PROFILE_VERSION,
            "artifacts": artifacts,
        }
        query = Selection(
            instrument="asset",
            cutoff=cutoff,
            available_after=cutoff - timedelta(days=3),
            horizon_end=cutoff + timedelta(days=5),
            minimum_sources=5,
            category="statement",
        )
        assert query_research(db, tmp_path, manifest, query, runner.POLICIES).fetchall() == []
        allowed = query_research(db, tmp_path, manifest, query, runner.POLICIES, pit=False)
        assert len(allowed.fetchall()) == 5
        with pytest.raises(ValueError, match="EARLIER_SNAPSHOT"):
            query_research(
                db,
                tmp_path,
                manifest,
                query.model_copy(update={"cutoff": cutoff - timedelta(hours=1)}),
                runner.POLICIES,
                pit=False,
            )
