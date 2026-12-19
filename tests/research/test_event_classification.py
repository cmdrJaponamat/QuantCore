"""Contract checks for the unfiltered classification snapshot."""

import hashlib
import importlib
import json
import sqlite3
from datetime import UTC, date, datetime
from decimal import Decimal

import duckdb
import pytest

from quantcore.research.entity_mapping import EntityCatalog
from quantcore.research.event_classification import Taxonomy, build_classifications
from quantcore.research.gkg_audit import AUDIT_POLICY
from quantcore.storage.base import StoragePolicyError

PACKAGE = "1" * 64
DAY = date(2022, 6, 15)
RECEIVED = "2026-12-18T12:00:00+00:00"
DOCUMENT_POLICY = AUDIT_POLICY.usage_policy_id


@pytest.fixture
def runner(monkeypatch):
    monkeypatch.syspath_prepend(".")
    return importlib.import_module("scripts.process_event_archive")


@pytest.fixture
def archive(tmp_path, runner):
    root = tmp_path / "archive"
    part = root / "events/2022-06/20220615/events.parquet"
    part.parent.mkdir(parents=True)
    with duckdb.connect() as db:
        db.execute(
            """
            COPY (
              SELECT source_id, event_code, category, country1, country2,
                kind AS organization1_kind, NULL::VARCHAR organization2_kind,
                '20220615.export.CSV.zip' source_package, 'gdelt-daily-58' source_schema,
                ? package_sha256, ? policy_id, DATE '2022-06-15' event_day,
                ?::TIMESTAMPTZ received_at, ?::TIMESTAMPTZ available_at,
                NULL::TIMESTAMPTZ published_at, false pit_eligible, 'reported_event' assertion,
                'CA' action_country_fips, 'cameo-fixture' taxonomy,
                DATE '2022-06-16' provider_added_day, '010' event_base_code,
                -1.250::DECIMAL(7,3) goldstein, -6.125000::DECIMAL(10,6) average_tone,
                4::UBIGINT source_count, 7::UBIGINT mention_count, 5::UBIGINT article_count
              FROM (VALUES
                (1, '163', 'reduced_relations', 'USA', 'CAN', 'government'),
                (2, '010', 'statement', NULL, NULL, NULL),
                (3, '061', 'cooperation', 'USA', NULL, 'business')
              ) events(source_id,event_code,category,country1,country2,kind)
            ) TO ? (FORMAT PARQUET)
            """,
            [PACKAGE, runner.PROCESSING_POLICY.usage_policy_id, RECEIVED, RECEIVED, str(part)],
        )
    with sqlite3.connect(root / "ingest.sqlite3") as db:
        db.execute("CREATE TABLE parts (name VARCHAR, month VARCHAR, payload VARCHAR)")
        name = "20220615.export.CSV.zip"
        row = dict(
            name=name,
            month="2022-06",
            policy=runner.PROCESSING_POLICY.usage_policy_id,
            parquet_sha256=hashlib.sha256(part.read_bytes()).hexdigest(),
            received_at=RECEIVED,
        )
        db.execute("INSERT INTO parts VALUES (?, ?, ?)", (name, row["month"], json.dumps(row)))
    tmp_path.chmod(0o700)
    return root


def evidence(**changes):
    return (
        dict(
            source_identity='["gdelt-daily-58",null,2]',
            source_fingerprint=PACKAGE,
            document="2" * 64,
            mention_package="3" * 64,
            mention_policy=DOCUMENT_POLICY,
            mentioned_at="2022-06-15T00:00:00Z",
            mention_received_at=RECEIVED,
            confidence=54,
            gkg_package="4" * 64,
            gkg_policy=DOCUMENT_POLICY,
            gkg_received_at="2026-12-18T13:00:00Z",
            themes=["ECON_FREETRADE", "WB_2747_UNEMPLOYMENT", "NEWS_ECON_FREETRADE"],
        )
        | changes
    )


def write_documents(path, *docs):
    path.write_text("".join(json.dumps(doc) + "\n" for doc in docs), encoding="utf-8")
    path.chmod(0o600)
    return hashlib.sha256(path.read_bytes()).hexdigest()


def test_full_snapshot_lineage_and_cutoff(tmp_path, archive, runner):
    docs = tmp_path / "docs.jsonl"
    digest = write_documents(
        docs,
        evidence(),
        evidence(document="5" * 64, source_fingerprint="6" * 64),
        evidence(mention_received_at="2026-12-18T14:00:00Z", document="7" * 64),
    )
    for hour in (12, 13):
        output = tmp_path / f"snapshot-{hour}"
        stats = runner.process(
            archive,
            output,
            None,
            DAY,
            DAY,
            entity_catalog=runner.DEFAULT_TAXONOMY.with_name("EVENT-ENTITY-CATALOG.json"),
            documents_path=docs,
            documents_sha256=digest,
            cutoff_at=datetime(2026, 12, 18, hour, tzinfo=UTC),
        )
        assert stats["classification_states"] == {"CLASSIFIED": 2, "UNKNOWN": 1}
        assert not (output / "event_relevance.parquet").exists()
        manifest = json.loads((output / "manifest.json").read_bytes())
        assert manifest["mode"] == "retrospective"
        assert manifest["version"] == "event-classification-v2"
        assert manifest["profile_contract"] == "gdelt-event-profile-v1"
        assert manifest["event_time_precision"] == "day"
        assert manifest["documents_sha256"] == digest
        assert manifest["package_coverage"] == {
            "seen": ["20220615.export.CSV.zip"],
            "missing": [],
        }
        assert DOCUMENT_POLICY in manifest["policy_sha256"]
        with duckdb.connect() as db:
            for table in (
                "event_members",
                "event_classifications",
                "event_documents",
                "event_classification_claims",
            ):
                db.read_parquet(str(output / f"{table}.parquet")).create_view(table)
            assert db.execute("""
                SELECT event_code,cameo_root_code,event_base_code,actor1_id,actor2_id,
                  action_country,provider_added_day,tone,raw_goldstein,article_count,
                  reported_sources,mention_count,pit_eligible,published_at,source_taxonomy
                FROM event_members WHERE source_id=2
            """).fetchone() == (
                "010",
                "01",
                "010",
                None,
                None,
                "CA",
                date(2022, 6, 16),
                Decimal("-6.125000"),
                Decimal("-1.250"),
                5,
                4,
                7,
                False,
                None,
                "cameo-fixture",
            )
            assert db.execute("""
                SELECT domains, context_state, context_domains, observed_documents,
                  enriched_documents, country_state, currency_state, interaction_types
                FROM event_classifications c JOIN event_members m USING (event_id)
                WHERE m.source_id=2
            """).fetchone() == (
                [],
                "UNKNOWN" if hour == 12 else "AMBIGUOUS",
                [] if hour == 12 else ["economy", "economy.employment", "economy.trade"],
                1,
                hour - 12,
                "UNKNOWN",
                "UNKNOWN",
                ["statement"],
            )
            assert db.execute("""
                SELECT domains,associated_currencies,currency_state
                FROM event_classifications c JOIN event_members m USING(event_id)
                WHERE m.source_id=1
            """).fetchone() == (
                ["economy", "economy.sanctions", "politics", "politics.restrictive_measures"],
                [] if hour == 12 else ["CAD", "USD"],
                "UNKNOWN" if hour == 12 else "ASSOCIATED",
            )
            assert db.execute("""
                SELECT DISTINCT role,raw_value,rule_id FROM event_classification_claims
                WHERE label='USD'
            """).fetchall() == ([] if hour == 12 else [("actor1", "USA", "us-usd")])
            assert db.execute("SELECT count(*) FROM event_documents").fetchone() == (1,)
            assert db.execute("""
                SELECT DISTINCT document,gkg_package FROM event_classification_claims
                WHERE basis='DOCUMENT_CONTEXT'
            """).fetchall() == ([] if hour == 12 else [("2" * 64, "4" * 64)])


def test_document_permission_and_integrity(tmp_path, runner):
    path = tmp_path / "evidence.jsonl"
    digest = write_documents(path, evidence(gkg_policy="unknown"))
    now = datetime(2026, 12, 19, tzinfo=UTC)
    with pytest.raises(ValueError, match="INTEGRITY"):
        runner.read_document_evidence(path, "0" * 64, now)
    with pytest.raises(StoragePolicyError, match="GKG_POLICY"):
        runner.read_document_evidence(path, digest, now)
    digest = write_documents(path, evidence(gkg_package=None))
    with pytest.raises(ValueError, match="INVALID_LINEAGE"):
        runner.read_document_evidence(path, digest, now)


def test_catalog_competing_currency_associations(tmp_path, archive, runner):
    data = json.loads(runner.DEFAULT_TAXONOMY.with_name("EVENT-ENTITY-CATALOG.json").read_bytes())
    original = next(row for row in data["edges"] if row["id"] == "us-usd")
    data["edges"].append(
        original
        | dict(id="other-us", target=dict(kind="currency", key="OTHER"), strength="UNCERTAIN")
    )
    catalog = tmp_path / "catalog.json"
    catalog.write_text(EntityCatalog.model_validate(data).model_dump_json())
    out = tmp_path / "snapshot"
    runner.process(archive, out, None, DAY, DAY, entity_catalog=catalog)
    with duckdb.connect() as db:
        rows = db.execute(
            """
            SELECT DISTINCT associated_currencies,currency_state FROM read_parquet(?)
            WHERE currency_state='AMBIGUOUS' ORDER BY 1
        """,
            [str(out / "event_classifications.parquet")],
        ).fetchall()
    assert rows == [(["CAD", "OTHER", "USD"], "AMBIGUOUS"), (["OTHER", "USD"], "AMBIGUOUS")]


@pytest.mark.parametrize("domains", [("economy.trade",), ("economy", "economy")])
def test_taxonomy_requires_declared_ancestry(domains):
    with pytest.raises(ValueError, match="INVALID_HIERARCHY"):
        Taxonomy(version="test", domains=domains, cameo={}, themes={})


def test_explicit_legacy_mode_still_writes_original_artifacts(tmp_path, archive, runner):
    rules = runner.DEFAULT_TAXONOMY.with_name("EVENT-PROCESSOR-RULES.json")
    out = tmp_path / "legacy"
    stats = runner.process(archive, out, rules, DAY, DAY)
    manifest = json.loads((out / "manifest.json").read_bytes())
    assert manifest["version"] == "deterministic-event-v2"
    assert set(manifest["artifacts"]) == {
        "event_members.parquet",
        "event_profiles.parquet",
        "event_relevance.parquet",
    }
    assert sum(stats["relevance"].values()) == 3 * 8


def test_snapshot_cutoff_excludes_later_source_package(tmp_path, archive, runner):
    out = tmp_path / "too-early"
    with pytest.raises(ValueError, match="EVENT_NO_VERIFIED_INPUT"):
        runner.process(
            archive,
            out,
            None,
            DAY,
            DAY,
            cutoff_at=datetime(2026, 12, 18, 11, tzinfo=UTC),
        )
    assert not out.exists()


def test_audit_rules_preserve_ambiguity_and_require_same_member(runner):
    taxonomy = Taxonomy.model_validate_json(runner.DEFAULT_TAXONOMY.read_bytes())
    with duckdb.connect() as db:
        db.execute("""
            CREATE TABLE event_members AS
            SELECT *, DATE '2022-06-15' event_day, 'interaction' category,
              source AS source_identity, 'fingerprint' source_fingerprint,
              NULL::VARCHAR action_country
            FROM (VALUES
               ('a','a','051','USA','CAN','government','government'),
               ('b','b','051','USA','USA','government','government'),
               ('c','c','043',NULL,'CAN','government','government'),
               ('d','d1','043','USA','CAN','government',NULL),
               ('d','d2','043','USA','CAN',NULL,'government'),
               ('e','e','175',NULL,NULL,NULL,NULL),
               ('f','f','1821',NULL,NULL,NULL,NULL),
               ('g','g','203',NULL,NULL,NULL,NULL),
               ('h','h','173',NULL,NULL,NULL,NULL),
               ('i','i','057',NULL,NULL,NULL,NULL),
               ('j','j','115',NULL,NULL,NULL,NULL),
               ('k','k','081',NULL,NULL,NULL,NULL),
               ('l','l','055',NULL,NULL,NULL,NULL),
               ('m','m','051','USA',NULL,'government','government')
            ) t(event_id,source,event_code,actor1_country,actor2_country,actor1_kind,actor2_kind);
            CREATE TABLE event_profiles AS
            SELECT DISTINCT event_id, event_day, category,
              'feed' cohort, TIMESTAMPTZ '2026-12-18T12:00:00Z' available_at,
              []::VARCHAR[] countries, []::VARCHAR[] organizations
            FROM event_members;
        """)
        build_classifications(db, taxonomy, datetime(2026, 12, 19, tzinfo=UTC))
        assert dict(
            db.execute("""
            SELECT event_id,domains FROM event_classifications ORDER BY 1
        """).fetchall()
        ) == {
            "a": ["politics", "politics.institutional_contact"],
            "b": [],
            "c": ["politics", "politics.institutional_contact"],
            "d": [],
            "e": ["security", "security.violent_repression"],
            "f": ["security", "security.assault", "security.assault.sexual"],
            "g": ["security", "security.mass_violence"],
            "h": ["justice", "justice.enforcement"],
            "i": [],
            "j": ["justice", "justice.litigation"],
            "k": ["politics", "politics.administrative_restrictions"],
            "l": [],
            "m": [],
        }
        assert db.execute("""
            SELECT source_identity, raw_value, rule_id, source_field
            FROM event_classification_claims
            WHERE event_id='a' AND basis='ACTOR_RULE' AND label='politics.institutional_contact'
        """).fetchall() == [
            (
                "a",
                "051",
                "gov-cross-border-endorsement",
                "event_code,organization1_kind,organization2_kind,country1,country2",
            ),
        ]
