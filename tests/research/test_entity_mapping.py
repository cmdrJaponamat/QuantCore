"""Time, provenance and relevance regressions for structured entity paths."""

from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import duckdb
import pytest

from quantcore.research.entity_mapping import Entity, EntityCatalog, EntityMapper
from quantcore.research.entity_profile_mapping import apply_mapping
from quantcore.research.gkg_audit import reference_url_key

CATALOG = Path(__file__).resolve().parents[2] / "docs/research/EVENT-ENTITY-CATALOG.json"
EVENT_DAY = date(2022, 6, 15)
FED = Entity(kind="central_bank", key="org:federal-reserve")
USD = "fx:ecb:reference:EUR/USD"


def mapper():
    return EntityMapper(EntityCatalog.model_validate_json(CATALOG.read_bytes()))


def test_relevance_requires_verified_actor_and_topic_for_high():
    graph = mapper()
    opts = dict(
        instrument=USD,
        evidence=(FED,),
        observed_on=EVENT_DAY,
        cutoff=graph.catalog.released_at,
        baseline="LOW",
    )
    assert graph.assess(**opts).level == "POTENTIAL"
    assert graph.assess(**opts, verified_actors=frozenset({FED})).level == "POTENTIAL"
    strong = graph.assess(
        **opts, verified_actors=frozenset({FED}), topics=frozenset({"monetary-policy-decision"})
    )
    assert strong.level == "HIGH"
    assert strong.edge_ids
    assert (
        graph.assess(**(opts | {"cutoff": graph.catalog.released_at - timedelta(seconds=1)})).level
        == "LOW"
    )
    assert (
        graph.assess(
            **(opts | {"cutoff": graph.catalog.released_at - timedelta(seconds=1)}),
            retrospective=True,
        ).level
        == "POTENTIAL"
    )


def test_commodity_to_equity_does_not_backdate_and_preserves_legacy():
    graph = mapper()
    opts = dict(
        instrument="equity:xnys:XOM",
        evidence=(Entity(kind="commodity", key="crude-oil"),),
        cutoff=graph.catalog.released_at,
        baseline="LOW",
    )
    assert graph.assess(**opts, observed_on=EVENT_DAY).level == "LOW"
    result = graph.assess(**opts, observed_on=date(2025, 6, 1))
    assert result.level == "POTENTIAL"
    assert result.edge_ids == ("oil-xom", "xom-listed")
    assert graph.assess(**(opts | {"baseline": "HIGH"}), observed_on=EVENT_DAY).level == "HIGH"


def test_aliases_are_exact_and_theme_gated():
    graph = mapper()
    assert graph.document_entities(["US"], ["federal reserve"], []) == ()
    entities = graph.document_entities(["US"], ["mention of federal reserve"], ["ECON_INFLATION"])
    assert entities == (Entity(kind="country", key="USA"),)


def test_duckdb_exposes_paths_and_keeps_cutoff_and_row_count():
    graph = mapper()
    with duckdb.connect() as db:
        db.execute("""
            CREATE TABLE event_profiles AS SELECT 'e1' event_id, ['USA'] countries,
              []::VARCHAR[] currencies, []::VARCHAR[] organizations, []::VARCHAR[] sectors,
              'statement' category, DATE '2022-06-15' event_day
        """)
        db.execute(
            """
            CREATE TABLE event_relevance AS SELECT 'e1' event_id, ? instrument, 'LOW' level,
              'NO_RULE_MATCH' reason
        """,
            [USD],
        )
        apply_mapping(db, graph, graph.catalog.released_at - timedelta(seconds=1))
        assert db.execute("SELECT level FROM event_relevance").fetchall() == [("LOW",)]
        apply_mapping(db, graph, graph.catalog.released_at)
        assert db.execute(
            "SELECT level, reason, mapping_edge_ids FROM event_relevance"
        ).fetchall() == [("POTENTIAL", "STRUCTURED_RELATION", ["us-usd", "usd-eurusd"])]


def test_audit_url_equivalence_keeps_semantic_parameters():
    url = "https://bank.test/release?id=7"
    assert reference_url_key(url) == reference_url_key(
        "http://bank.test/release/?id=7&utm_source=x"
    )
    assert reference_url_key(url) != reference_url_key("https://bank.test/release?id=8")
    assert reference_url_key("https://user:pwd@bank.test") is None


def test_active_interval_excludes_end_date():
    source = mapper().catalog
    edge = next(link for link in source.edges if link.id == "gbp-eurgbp")
    bounded = edge.model_copy(update={"valid_until": date(2022, 6, 15)})
    graph = EntityMapper(source.model_copy(update={"edges": (bounded,)}))
    opts = dict(
        instrument="fx:ecb:reference:EUR/GBP",
        evidence=(Entity(kind="currency", key="GBP"),),
        cutoff=datetime(2026, 12, 19, tzinfo=UTC),
        baseline="LOW",
    )
    assert graph.assess(**opts, observed_on=date(2022, 6, 14)).level == "POTENTIAL"
    assert graph.assess(**opts, observed_on=EVENT_DAY).level == "LOW"
    with pytest.raises(ValueError, match="OVERLAPPING"):
        EntityCatalog(
            version="overlap",
            released_at=source.released_at,
            edges=(edge, edge.model_copy(update={"id": "copy"})),
        )


def test_review_sampling_never_crosses_event_or_document(tmp_path, monkeypatch):
    from importlib import import_module

    monkeypatch.syspath_prepend(str(CATALOG.parents[2]))
    audit = import_module("scripts.archive.audit_entity_relevance")
    rows = [
        {
            "event": event,
            "doc": doc,
            "scope": "EUR/USD",
            "split": split,
            "new_levels": ["LOW", "LOW", "LOW"],
        }
        for split, event, doc in [
            ("development", 7, "duplicate"),
            ("check", 7, "duplicate"),
            ("development", 1, "same-story"),
            ("check", 2, "same-story"),
            ("development", 11, "a"),
            ("development", 12, "b"),
            ("check", 21, "c"),
            ("check", 22, "d"),
        ]
    ]
    chosen = audit.stratify(rows, 2)
    assert {row["event"] for row in chosen} == {11, 12, 21, 22}
    assert len({row["review_id"] for row in chosen}) == 4
    stats = audit.score(chosen, {})
    assert stats["check"]["graph"]["unresolved"] == 1
