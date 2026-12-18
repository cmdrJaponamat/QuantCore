"""Synthetic tests for the isolated EUR/USD audit."""

from collections import Counter
from datetime import date
from importlib import import_module
from pathlib import Path

import pytest

from quantcore.research.entity_mapping import EntityCatalog, EntityMapper
from quantcore.research.expert_relevance import ResearchRules, report, screen

ROOT = Path(__file__).resolve().parents[2]
RULES = ResearchRules.model_validate_json(
    (ROOT / "docs/research/EXPERT-EURUSD-V1.json").read_bytes()
)
DAY = date(2018, 1, 1)
NONE = (None, None)


def test_relevance_is_conditional_on_both_roles_and_actors():
    parties = ("USA", "NZL")
    assert screen(RULES, DAY, "040", parties, NONE).level == "LOW"
    assert screen(RULES, DAY, "040", parties, ("government", None)).reason == "OFFICIAL_CONTACT"
    assert screen(RULES, DAY, "061", ("USA", None), NONE).level == "UNKNOWN"
    assert screen(RULES, DAY, "061", parties, NONE).level == "POTENTIAL"
    assert screen(RULES, DAY, "061", NONE, NONE).level == "UNKNOWN"
    assert screen(RULES, DAY, "---", parties, NONE).level == "UNKNOWN"


def test_date_bound_membership_and_indirect_risk():
    parties = ("LTU", "NZL")
    assert screen(RULES, date(2014, 12, 31), "061", parties, NONE).level == "LOW"
    assert screen(RULES, date(2015, 1, 1), "061", parties, NONE).level == "POTENTIAL"
    for pair in [("TWN", "CHN"), ("CHN", "TWN")]:
        assert screen(RULES, DAY, "130", pair, NONE).reason == "CROSS_BORDER_STRESS"
        assert screen(RULES, DAY, "010", pair, NONE).level == "LOW"


def test_unknown_reference_does_not_create_false_positive():
    stats = report(
        ["HIGH", "POTENTIAL", "LOW", "UNKNOWN", "LOW"],
        ["UNKNOWN", "HIGH", "POTENTIAL", "POTENTIAL", "UNKNOWN"],
    )
    assert stats["tp"] == stats["fp"] == stats["fn"] == stats["abstain_low"] == 1
    assert stats["precision"] == stats["recall"] == stats["f1"] == 0.5
    assert stats["unknown_share"] == 0.4
    assert report(["UNKNOWN"], ["LOW"])["f1"] is None
    with pytest.raises(ValueError):
        report(["LOW"], [])


def test_temporal_quota_and_duplicate_key(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT))
    sampler = import_module("scripts.archive.sample_expert_events")
    rows = list(sampler.schedule())
    assert len({day for _, day, _ in rows}) == 1000
    assert max(day for _, day, _ in rows) < date(2023, 1, 1)
    for i in range(0, 1000, 10):
        assert Counter(s for _, _, s in rows[i : i + 10]) == Counter(r=5, e=2, p=2, u=1)

    def event(a, b, code):
        return dict(
            country1=a,
            country2=b,
            event_code=code,
            organization1_kind=None,
            organization2_kind=None,
        )

    assert sampler.signature(event("X", "Y", "042")) == sampler.signature(event("Y", "X", "043"))


def test_replay_prior_entity_graph_and_challenger(monkeypatch, tmp_path):
    monkeypatch.syspath_prepend(str(ROOT))
    scoring = import_module("scripts.archive.score_expert_events")
    mapper = EntityMapper(EntityCatalog.model_validate_json(scoring.CATALOG.read_bytes()))
    example = dict(
        country1="USA",
        country2=None,
        organization1_kind=None,
        organization2_kind=None,
        event_day="2018-01-01",
        category="statement",
        event_code="010",
    )
    assert scoring.compare(example, mapper, RULES)[:2] == ("POTENTIAL", "UNKNOWN")
    (tmp_path / "freeze.json").write_text("{}")
    with pytest.raises(ValueError, match="EXPERT_LOCK_CHANGED"):
        scoring.verify(tmp_path)


def test_projection_only_keeps_blinded_document_attributes(monkeypatch, tmp_path):
    import json

    monkeypatch.syspath_prepend(str(ROOT))
    sampler = import_module("scripts.archive.sample_expert_events")
    f = tmp_path / "example.json"
    f.write_text(
        json.dumps(
            [
                dict(
                    scope="EUR/USD",
                    date=str(DAY),
                    matched=True,
                    group=[str(DAY), "010", "AAA", None, None, None],
                    event=123,
                    category="statement",
                    doc="synthetic",
                    themes=[],
                    institutions=[],
                    document_geo=[],
                    confidence=99,
                    slot="20180101000000",
                    levels=["HIGH"],
                    reaction=1,
                    split="old",
                )
            ]
        )
    )
    (result,) = sampler.joined(f, DAY)
    assert result["confidence"] == 99
    assert not result.keys() & {"levels", "reaction", "split"}
