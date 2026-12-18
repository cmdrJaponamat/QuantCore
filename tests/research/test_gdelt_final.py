from importlib import import_module
from pathlib import Path

import pytest


@pytest.fixture
def probe(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2]))
    return import_module("scripts.archive.final_gdelt_probe")


def test_projection_has_no_document_or_text(probe):
    row = [""] * 27
    row[4] = "https://example.org/secret"
    row[8] = "EVENT,34;EVENT,45"
    row[10] = "1#Place#US#0"
    row[12] = "Example Person,14"
    row[14] = "Example Bank,27"
    row[17] = "wc:50,c1.1:12"
    item = probe.project(row)
    assert item == dict(
        themes=["EVENT"],
        locations=["US"],
        persons=["Example Person"],
        organizations=["Example Bank"],
        gcam={"wc": "50", "c1.1": "12"},
    )


def test_exact_join_and_collision(probe):
    slot = "20200101000000"
    url = "https://example.org/"
    fp = probe.web_fingerprint("1", url)
    row = dict(event_day="2020-01-01", slot=slot, source_id=7, doc=fp)
    m = ["7", slot, slot, "1", "example.org", url] + ["1"] * 10
    g = [""] * 27
    g[1], g[2], g[4] = slot, "1", url

    def get(stamp, stage):
        return [m] if stage == "B" else [g, g[:8] + ["OTHER,2"] + g[9:]]

    assert probe.lookup(row, {}, get, None)["docs"] == {fp: None}
    assert not probe.lookup(dict(row, source_id=8), {}, get, None)["hits"]


def test_private_review_must_be_complete_and_unique(probe):
    ratings = import_module("scripts.archive.score_gdelt_probe").ratings
    assert ratings("1u 3l", {1, 3}) == {1: "u", 3: "l"}
    for bad in ["1u", "1u 3l 3l", "1u 3?"]:
        with pytest.raises(ValueError):
            ratings(bad, {1, 3})
