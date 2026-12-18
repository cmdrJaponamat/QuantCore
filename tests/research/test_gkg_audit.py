"""Structured GKG joins and audit methodology use only synthetic documents."""

from datetime import UTC, datetime, timedelta

import pytest

from quantcore.research.gkg_audit import assess, metrics, project_gkg, web_fingerprint


def test_exact_document_identity_and_allowlisted_metadata():
    url = "https://example.test/article"
    row = [""] * 27
    row[1], row[2], row[4] = "20220615181500", "1", url
    row[8] = "ECON_INFLATION,100;ECON_INFLATION,200;!!,300"
    row[10] = "1#United States#US#rest"
    row[14] = "Federal Reserve,20;Unconfigured organization,40"
    result = project_gkg(row, row[1], {"federal reserve"})
    assert result is not None
    assert result.fingerprint == web_fingerprint("1", url)
    assert result.fingerprint != web_fingerprint("1", url + "?x=1")
    assert web_fingerprint("2", url) is None
    assert web_fingerprint("1", "https://account:secret@example.test/item") is None
    assert result.themes == {"ECON_INFLATION"}
    assert result.countries == {"US"}
    assert result.institutions == {"federal reserve"}
    with pytest.raises(ValueError, match="SLOT"):
        project_gkg(row, "20220615180000", set())


def test_no_promotion_from_late_metadata_or_low_confidence():
    cutoff = datetime(2022, 6, 15, 18, 30, tzinfo=UTC)
    row = [""] * 27
    row[1], row[2], row[4] = "20220615181500", "1", "https://example.test/article"
    row[8], row[14] = "ECON_INFLATION,100", "Federal Reserve,20"
    doc = project_gkg(row, row[1], {"federal reserve"})
    opts = dict(
        min_confidence=60,
        accepted_themes={"ECON_INFLATION"},
        institutions={"federal reserve"},
        geography={"US"},
    )
    assert assess("LOW", 60, doc, cutoff, cutoff, **opts) == ("LOW", "LOW", "HIGH")
    assert assess("LOW", 59, doc, cutoff, cutoff, **opts) == ("LOW", "LOW", "LOW")
    assert assess("UNKNOWN", 90, doc, cutoff + timedelta(seconds=1), cutoff, **opts) == (
        "UNKNOWN",
        "UNKNOWN",
        "UNKNOWN",
    )
    assert assess("LOW", 60, doc, cutoff, cutoff - timedelta(minutes=20), **opts)[2] == "LOW"


def test_metrics_keep_unresolved_cases_and_undefined_denominators():
    outcome = metrics([(None, "HIGH"), (True, "UNKNOWN"), (False, "LOW"), (True, "HIGH")])
    assert outcome["precision"] == 1
    assert outcome["recall"] == 0.5
    assert outcome["f1"] == pytest.approx(2 / 3)
    assert outcome["unresolved"] == 0.25
    assert metrics([(False, "LOW")])["precision"] is None
