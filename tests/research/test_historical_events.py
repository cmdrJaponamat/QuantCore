"""Offline checks for GDELT version boundaries, grouping and calendar timestamps."""

from datetime import UTC, date, datetime, timedelta
from io import BytesIO
from zipfile import ZipFile

import pytest

from quantcore.core.artifacts import checked_zip_member
from quantcore.research.event_windows import (
    CalendarRevision,
    DailyReturn,
    calendar_as_of,
    daily_event_bins,
)
from quantcore.research.historical_events import (
    accepted_month,
    archive_lines,
    market_links,
    parse_event,
    parse_mention,
)


def test_events_map_country_without_assigning_response_direction():
    for v2, width, timestamp in ((False, 58, "20220601"), (True, 61, "20220601120000")):
        fields = [""] * width
        fields[0], fields[1], fields[7], fields[12], fields[26], fields[-2] = (
            "22",
            "20220601",
            "USA",
            "GOV",
            "130",
            timestamp,
        )
        event = parse_event(fields, v2=v2)
        assert event.category == "threat"
        assert event.assertion == "forward_looking_report"
        assert event.actor1_kind == "government"
        assert market_links(event, {"EUR/USD": ("EUR", "USA"), "EUR/JPY": ("EUR", "JPN")}) == (
            "EUR/USD",
        )
        assert ("T" in event.added) is v2
    with pytest.raises(ValueError, match="WIDTH"):
        parse_event(fields, v2=False)
    with pytest.raises(ValueError, match="OUTSIDE"):
        accepted_month("2023-01")


def test_mentions_use_document_and_confidence_not_publisher_and_raw_text_flag():
    fields = [""] * 16
    fields[0:6] = (
        "22",
        "20220601120000",
        "20220601121500",
        "1",
        "example.test",
        "https://example.test/one",
    )
    fields[10:12] = ("1", "85")
    first = parse_mention(fields)
    fields[5] = "https://example.test/two"
    second = parse_mention(fields)
    assert first.identity == second.identity == 22
    assert first.document_fingerprint != second.document_fingerprint
    assert first.confidence == 85 and first.mention_time > first.provider_first
    with pytest.raises(ValueError, match="ORDER"):
        fields[2] = "20220601110000"
        parse_mention(fields)


def test_archive_rejects_unexpected_member():
    output = BytesIO()
    with ZipFile(output, "w") as archive:
        archive.writestr("../bad.tsv", "one\ttwo\n")
    with pytest.raises(ValueError, match="ARCHIVE_SCHEMA"):
        tuple(archive_lines(output.getvalue(), "expected.tsv"))


def test_shared_zip_admission_preserves_member_name_and_size_constraints():
    output = BytesIO()
    with ZipFile(output, "w") as archive:
        archive.writestr("EVENTS.TSV", "one\ttwo\n")
    with ZipFile(output) as archive:
        with pytest.raises(ValueError, match="^STRICT$"):
            checked_zip_member(archive, "events.tsv", 8, error="STRICT")
        entry = checked_zip_member(archive, "events.tsv", 8, error="LIMIT", ignore_case=True)
        assert entry.file_size == 8
        with pytest.raises(ValueError, match="^LIMIT$"):
            checked_zip_member(archive, "events.tsv", 7, error="LIMIT", ignore_case=True)
    with ZipFile(output, "a") as archive:
        archive.writestr("extra.tsv", "")
    with ZipFile(output) as archive, pytest.raises(ValueError, match="^SINGLE$"):
        checked_zip_member(archive, "events.tsv", 8, error="SINGLE", ignore_case=True)


def test_calendar_versions_do_not_backdate_local_availability():
    receipt = datetime(2026, 12, 18, tzinfo=UTC)
    first = CalendarRevision(
        event_id="fed:test",
        revision=1,
        kind="schedule",
        scheduled_date=date(2022, 6, 1),
        official_date=date(2022, 5, 28),
        received_at=receipt,
        source_url="https://example.test",
        source_sha256="b" * 64,
        policy_id="frb-own-materials-public-domain",
    )
    second = first.model_copy(update={"revision": 2, "received_at": receipt + timedelta(days=1)})
    assert calendar_as_of((second, first), datetime(2022, 5, 30, tzinfo=UTC)) == {}
    assert calendar_as_of((second, first), receipt) == {"fed:test": first}
    assert calendar_as_of((first, second), receipt + timedelta(days=1)) == {"fed:test": second}
    assert first.directly_links("fx:ECB:EUR/USD")
    assert not first.directly_links("fx:ECB:EUR/JPY")


def test_day_only_release_on_cutoff_has_both_adjacent_windows_and_keeps_coevents():
    start, boundary, end = date(2022, 6, 9), date(2022, 6, 10), date(2022, 6, 13)
    returns = (
        DailyReturn(origin=start, end=boundary, log_return=0.1),
        DailyReturn(origin=boundary, end=end, log_return=-0.1),
    )
    assert daily_event_bins({"fed": boundary, "bls": boundary}, returns) == {
        (start, boundary): ("bls", "fed"),
        (boundary, end): ("bls", "fed"),
    }
