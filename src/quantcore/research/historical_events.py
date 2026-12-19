"""Conservative retrospective event projections and immutable archive versions."""

import re
from collections.abc import Iterator
from datetime import UTC, date, datetime
from hashlib import sha256
from io import BytesIO, TextIOWrapper
from typing import NamedTuple
from zipfile import ZipFile

from quantcore.adapters.gdelt_pilot import SLOT_FORMAT
from quantcore.core.artifacts import checked_zip_member

MAX_EXPANDED = 160 * 1024**2
TAXONOMY = "cameo-root-research-v1"
MENTION_IDENTIFIER = 5
MENTION_CONFIDENCE = 11
ROOTS = {
    "01": "statement",
    "02": "appeal",
    "03": "intent",
    "04": "consultation",
    "05": "diplomacy",
    "06": "cooperation",
    "07": "aid",
    "08": "concession",
    "09": "investigation",
    "10": "demand",
    "11": "disapproval",
    "12": "rejection",
    "13": "threat",
    "14": "protest",
    "15": "force_posture",
    "16": "reduced_relations",
    "17": "coercion",
    "18": "assault",
    "19": "fight",
    "20": "mass_violence",
}
# Actor type codes are categories, not names of organizations.
ORG_ASSOCIATIONS = {"GOV": "government", "MIL": "military", "BUS": "business", "IGO": "igo"}
RELEVANCE_TYPES = frozenset(
    {
        "statement",
        "intent",
        "cooperation",
        "threat",
        "protest",
        "force_posture",
        "reduced_relations",
        "coercion",
        "assault",
        "fight",
        "mass_violence",
    }
)


class EventRow(NamedTuple):
    identity: int
    day: str
    added: str
    code: str
    category: str
    assertion: str
    actor1_country: str | None
    actor2_country: str | None
    actor1_kind: str | None
    actor2_kind: str | None
    geography_quality: str


class MentionRow(NamedTuple):
    identity: int
    mention_time: str
    provider_first: str
    document_fingerprint: str
    confidence: int | None


def _stamp(value: str, *, precise: bool) -> str:
    if re.fullmatch(r"[0-9]{14}" if precise else r"[0-9]{8}", value) is None:
        raise ValueError("GDELT_TIME_FORMAT")
    stamp = datetime.strptime(value, SLOT_FORMAT if precise else "%Y%m%d")
    return stamp.replace(tzinfo=UTC).isoformat() if precise else stamp.date().isoformat()


def _country(value: str) -> str | None:
    return value if re.fullmatch(r"[A-Z]{3}", value) else None


def _identity(value: str) -> int:
    if re.fullmatch(r"[1-9][0-9]{0,17}", value) is None:
        raise ValueError("GDELT_ID")
    return int(value)


def parse_event(fields: list[str], *, v2: bool) -> EventRow:
    if len(fields) != (61 if v2 else 58):
        raise ValueError("GDELT_EVENTS_WIDTH")
    day, added = _stamp(fields[1], precise=False), _stamp(fields[-2], precise=v2)
    if day > added[:10] or re.fullmatch(r"[0-9]{2,4}", fields[26]) is None:
        raise ValueError("GDELT_EVENT_FIELDS")
    root = fields[26][:2]
    category = ROOTS.get(root, "unknown")
    assertion = (
        "forward_looking_report"
        if root in {"02", "03", "10", "13"}
        else "statement_report"
        if root == "01"
        else "reported_event"
    )
    first, second = _country(fields[7]), _country(fields[17])
    return EventRow(
        _identity(fields[0]),
        day,
        added,
        fields[26],
        category,
        assertion,
        first,
        second,
        ORG_ASSOCIATIONS.get(fields[12]),
        ORG_ASSOCIATIONS.get(fields[22]),
        "two_actor_countries"
        if first and second
        else "one_actor_country"
        if first or second
        else "unknown",
    )


def parse_mention(fields: list[str]) -> MentionRow:
    if len(fields) != 16 or not fields[MENTION_IDENTIFIER]:
        raise ValueError("GDELT_MENTIONS_WIDTH")
    first, mention = _stamp(fields[1], precise=True), _stamp(fields[2], precise=True)
    if first > mention:
        raise ValueError("GDELT_MENTION_ORDER")
    confidence = int(fields[MENTION_CONFIDENCE]) if fields[MENTION_CONFIDENCE] else None
    if confidence is not None and not 0 <= confidence <= 100:
        raise ValueError("GDELT_MENTION_CONFIDENCE")
    return MentionRow(
        _identity(fields[0]),
        mention,
        first,
        sha256(fields[MENTION_IDENTIFIER].encode()).hexdigest(),
        confidence,
    )


def archive_lines(body: bytes, member: str, *, monthly: bool = False) -> Iterator[list[str]]:
    with ZipFile(BytesIO(body)) as archive:
        entry = checked_zip_member(
            archive,
            member,
            2_000_000_000 if monthly else MAX_EXPANDED,
            error="GDELT_ARCHIVE_SCHEMA",
            ignore_case=monthly,
        )
        # No files extracted; encoded fields are used only for the allowlisted projection.
        with archive.open(entry) as blob, TextIOWrapper(blob, encoding="utf-8") as lines:
            for line in lines:
                yield line.rstrip("\r\n").split("\t")


def market_links(event: EventRow, mapping: dict[str, tuple[str, ...]]) -> tuple[str, ...]:
    """Cross-reference country and controlled organization categories without response signs."""
    if event.category not in RELEVANCE_TYPES:
        return ()
    actors = {event.actor1_country, event.actor2_country}
    # EUR is the supranational actor code or a euro-area country in the configured crosswalk.
    return tuple(market for market, codes in mapping.items() if not actors.isdisjoint(codes))


def accepted_month(value: str) -> date:
    month = date.fromisoformat(value + "-01")
    if not date(2013, 4, 1) <= month < date(2023, 1, 1):
        raise ValueError("OUTSIDE_DAILY_RESEARCH_PERIOD")
    return month
