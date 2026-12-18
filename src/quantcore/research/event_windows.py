"""Versioned release evidence and market event windows for exploratory research."""

from bisect import bisect_right
from collections import defaultdict
from datetime import date, datetime
from decimal import Decimal
from typing import Annotated, Literal

from pydantic import Field, StringConstraints, model_validator

from quantcore.core.models import DomainModel, Id, Instant

PUBLISHER_CONTEXT = {
    "frb-own-materials-public-domain": ("fed:board", "USD"),
    "bls-own-statistics-public-domain": ("us:bls", "USD"),
    "bea-own-statistics-public-domain": ("us:bea", "USD"),
    "ecb-own-releases-attribution": ("eu:ecb", "EUR"),
}


class CalendarRevision(DomainModel):
    event_id: Id
    revision: Annotated[int, Field(ge=1)]
    kind: Literal["schedule", "actual", "official_projection", "consensus"]
    official_date: date
    scheduled_date: date | None = None
    scheduled_at: Instant | None = None
    effective_date: date | None = None
    official_published_at: Instant | None = None
    received_at: Instant
    source_url: str
    source_sha256: Annotated[str, StringConstraints(pattern=r"^[a-f0-9]{64}$")]
    policy_id: Id
    indicator_period: str | None = None
    unit: str | None = None
    actual: Decimal | None = None
    expected: Decimal | None = None
    previous_as_published: Decimal | None = None

    @model_validator(mode="after")
    def check_lineage(self):
        if (
            self.official_published_at is not None
            and self.official_published_at > self.received_at
            or self.kind != "actual"
            and self.actual is not None
            or self.kind not in {"official_projection", "consensus"}
            and self.expected is not None
        ):
            raise ValueError("EVENT_REVISION_LINEAGE")
        return self

    def publisher_context(self) -> tuple[str, str] | None:
        return PUBLISHER_CONTEXT.get(self.policy_id)

    def directly_links(self, instrument: str) -> bool:
        context = self.publisher_context()
        return context is not None and context[1] in instrument.rsplit(":", 1)[-1].split("/")

    @property
    def available_at(self) -> datetime:
        return self.received_at


def calendar_as_of(events: tuple[CalendarRevision, ...], cutoff: datetime) -> dict:
    if cutoff.utcoffset() is None:
        raise ValueError("EVENT_CUTOFF_TIMEZONE")
    result = {}
    seen = set()
    for row in sorted(events, key=lambda x: (x.event_id, x.revision)):
        key = row.event_id, row.revision
        if key in seen:
            raise ValueError("EVENT_REVISION_DUPLICATE")
        seen.add(key)
        if row.available_at <= cutoff:
            result[row.event_id] = row
    return result


class DailyReturn(DomainModel):
    origin: date
    end: date
    log_return: float

    @model_validator(mode="after")
    def check_window(self):
        if self.end <= self.origin:
            raise ValueError("EVENT_RETURN_ORDER")
        return self


def daily_event_bins(
    releases: dict[str, date],
    returns: tuple[DailyReturn, ...],
) -> dict[tuple[date, date], tuple[str, ...]]:
    """Retrospective day-only matching, never resolve the intraday ordering."""
    windows = sorted(returns, key=lambda row: row.origin)
    ends = [row.end for row in windows]
    if any(left.end > right.origin for left, right in zip(windows, windows[1:], strict=False)):
        raise ValueError("EVENT_OVERLAPPING_WINDOWS")
    result = defaultdict(list)
    for identity, day in sorted(releases.items()):
        index = bisect_right(ends, day)
        # Equality to either boundary is ambiguous on the day-only clock.
        for candidate in windows[max(0, index - 1) : index + 1]:
            if candidate.origin <= day <= candidate.end:
                result[candidate.origin, candidate.end].append(identity)
    return {window: tuple(ids) for window, ids in result.items()}
