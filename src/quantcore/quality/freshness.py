"""Shared freshness rule for ingestion and read-only inspection."""

from datetime import datetime, timedelta

from quantcore.quality.models import Freshness, QualitySettings


def classify_freshness(
    settings: QualitySettings,
    *,
    now: datetime,
    observed: datetime | None,
    cadence: timedelta | None,
) -> Freshness:
    if any(session.start <= now < session.end for session in settings.closed_sessions):
        return Freshness.NO_UPDATE_EXPECTED
    cadence = settings.expected_interval or cadence
    threshold = settings.stale_after or (2 * cadence if cadence else None)
    if observed is None or observed > now or threshold is None:
        return Freshness.UNKNOWN
    return Freshness.STALE if now - observed > threshold else Freshness.FRESH
