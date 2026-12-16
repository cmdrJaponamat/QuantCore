"""Shared interpretation of public HTTP response headers."""

from datetime import datetime, timedelta
from email.utils import parsedate_to_datetime


def parse_retry_after(header: str | None, received_at: datetime) -> timedelta | None:
    if header is None:
        return None
    try:
        if header.isascii() and header.isdecimal():
            return timedelta(seconds=int(header))
        retry_at = parsedate_to_datetime(header)
        if retry_at.tzinfo is None:
            return None
        return max(retry_at - received_at, timedelta(0))
    except (ValueError, OverflowError):
        return None
