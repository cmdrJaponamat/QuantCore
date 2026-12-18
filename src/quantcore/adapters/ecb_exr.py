"""Source format and request handling shared by ECB EXR collectors."""

import csv
import time
from collections.abc import Callable
from datetime import date
from decimal import Decimal, InvalidOperation
from io import StringIO

import httpx

CURRENCIES = ("USD", "GBP", "JPY", "CHF", "AUD", "CAD", "NZD", "SEK")
URL = "https://data-api.ecb.europa.eu/service/data/EXR/D." + "+".join(CURRENCIES) + ".EUR.SP00.A"
MAX_RESPONSE = 2 * 1024**2
MAX_STAGING = 500 * 1024**2
RETROSPECTIVE_POLICY_ID = "ecb-own-exr-retrospective-20261217-v1"
CSV_HEADERS = {"Accept": "text/csv", "Connection": "close"}

_REQUIRED_FIELDS = {
    "KEY",
    "FREQ",
    "CURRENCY",
    "CURRENCY_DENOM",
    "EXR_TYPE",
    "EXR_SUFFIX",
    "TIME_PERIOD",
    "OBS_VALUE",
    "OBS_STATUS",
    "SOURCE_AGENCY",
}


def parse_exr(
    raw: bytes,
    accepts_date: Callable[[date], bool],
    *,
    series_error: str,
    status_error: str,
    empty_error: str = "missing_currency",
) -> tuple[tuple[str, str, str | None, str], ...]:
    reader = csv.DictReader(StringIO(raw.decode("utf-8-sig")))
    if not _REQUIRED_FIELDS <= set(reader.fieldnames or ()):
        raise ValueError("unexpected_ecb_schema")
    rows = []
    seen = set()
    for row in reader:
        currency = row["CURRENCY"]
        day = date.fromisoformat(row["TIME_PERIOD"])
        if (
            currency not in CURRENCIES
            or row["KEY"] != f"EXR.D.{currency}.EUR.SP00.A"
            or row["FREQ"] != "D"
            or row["CURRENCY_DENOM"] != "EUR"
            or row["EXR_TYPE"] != "SP00"
            or row["EXR_SUFFIX"] != "A"
            or row["SOURCE_AGENCY"] != "4F0"
            or not accepts_date(day)
        ):
            raise ValueError(series_error)
        if (currency, day) in seen:
            raise ValueError("duplicate_observation")
        seen.add((currency, day))
        value = None
        if row["OBS_VALUE"]:
            try:
                value = Decimal(row["OBS_VALUE"])
            except InvalidOperation as exc:
                raise ValueError("invalid_rate") from exc
            if not value.is_finite() or value <= 0:
                raise ValueError("invalid_rate")
        status = row["OBS_STATUS"]
        if (status == "A") != (value is not None) or status not in {"A", "H"}:
            raise ValueError(status_error)
        rows.append((currency, day.isoformat(), str(value) if value is not None else None, status))
    if not rows:
        raise ValueError(empty_error)
    if {currency for currency, _ in seen} != set(CURRENCIES):
        raise ValueError("missing_currency")
    return tuple(rows)


def csv_body(response: httpx.Response) -> bytes:
    response.raise_for_status()
    if response.headers.get("content-type", "").split(";")[0] != "text/csv":
        raise ValueError("unexpected_content_type")
    return response.content


def download_csv(request: Callable[[], httpx.Response]) -> tuple[bytes, httpx.Response]:
    """Apply the standalone ECB import commands' retry policy."""
    for attempt in (1, 2):
        try:
            response = request()
            return csv_body(response), response
        except (httpx.RequestError, httpx.HTTPStatusError):
            time.sleep(2 * attempt)
    response = request()
    return csv_body(response), response
