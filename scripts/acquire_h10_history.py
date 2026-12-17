"""Bounded audit of Board H.10 releases; raw pages stay outside Git."""

import argparse
import hashlib
import json
import re
import resource
import time
from datetime import UTC, date, datetime, timedelta
from email.utils import parsedate_to_datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import httpx

from quantcore.adapters.h10.parser import (
    _COLUMN,
    _MONTH,
    _legacy_table,
    _ReleaseHTML,
    parse_release,
)

BASE = "https://www.federalreserve.gov/releases/h10/"
PAIRS = {
    "EUR/USD": ("EMU MEMBERS", "EURO", True),
    "GBP/USD": ("UNITED KINGDOM", "POUND", True),
    "USD/JPY": ("JAPAN", "YEN", False),
    "USD/CHF": ("SWITZERLAND", "FRANC", False),
    "AUD/USD": ("AUSTRALIA", "DOLLAR", True),
    "USD/CAD": ("CANADA", "DOLLAR", False),
}
EASTERN = ZoneInfo("America/New_York")
NETWORK_LIMIT = 1024**3
STAGING_LIMIT = 500 * 1024**2


def dates_in_page(body: bytes, release: date) -> tuple[date, ...]:
    html = _ReleaseHTML()
    html.feed(body.decode("utf-8-sig"))
    html.close()
    table = next(
        (table for table in html.tables if table and table[0][:2] == ["COUNTRY", "CURRENCY"]),
        None,
    )
    if table is None:
        table = _legacy_table("".join(html.pre), "EMU MEMBERS")
    if not table:
        raise ValueError("missing_rate_table")
    result = []
    for label in table[0][2:]:
        match = _COLUMN.fullmatch(label)
        if match is None:
            raise ValueError("unexpected_date_column")
        month, day = _MONTH[match[1]], int(match[2])
        year = release.year - (month > release.month)
        result.append(date(year, month, day))
    if not 1 <= len(result) <= 7 or result != sorted(result) or result[-1] > release:
        raise ValueError("unexpected_observation_dates")
    return tuple(result)


def run(output: Path, year: int) -> dict:
    project_root = Path(__file__).resolve().parents[1]
    if output == project_root or project_root in output.parents:
        raise ValueError("raw_files_must_stay_outside_git")
    output.mkdir(parents=True, exist_ok=True)
    start = time.monotonic()
    network_bytes = 0
    entries = []
    with httpx.Client(timeout=20, follow_redirects=False) as client:
        index_url = f"{BASE}{year}.htm"
        index = client.get(index_url)
        index.raise_for_status()
        network_bytes += len(index.content)
        releases = sorted(set(re.findall(rf'href="({year}[0-9]{{4}})/"', index.text)))
        if not 45 <= len(releases) <= 55:
            raise ValueError("unexpected_release_calendar")
        for release_id in releases:
            release = date.fromisoformat(f"{release_id[:4]}-{release_id[4:6]}-{release_id[6:]}")
            url = f"{BASE}{release_id}/"
            path = output / f"{release_id}.html"
            meta_path = output / f"{release_id}.json"
            if path.exists() and meta_path.exists():
                body = path.read_bytes()
                meta = json.loads(meta_path.read_text())
                if hashlib.sha256(body).hexdigest() != meta["sha256"]:
                    raise ValueError("checkpoint_checksum_mismatch")
                last_modified = meta["last_modified"]
            else:
                response = client.get(url)
                response.raise_for_status()
                if response.headers.get("content-type", "").split(";")[0] != "text/html":
                    raise ValueError("unexpected_content_type")
                body = response.content
                network_bytes += len(body)
                if network_bytes > NETWORK_LIMIT or len(body) > 512 * 1024:
                    raise ValueError("network_or_page_budget_exceeded")
                last_modified = response.headers["last-modified"]
                meta = {
                    "url": url,
                    "sha256": hashlib.sha256(body).hexdigest(),
                    "last_modified": last_modified,
                    "bytes": len(body),
                }
                time.sleep(0.5)
            if (
                sum(item.stat().st_size for item in output.iterdir() if item.is_file()) + len(body)
                > STAGING_LIMIT
            ):
                raise ValueError("staging_budget_exceeded")
            dates = dates_in_page(body, release)
            values = {
                pair: parse_release(
                    body, release, dates, country=country, unit=unit, usd_per_currency=direction
                )
                for pair, (country, unit, direction) in PAIRS.items()
            }
            modified = parsedate_to_datetime(last_modified).astimezone(EASTERN)
            if modified.date() < release:
                raise ValueError("last_modified_before_release")
            # Last-Modified is evidence for current bytes only, never original publication.
            available_at = datetime.combine(
                modified.date() + timedelta(days=1), datetime.min.time(), EASTERN
            ).astimezone(UTC)
            if not path.exists():
                path.write_bytes(body)
                meta_path.write_text(json.dumps(meta, indent=2) + "\n")
            entries.append(
                {
                    **meta,
                    "release": release.isoformat(),
                    "dates": [d.isoformat() for d in dates],
                    "available_at": available_at.isoformat(),
                    "lag_days": (modified.date() - release).days,
                    "slots": sum(len(v) for v in values.values()),
                    "missing": sum(x is None for v in values.values() for x in v),
                }
            )
    result = {
        "year": year,
        "index_url": index_url,
        "index_sha256": hashlib.sha256(index.content).hexdigest(),
        "releases": len(entries),
        "network_bytes": network_bytes,
        "source_bytes": sum(x["bytes"] for x in entries),
        "staging_bytes": sum(p.stat().st_size for p in output.iterdir() if p.is_file()),
        "slots": sum(x["slots"] for x in entries),
        "missing": sum(x["missing"] for x in entries),
        "late_versions": sum(x["lag_days"] > 14 for x in entries),
        "max_lag_days": max(x["lag_days"] for x in entries),
        "wall_seconds": time.monotonic() - start,
        "peak_rss_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        "cpu_seconds": sum(
            (
                resource.getrusage(resource.RUSAGE_SELF).ru_utime,
                resource.getrusage(resource.RUSAGE_SELF).ru_stime,
            )
        ),
        "manifest": entries,
    }
    (output / "audit.json").write_text(json.dumps(result, indent=2) + "\n")
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--year", type=int, default=2010)
    args = parser.parse_args()
    print(json.dumps(run(args.output.resolve(), args.year), indent=2))


if __name__ == "__main__":
    main()
