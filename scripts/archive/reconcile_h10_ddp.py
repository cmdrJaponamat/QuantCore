"""Compare a staged H.10 year with a saved Board DDP daily-rates CSV."""

import argparse
import csv
import hashlib
import html
import json
import re
from collections import Counter
from datetime import date
from decimal import Decimal
from pathlib import Path

import httpx

from quantcore.adapters.h10.parser import parse_release
from scripts.archive.acquire_h10_history import PAIRS

COLUMNS = {
    "EUR/USD": "RXI$US_N.B.EU",
    "GBP/USD": "RXI$US_N.B.UK",
    "USD/JPY": "RXI_N.B.JA",
    "USD/CHF": "RXI_N.B.SZ",
    "AUD/USD": "RXI$US_N.B.AL",
    "USD/CAD": "RXI_N.B.CA",
}
DDP_URL = (
    "https://www.federalreserve.gov/datadownload/Download.aspx?filetype=csv"
    "&label=include&lastobs=10&layout=seriescolumn&rel=H10"
    "&series=60f32914ab61dfab590e0e470153e3ae&type=package"
)


def download_ddp(path: Path) -> None:
    """Fetch Board's own daily-rates package; 5000 rows cover 2010 onward."""
    with httpx.Client(timeout=30, follow_redirects=True) as client:
        page = client.get(DDP_URL)
        page.raise_for_status()
        fields = dict(
            (html.unescape(name), html.unescape(value))
            for name, value in re.findall(
                r'<input[^>]*type="hidden"[^>]*name="([^"]+)"[^>]*value="([^"]*)"',
                page.text,
            )
        )
        if not {"__VIEWSTATE", "__EVENTVALIDATION"} <= fields.keys():
            raise ValueError("unexpected_ddp_form")
        fields["btnDownloadFile"] = "Download file"
        response = client.post(DDP_URL, data=fields)
        response.raise_for_status()
        url = str(response.url).replace("lastobs=10", "lastobs=5000")
        data = client.get(url)
        data.raise_for_status()
        if data.headers.get("content-type", "").split(";")[0] != "text/csv":
            raise ValueError("unexpected_ddp_response")
        if len(data.content) > 5 * 1024**2:
            raise ValueError("ddp_budget_exceeded")
        path.write_bytes(data.content)


def reconcile(folder: Path, ddp_path: Path) -> dict:
    audit = json.loads((folder / "audit.json").read_text())
    with ddp_path.open(newline="") as handle:
        rows = list(csv.reader(handle))
    header = rows[5]
    indexes = {pair: header.index(code) for pair, code in COLUMNS.items()}
    ddp = {row[0]: row for row in rows[6:]}
    mismatches = Counter()
    by_pair = Counter()
    by_observation_date = Counter()
    missing_value_conflicts = 0
    numeric_conflicts = 0
    repeated_six_pair_days = []
    compared = missing = 0
    examples = []
    for entry in audit["manifest"]:
        release = date.fromisoformat(entry["release"])
        path = folder / f"{release:%Y%m%d}.html"
        body = path.read_bytes()
        if hashlib.sha256(body).hexdigest() != entry["sha256"]:
            raise ValueError("source_checksum_mismatch")
        dates = tuple(date.fromisoformat(value) for value in entry["dates"])
        series_values = {
            pair: parse_release(
                body, release, dates, country=country, unit=unit, usd_per_currency=direction
            )
            for pair, (country, unit, direction) in PAIRS.items()
        }
        for index in range(1, len(dates)):
            if all(
                series_values[pair][index] is not None
                and series_values[pair][index] == series_values[pair][index - 1]
                for pair in PAIRS
            ):
                repeated_six_pair_days.append(
                    [entry["release"], dates[index - 1].isoformat(), dates[index].isoformat()]
                )
        for pair in PAIRS:
            values = series_values[pair]
            for observed, value in zip(dates, values, strict=True):
                row = ddp.get(observed.isoformat())
                if row is None:
                    missing += 1
                    continue
                raw = row[indexes[pair]]
                ddp_value = Decimal(raw) if raw not in ("", "ND", "NA") else None
                compared += 1
                if value != ddp_value:
                    mismatches[entry["release"]] += 1
                    by_pair[pair] += 1
                    by_observation_date[observed.isoformat()] += 1
                    if value is None or ddp_value is None:
                        missing_value_conflicts += 1
                    else:
                        numeric_conflicts += 1
                    if len(examples) < 10:
                        examples.append(
                            {
                                "release": entry["release"],
                                "observed": observed.isoformat(),
                                "pair": pair,
                                "release_value": str(value),
                                "ddp_value": str(ddp_value),
                            }
                        )
    return {
        "ddp_sha256": hashlib.sha256(ddp_path.read_bytes()).hexdigest(),
        "ddp_bytes": ddp_path.stat().st_size,
        "compared": compared,
        "absent_from_ddp": missing,
        "mismatches": sum(mismatches.values()),
        "mismatches_by_release": dict(mismatches),
        "mismatches_by_pair": dict(by_pair),
        "mismatches_by_observation_date": dict(by_observation_date),
        "numeric_conflicts": numeric_conflicts,
        "missing_value_conflicts": missing_value_conflicts,
        "repeated_six_pair_days": repeated_six_pair_days,
        "examples": examples,
        "gate": "STOP" if mismatches or missing else "PASS",
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--folder", type=Path, required=True)
    parser.add_argument("--ddp", type=Path, required=True)
    parser.add_argument("--fetch-ddp", action="store_true")
    args = parser.parse_args()
    if args.fetch_ddp:
        download_ddp(args.ddp)
    result = reconcile(args.folder, args.ddp)
    print(json.dumps(result, indent=2))
    if result["gate"] != "PASS":
        raise SystemExit(2)


if __name__ == "__main__":
    main()
