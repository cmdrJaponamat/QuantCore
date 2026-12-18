"""Audit day-resolution event matching on the authorized pre-holdout ECB bundle."""

import argparse
import json
from collections import defaultdict
from datetime import date
from pathlib import Path

from quantcore.research.event_windows import CalendarRevision, DailyReturn, daily_event_bins
from quantcore.research.validation import load_dataset


def coverage(dataset_root: Path, dataset_sha: str, calendars: list[Path], month: date) -> dict:
    dataset = load_dataset(dataset_root, expected_sha256=dataset_sha)
    events = []
    for path in calendars:
        with path.open(encoding="utf-8") as file:
            events.extend(CalendarRevision.model_validate_json(line) for line in file)
    # Different indicators in one official release are one exposure, not separate surprises.
    releases = {
        record.source_url: record
        for record in events
        if record.kind == "actual" and record.official_date.replace(day=1) == month
    }
    by_market = defaultdict(list)
    for row in dataset.validation:
        if row.horizon == 1 and row.matched_weight and row.origin.year == month.year:
            by_market[row.instrument].append(
                DailyReturn(
                    origin=row.origin, end=row.target_date, log_return=row.target_log_return
                )
            )
    matches = {
        market: daily_event_bins(
            {key: record.official_date for key, record in releases.items()}, rows
        )
        for market, rows in by_market.items()
    }
    directly_linked = sum(
        sum(
            map(
                len,
                daily_event_bins(
                    {
                        key: record.official_date
                        for key, record in releases.items()
                        if record.directly_links(market)
                    },
                    rows,
                ).values(),
            )
        )
        for market, rows in by_market.items()
    )
    return {
        "panel_markets": len(matches),
        "release_documents": len(releases),
        "window_counts_by_market": sorted(len(rows) for rows in matches.values()),
        "direct_event_window_links": directly_linked,
        "event_window_links": sum(sum(map(len, rows.values())) for rows in matches.values()),
        "overlapping_event_windows": sum(
            sum(len(ids) > 1 for ids in rows.values()) for rows in matches.values()
        ),
        "mode": "RETROSPECTIVE_DAY_ONLY_AMBIGUOUS_BOUNDARY",
        "pit_eligible": False,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--dataset-sha256", required=True)
    parser.add_argument("--calendar", type=Path, nargs="+", required=True)
    parser.add_argument("--month", type=date.fromisoformat, required=True)
    opts = parser.parse_args()
    if not date(2020, 1, 1) <= opts.month < date(2023, 1, 1) or opts.month.day != 1:
        parser.error("EXPECTED_VALIDATION_MONTH_START")
    print(json.dumps(coverage(opts.root, opts.dataset_sha256, opts.calendar, opts.month), indent=2))


if __name__ == "__main__":
    main()
