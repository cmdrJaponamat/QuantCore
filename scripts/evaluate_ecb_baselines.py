"""Produce aggregate TASK-035 ECB scores from a local pre-holdout snapshot."""

import argparse
import json
from dataclasses import asdict
from datetime import date
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
from statistics import mean

from quantcore.research.baselines import (
    HOLDOUT_START,
    HORIZONS,
    TRAIN_START,
    VALIDATION_START,
    Forecast,
    Method,
    block_interval,
    forecasts,
    score,
    synchronized_errors,
)
from scripts.acquire_ecb_history import CURRENCIES, MAX_YEAR, POLICY, URL, parse_year

MODE = "RETROSPECTIVE_EXPERIMENT"


def _macro(rows: dict[str, list[Forecast]], method: Method) -> dict:
    by_instrument = {key: asdict(score(group, method)) for key, group in rows.items()}
    keys = ("mae", "rmse", "directional_accuracy", "balanced_accuracy")
    metrics = {}
    for key in keys:
        available = [record[key] for record in by_instrument.values() if record[key] is not None]
        metrics[key] = mean(available) if available else None
    return {"macro": metrics, "instruments": by_instrument}


def _common(panel: dict[str, list[Forecast]]) -> dict[str, list[Forecast]]:
    days = set.intersection(*(set(row.origin for row in rows) for rows in panel.values()))
    if not days:
        raise ValueError("no_matched_panel")
    return {key: [row for row in rows if row.origin in days] for key, rows in panel.items()}


def _evaluate(panel: dict[str, list[Forecast]], days: tuple[date, ...], horizon: int) -> dict:
    selection = _common(
        {key: [row for row in rows if row.origin < VALIDATION_START] for key, rows in panel.items()}
    )
    validation = _common(
        {
            key: [row for row in rows if row.origin >= VALIDATION_START]
            for key, rows in panel.items()
        }
    )
    training_scores = {method: _macro(selection, method)["macro"]["mae"] for method in Method}
    champion = min(training_scores, key=training_scores.__getitem__)
    by_year = {
        year: {
            key: [row for row in rows if row.origin.year == year]
            for key, rows in validation.items()
        }
        for year in range(VALIDATION_START.year, HOLDOUT_START.year)
    }
    methods = {}
    for method in Method:
        summary = _macro(validation, method)
        if method != Method.ZERO:
            errors = synchronized_errors(validation, method)
            summary["paired_mae_delta_vs_zero"] = mean(errors.values())
            summary["bonferroni_interval"] = block_interval(errors, days, block=max(20, horizon))
        summary["validation_years"] = {
            year: _macro(rows, method)["macro"] for year, rows in by_year.items()
        }
        methods[method] = summary
    return {
        "train_walk_forward_mae": training_scores,
        "train_selected_champion": champion,
        "matched_validation_dates": len(next(iter(validation.values()))),
        "methods": methods,
    }


def _read_preholdout(root: Path) -> tuple[dict[str, dict[date, Decimal | None]], str]:
    manifest = json.loads((root / "manifest.json").read_text())
    if (
        manifest["mode"] != "RETROSPECTIVE_ONLY"
        or manifest["point_in_time_eligible"]
        or manifest["policy_id"] != POLICY
    ):
        raise ValueError("unexpected_research_admission")
    years = {}
    by_currency: dict[str, dict[date, Decimal | None]] = {key: {} for key in sorted(CURRENCIES)}
    for year in range(TRAIN_START.year, HOLDOUT_START.year):
        entry = manifest["years"][str(year)]
        with (root / f"ecb-exr-{year}.csv").open("rb") as stream:
            raw = stream.read(MAX_YEAR + 1)
        digest = sha256(raw).hexdigest()
        if (
            not 0 < len(raw) <= MAX_YEAR
            or digest != entry["sha256"]
            or entry["url"] != URL
            or entry["params"] != {"startPeriod": f"{year}-01-01", "endPeriod": f"{year}-12-31"}
        ):
            raise ValueError("invalid_preholdout_lineage")
        years[str(year)] = digest
        for _, currency, day, value, _, _, _, _ in parse_year(raw, year, digest):
            by_currency[currency][date.fromisoformat(day)] = (
                Decimal(value) if value is not None else None
            )
    return by_currency, sha256(json.dumps(years, sort_keys=True).encode()).hexdigest()


def study(root: Path) -> dict:
    by_currency, digest = _read_preholdout(root)
    days = tuple(sorted(set.union(*(set(series) for series in by_currency.values()))))
    if not days or any(len(series) != len(days) for series in by_currency.values()):
        raise ValueError("incomplete_publication_calendar")
    result = {}
    for horizon in HORIZONS:
        panel = {
            key: forecasts(days, tuple(series[day] for day in days), horizon)
            for key, series in by_currency.items()
        }
        result[horizon] = _evaluate(panel, days, horizon)
    return {
        "protocol_version": "task035-1",
        "mode": MODE,
        "point_in_time_eligible": False,
        "attribution": "Source: ECB statistics",
        "source_snapshot_sha256": digest,
        "rows_read": sum(map(len, by_currency.values())),
        "train": "2010-2019",
        "validation": "2020-2022",
        "holdout_excluded": "2023-2025",
        "horizons": result,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    args = parser.parse_args()
    print(json.dumps(study(args.root), indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
