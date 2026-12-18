"""Measure retrospective GDELT associations with the verified pre-holdout ECB panel."""

import argparse
import json
import sqlite3
from collections import defaultdict
from collections.abc import Mapping
from contextlib import closing
from pathlib import Path

import duckdb
import numpy as np
from pydantic import Field

from quantcore.core.models import DomainModel
from quantcore.research.event_archive import read_parts
from quantcore.research.event_association import quantile, residuals
from quantcore.research.event_intelligence import earlier_move, path_outcomes
from quantcore.research.experiment_metrics import ratio_intervals
from quantcore.research.validation import load_dataset

METRICS = ("direction", "magnitude", "large_move", "volatility", "recovered", "duration_capped")
RICH = (
    "material_conflict",
    "negative_tone",
    "repeat_reporting",
    "geographic_spread",
    "negative_goldstein",
)


class Plan(DomainModel):
    dataset_sha256: str
    calibration_year: int = Field(ge=2010, le=2021)
    rich_calibration_year: int = Field(ge=2014, le=2021)
    rich_calibration_months: int = Field(ge=3, le=8)
    minimum_stratum: int = Field(ge=10)
    block_publications: int = Field(ge=20, le=60)
    bootstrap_draws: int = Field(ge=999)
    seed: int
    horizons: tuple[int, ...]
    pre_move_quantile: float = Field(gt=0.5, lt=1)
    large_move_quantile: float = Field(gt=0.5, lt=1)
    exposure_quantile: float = Field(gt=0.5, lt=1)
    countries: dict[str, str]
    cameo_sets: dict[str, tuple[str, ...]]


def content(workspace: Path, year: int, plan: Plan) -> dict:
    parts = tuple(read_parts(workspace, completed_year=year))
    paths = [
        str(workspace / "events" / r["month"] / r["name"].split(".")[0] / "events.parquet")
        for r in parts
    ]
    result = defaultdict(dict)
    rich_paths = [
        path for path, part in zip(paths, parts, strict=True) if part.get("content_schema")
    ]
    with duckdb.connect() as db:
        db.execute("SET threads=1")
        db.execute("SET memory_limit='600MiB'")
        rows = db.execute(
            """
            WITH groups AS (
                SELECT DISTINCT event_day, event_code, country1, country2,
                  organization1_kind, organization2_kind
                FROM read_parquet(?, union_by_name=true)
                WHERE year(event_day)=? AND (
                  source_schema='gdelt-v1-57' OR
                  event_day=try_strptime(left(source_package,8),'%Y%m%d')::DATE
                )
            )
            SELECT event_day, country1, country2, event_code, count(*)
            FROM groups GROUP BY ALL
        """,
            [paths, year],
        ).fetchall()
        rich = rich_counts(db, rich_paths) if rich_paths else []
    inverse = {country: currency for currency, country in plan.countries.items()}
    for day, left, right, code, count in rows:
        day_data = result[day]
        for c in set((left, right)) & inverse.keys():
            d = day_data.setdefault(inverse[c], defaultdict(int))
            for name, prefixes in plan.cameo_sets.items():
                if code.startswith(prefixes):
                    d[name] += count
            d["all"] += count
    for day, country, conflict, tone, repeat, spread, goldstein in rich:
        if day.year == year and country in inverse:
            d = result[day].setdefault(inverse[country], defaultdict(int))
            d.update(zip(RICH, (conflict, tone, repeat, spread, goldstein), strict=True))
    return result


def rich_counts(db, paths: list[str]):
    return db.execute(
        """
        WITH candidate_groups AS (
            SELECT event_day, event_code, country1, country2,
              organization1_kind, organization2_kind,
              avg(-average_tone) tone, avg(-goldstein) goldstein_score,
              max(mention_count) FILTER (
                WHERE mention_count IS NOT NULL AND article_count IS NOT NULL
              ) mentions,
              max(article_count) FILTER (
                WHERE mention_count IS NOT NULL AND article_count IS NOT NULL
              ) articles,
              avg((quad_class=4)::INT) conflict_share,
              nullif(count(DISTINCT action_country_fips),0) spread
            FROM read_parquet(?, union_by_name=true)
            WHERE event_day=try_strptime(left(source_package,8),'%Y%m%d')::DATE
            GROUP BY ALL
        ), localized AS (
            SELECT g.*, unnest(list_distinct([country1,country2])) AS country
            FROM candidate_groups g
        )
        SELECT event_day, country,
          avg(conflict_share), avg(tone), avg(mentions-articles), avg(spread), avg(goldstein_score)
        FROM localized GROUP BY ALL
    """,
        [paths],
    ).fetchall()


def panel(dataset, horizons, currencies):
    by_horizon = defaultdict(lambda: defaultdict(dict))
    targets = {}
    for row in dataset.train + dataset.validation:
        if row.matched_weight and row.horizon in horizons:
            currency = row.instrument.rsplit("/", 1)[-1]
            if currency in currencies:
                by_horizon[row.horizon][row.origin][currency] = row.target_log_return
                targets[row.horizon, row.origin] = row.target_date
    return {
        h: {day: residuals(prices) for day, prices in dates.items()}
        for h, dates in by_horizon.items()
    }, targets


def evaluate(data, market, targets, plan, years, *, rich=False):
    one = market[1]
    incoming = {targets[1, day]: (targets[1, day], prices) for day, prices in one.items()}
    fit = [day for day in sorted(one) if day.year == plan.calibration_year]
    prior_limits = {
        c: quantile(
            [v for d in fit if (v := earlier_move(incoming, d, c)) is not None],
            plan.pre_move_quantile,
        )
        for c in plan.countries
    }
    exposed_names = RICH if rich else tuple(plan.cameo_sets)
    names = RICH if rich else (*exposed_names, "fight_and_protest")
    exposure_year = plan.rich_calibration_year if rich else plan.calibration_year
    exposure_fit = [
        day
        for day in one
        if day.year == exposure_year
        and day in data
        and (not rich or day.month <= plan.rich_calibration_months)
    ]
    missing = None if rich else 0
    exposure = {
        (c, name): quantile(
            [
                float(v)
                for d in exposure_fit
                if (v := data[d].get(c, {}).get(name, missing)) is not None
            ],
            plan.exposure_quantile,
        )
        for c in plan.countries
        for name in exposed_names
    }
    result = {}
    family = len(names) * len(METRICS) * len(plan.horizons)
    for h in plan.horizons:
        cutoffs = {
            c: quantile(
                [
                    abs(sum(one[t][c] for t in (d, *trail[:-1])))
                    for d in fit
                    if (trail := return_path(d, h, one, targets))
                    and trail[-1] == targets.get((h, d))
                ],
                plan.large_move_quantile,
            )
            for c in plan.countries
        }
        daily = defaultdict(lambda: defaultdict(list))
        by_currency = defaultdict(lambda: defaultdict(list))
        for day in sorted(market[h]):
            if (
                day.year not in years
                or day not in data
                or (
                    rich
                    and day.year == plan.rich_calibration_year
                    and day.month <= plan.rich_calibration_months
                )
            ):
                continue
            trail = return_path(day, h, one, targets)
            if not trail or trail[-1] != targets[h, day]:
                continue
            for c in plan.countries:
                previous = earlier_move(incoming, day, c)
                if previous is None:
                    continue
                regime = previous > prior_limits[c]
                delta = path_outcomes(tuple(one[t][c] for t in (day, *trail[:-1])), cutoffs[c])
                flags = {
                    name: v > exposure[c, name]
                    for name in exposed_names
                    if (v := data[day].get(c, {}).get(name, missing)) is not None
                }
                if not rich:
                    flags["fight_and_protest"] = flags["fight"] and flags["protest"]
                for name, active in flags.items():
                    daily[name][day].append((regime, active, delta))
                    by_currency[name][c, active].append(delta)
        result[h] = {
            name: contrast(daily[name], by_currency[name], plan, family, h)
            for name in names
            if daily[name]
        }
    return result


def return_path(day, h, one, targets):
    slots = []
    for _ in range(h):
        if day not in one:
            return []
        day = targets[1, day]
        slots.append(day)
    return slots


def contrast(daily, currencies, plan, family, horizon):
    values = {}
    year_deltas = defaultdict(list)
    regime_deltas = defaultdict(list)
    for day, rows in daily.items():
        differences = []
        for state in (False, True):
            high = [v for regime, active, v in rows if regime == state and active]
            low = [v for regime, active, v in rows if regime == state and not active]
            if high and low:
                delta = np.mean(high, axis=0) - np.mean(low, axis=0)
                differences.append(delta)
                regime_deltas[str(state)].append(delta)
        values[day] = (
            np.r_[np.mean(differences, axis=0), 1] if differences else np.zeros(len(METRICS) + 1)
        )
        if differences:
            year_deltas[day.year].append(values[day][:-1])
    paired = [value[:-1] for value in values.values() if value[-1]]
    interval = (
        ratio_intervals(
            values,
            tuple(values),
            block=plan.block_publications,
            draws=plan.bootstrap_draws,
            family=family,
            seed=plan.seed,
        )
        if len(paired) >= plan.minimum_stratum
        else [None] * len(METRICS)
    )
    per_currency = {}
    for c in plan.countries:
        high, low = currencies.get((c, True), []), currencies.get((c, False), [])
        if min(len(high), len(low)) >= plan.minimum_stratum:
            per_currency[c] = (np.mean(high, axis=0) - np.mean(low, axis=0)).tolist()
    return {
        "paired_days": len(paired),
        "mean": np.mean(paired, axis=0).tolist() if paired else None,
        "interval": interval,
        "years": means(year_deltas, plan.minimum_stratum),
        "prior_high_move": means(regime_deltas, plan.minimum_stratum),
        "currency_unmatched_descriptive": per_currency,
        "recovery_observable": horizon > 1,
    }


def means(groups: Mapping, minimum: int):
    return {
        key: np.mean(rows, axis=0).tolist() for key, rows in groups.items() if len(rows) >= minimum
    }


def occurrence(data, one, targets, plan, years):
    """Fixed calibration frequency versus later occurrence labels."""
    counts = {d: sum(v.get("fight", 0) for v in rows.values()) for d, rows in data.items()}
    threshold = quantile(
        [float(v) for d, v in counts.items() if d.year == plan.calibration_year],
        plan.exposure_quantile,
    )
    output = {}
    for h in plan.horizons:
        results = defaultdict(list)
        for day in sorted(one):
            if day.year not in (plan.calibration_year, *years):
                continue
            trail = return_path(day, h, one, targets)
            if not trail or trail[-1].year != day.year or any(d not in counts for d in trail):
                continue
            results[day.year].append(any(counts[d] > threshold for d in trail))
        fitted = results.pop(plan.calibration_year)
        if not fitted:
            continue
        p = sum(fitted) / len(fitted)
        output[h] = {
            "calibration_probability": p,
            "years": {
                y: {
                    "positives": sum(values),
                    "windows": len(values),
                    "brier": sum((p - label) ** 2 for label in values) / len(values),
                }
                for y, values in results.items()
            },
        }
    return output


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--plan", type=Path, required=True)
    parser.add_argument("--through", type=int, required=True)
    args = parser.parse_args()
    plan = Plan.model_validate_json(args.plan.read_bytes())
    if not plan.calibration_year < args.through <= 2022:
        parser.error("EVENT_STUDY_YEAR_OUTSIDE_RANGE")
    years = tuple(range(plan.calibration_year + 1, args.through + 1))
    data = {}
    for year in (plan.calibration_year, *years):
        data.update(content(args.archive, year, plan))
    dataset = load_dataset(args.root, expected_sha256=plan.dataset_sha256)
    market, targets = panel(dataset, plan.horizons, plan.countries)
    with closing(
        sqlite3.connect((args.archive / "ingest.sqlite3").as_uri() + "?mode=ro", uri=True)
    ) as db:
        archive_month = db.execute("SELECT max(month) FROM parts").fetchone()[0]
    print(
        json.dumps(
            {
                "mode": "RETROSPECTIVE_EXPLORATORY",
                "archive_month_at_read": archive_month,
                "calibration_year": plan.calibration_year,
                "study_years": years,
                "metrics": METRICS,
                "category_contrasts": evaluate(data, market, targets, plan, years),
                "content_contrasts": (
                    evaluate(
                        data,
                        market,
                        targets,
                        plan,
                        tuple(y for y in years if y >= plan.rich_calibration_year),
                        rich=True,
                    )
                    if args.through >= plan.rich_calibration_year
                    else None
                ),
                "occurrence_baseline": occurrence(data, market[1], targets, plan, years),
            },
            allow_nan=False,
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
