"""Retrospective occurrence-day annotations against the pre-holdout ECB panel."""

import argparse
import json
from collections import defaultdict
from datetime import date, timedelta
from pathlib import Path
from statistics import mean

import duckdb
import numpy as np
from pydantic import Field

from quantcore.core.models import DomainModel
from quantcore.research.event_archive import read_parts
from quantcore.research.event_association import (
    future_event_occurrences,
    quantile,
    residuals,
    response,
)
from quantcore.research.experiment_metrics import ratio_intervals
from quantcore.research.validation import load_dataset


class Plan(DomainModel):
    dataset_sha256: str
    analysis_year: int = Field(ge=2010, le=2022)
    training_months: int = Field(ge=3, le=8)
    baseline_quantile: float = Field(gt=0.5, lt=1)
    event_exposure_quantile: float = Field(gt=0.5, lt=1)
    future_publication_windows: tuple[int, ...]
    comparison_family: int = Field(ge=4)
    novelty_lookback_days: int = Field(ge=7, le=90)
    block_publications: int = Field(ge=5, le=20)
    bootstrap_draws: int = Field(ge=999)
    seed: int
    countries: dict[str, str]


def daily_counts(workspace: Path, year: int, novelty_lookback_days: int):
    parts = tuple(read_parts(workspace, completed_year=year))
    paths = [
        str(workspace / "events" / r["month"] / r["name"].split(".")[0] / "events.parquet")
        for r in parts
    ]
    with duckdb.connect() as db:
        db.execute("SET threads=1")
        db.execute("SET memory_limit='600MiB'")
        rows = db.execute(
            """
            WITH unique_clusters AS (
                SELECT DISTINCT event_day, event_code, country1, country2,
                  organization1_kind, organization2_kind
                FROM read_parquet(?) WHERE year(event_day)=?
            ), cluster_history AS (
                SELECT *, lag(event_day) OVER (
                    PARTITION BY event_code, country1, country2,
                      organization1_kind, organization2_kind ORDER BY event_day
                ) AS previous_day
                FROM unique_clusters
            )
            SELECT event_day, country1, country2, count(*),
              count(*) FILTER (WHERE previous_day IS NULL OR event_day - previous_day > ?)
            FROM cluster_history GROUP BY event_day,country1,country2
            """,
            [paths, year, novelty_lookback_days],
        ).fetchall()
    all_counts = defaultdict(int)
    by_country = defaultdict(lambda: defaultdict(int))
    novel = eligible = 0
    after_warmup = date(year, 1, 1) + timedelta(days=novelty_lookback_days)
    for day, left, right, count, new in rows:
        all_counts[day] += count
        if day >= after_warmup:
            novel += new
            eligible += count
        for country in {left, right} - {None, ""}:
            by_country[country][day] += count
    return all_counts, by_country, (novel, eligible)


def scores(data_root: Path, workspace: Path, plan: Plan) -> dict:
    dataset = load_dataset(data_root, expected_sha256=plan.dataset_sha256)
    all_counts, by_country, novelty = daily_counts(
        workspace, plan.analysis_year, plan.novelty_lookback_days
    )
    days = defaultdict(dict)
    target_dates = {}
    for row in dataset.train + dataset.validation:
        if row.horizon == 1 and row.matched_weight and row.origin.year == plan.analysis_year:
            days[row.origin][row.instrument.rsplit("/", 1)[-1]] = row.target_log_return
            target_dates[row.origin] = row.target_date
    dates = sorted(days)
    origin_split = date(plan.analysis_year, plan.training_months + 1, 1)
    fit = [d for d in dates if d < origin_split and target_dates[d] < origin_split]
    study = [d for d in dates if d >= origin_split]
    instruments = tuple(plan.countries)
    panel = {day: residuals(prices) for day, prices in days.items()}
    risk_threshold = {
        c: quantile([abs(panel[d][c]) for d in fit], plan.baseline_quantile) for c in instruments
    }
    exposures = {
        c: quantile(
            [float(by_country[plan.countries[c]].get(d, 0)) for d in fit],
            plan.event_exposure_quantile,
        )
        for c in instruments
    }
    slot_counts = {}
    for i, d in enumerate(dates):
        previous = dates[i - 1] if i else d - timedelta(days=1)
        slot_counts[d] = sum(
            all_counts.get(previous + timedelta(days=j), 0)
            for j in range(1, (d - previous).days + 1)
        )
    significant = quantile([float(slot_counts[d]) for d in fit], plan.event_exposure_quantile)
    # Separate clean fit/study periods and keep only entire adjacent target ladders.
    metrics = defaultdict(list)
    by_regime = defaultdict(lambda: [0, 0])
    outcome_days = []
    for index, day in enumerate(study[:-4]):
        window = study[index : index + 5]
        if any(target_dates[a] != b for a, b in zip(window, window[1:], strict=False)):
            continue
        outcome_days.append(day)
        preceding_index = dates.index(day) - 1
        previous = dates[preceding_index] if preceding_index >= 0 else None
        for c in instruments:
            result = response(tuple(panel[d][c] for d in window), risk_threshold[c])
            high = by_country[plan.countries[c]].get(day, 0) > exposures[c]
            metrics[high].append((day, result))
            prev_high = previous is not None and abs(panel[previous][c]) > risk_threshold[c]
            group = by_regime[(str(high), str(prev_high))]
            group[0] += int(result.large)
            group[1] += 1
    fields = ("direction", "magnitude", "large", "realized_5")
    for group in (True, False):
        if not metrics[group]:
            raise ValueError("REACTION_INSUFFICIENT_EXPOSURES")
    # Date-paired contrasts require both strata; all instruments on a date stay together.
    vectors = defaultdict(lambda: {True: [], False: []})
    for high, rows in metrics.items():
        for day, item in rows:
            vectors[day][high].append([float(getattr(item, field)) for field in fields])
    contrasts = {}
    for day, groups in vectors.items():
        if all(groups.values()):
            contrasts[day] = np.r_[
                np.mean(groups[True], axis=0) - np.mean(groups[False], axis=0), 1.0
            ]
    ci = (
        ratio_intervals(
            {day: contrasts.get(day, np.zeros(len(fields) + 1)) for day in outcome_days},
            tuple(outcome_days),
            block=plan.block_publications,
            draws=plan.bootstrap_draws,
            family=plan.comparison_family,
            seed=plan.seed,
        )
        if contrasts
        else [None] * len(fields)
    )
    return {
        "mode": "RETROSPECTIVE_OCCURRENCE_DAY_ANNOTATION",
        "candidate_event_groups_in_year": sum(all_counts.values()),
        "calendar_days_with_groups": len(all_counts),
        "novel_signature_groups_after_warmup": novelty,
        "pit_eligible": False,
        "fit_dates": len(fit),
        "study_dates": len(study),
        "usable_adjacent_ladders": len(outcome_days),
        "date_paired_contrasts": len(contrasts),
        "metrics": {
            str(group): {
                "count": len(rows),
                **{field: mean(getattr(item, field) for _, item in rows) for field in fields},
                "recovered_by_4": sum(item.recovery is not None for _, item in rows),
                "median_recovered_publications": (
                    float(np.median(recovered))
                    if (
                        recovered := [
                            item.recovery for _, item in rows if item.recovery is not None
                        ]
                    )
                    else None
                ),
            }
            for group, rows in metrics.items()
        },
        "date_paired_mean_delta": {
            key: float(np.mean([row[i] for row in contrasts.values()])) if contrasts else None
            for i, key in enumerate(fields)
        },
        "intervals": dict(zip(fields, ci, strict=True)),
        "prior_high_volatility_large_count": {" / ".join(k): v for k, v in by_regime.items()},
        "occurrence_base_rates": future_event_occurrences(
            tuple(study), slot_counts, significant, plan.future_publication_windows
        ),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--plan", type=Path, required=True)
    opts = parser.parse_args()
    plan = Plan.model_validate_json(opts.plan.read_bytes())
    print(json.dumps(scores(opts.root, opts.archive, plan), indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
