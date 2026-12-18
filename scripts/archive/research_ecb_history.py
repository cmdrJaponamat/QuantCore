"""Descriptive ECB research over pre-holdout current-version history only.

Synthetic analytical cutoffs below do not assert historical point-in-time availability.
"""

import argparse
import json
import resource
import time
from collections import Counter
from datetime import UTC, date, datetime, timedelta
from datetime import time as dtime
from decimal import Decimal
from pathlib import Path

import duckdb

from quantcore.adapters.ecb_exr import RETROSPECTIVE_POLICY_ID as POLICY
from quantcore.research.analysis import analyze
from quantcore.research.features import FeatureConfig, compute_features
from quantcore.research.models import PriceObservation, PriceSeries, ResearchPlan, SeriesSpec

HOLDOUT = date(2023, 1, 1)


def research(output: Path) -> dict:
    output = output.resolve()
    manifest = json.loads((output / "manifest.json").read_text())
    if manifest["mode"] != "RETROSPECTIVE_ONLY" or manifest["point_in_time_eligible"]:
        raise ValueError("retrospective_manifest_required")
    started = time.monotonic()
    before = resource.getrusage(resource.RUSAGE_SELF)
    with duckdb.connect(str(output / "ecb-exr-history.duckdb"), read_only=True) as db:
        rows = db.execute(
            "SELECT currency, observed_date, value, status, raw_sha256 FROM exr "
            "WHERE observed_date < DATE '2023-01-01' ORDER BY currency, observed_date"
        ).fetchall()
    if not rows or any(row[1] >= HOLDOUT for row in rows):
        raise ValueError("holdout_violation")
    dates = sorted({row[1] for row in rows})
    cutoffs = tuple(datetime.combine(day + timedelta(days=1), dtime(1), UTC) for day in dates)
    series = []
    for currency in sorted({row[0] for row in rows}):
        spec = SeriesSpec(
            series_id=f"ecb-retro:EUR/{currency}",
            market_class="fx",
            market_id="ecb",
            market_segment_id="fx:ecb:reference",
            instrument_id=f"fx:ecb:reference:EUR/{currency}",
            source_id="ecb:exr",
            price_semantics="REFERENCE",
            price_metric="reference_rate",
            price_unit="EUR",
            quote_currency=currency,
            timeframe="1d",
            aggregation_method="ecb-exr-daily",
            calendar_id="ecb-reported-weekdays-v1",
            max_age=timedelta(days=2),
        )
        points = []
        for _, day, value, status, digest in rows:
            if _ != currency:
                continue
            observed = datetime.combine(day, dtime(12), UTC)
            points.append(
                PriceObservation(
                    observed_at=observed,
                    # Research-only projection. This is not a verified publication time.
                    available_at=datetime.combine(day + timedelta(days=1), dtime(), UTC),
                    price=Decimal(value) if value is not None and status == "A" else None,
                    provenance_id=f"ecb-retro:{digest}:{day}",
                    usage_policy_id=POLICY,
                )
            )
        series.append(PriceSeries(spec=spec, observations=tuple(points)))
    plan = ResearchPlan(
        cutoffs=cutoffs,
        holdout_start=datetime.combine(HOLDOUT, dtime(), UTC),
        as_of=datetime.now(UTC),
        lags=(1, 5),
        volatility_window=20,
        shock_window=20,
        block_size=5,
        bootstrap_draws=99,
        seed=51,
    )
    analyzed = analyze(tuple(series), plan)
    config = FeatureConfig(window=20, rsi_window=14, regime_window=20)
    summaries = {}
    for item, instrument in zip(series, analyzed.instruments, strict=True):
        features = compute_features(item, cutoffs, config, as_of=plan.as_of)
        periods = {}
        for label, start, end in (
            ("2010-2014", 2010, 2014),
            ("2015-2019", 2015, 2019),
            ("2020-2022", 2020, 2022),
        ):
            subset = tuple(
                cutoff for cutoff in cutoffs if start <= (cutoff - timedelta(days=1)).year <= end
            )
            part = analyze((item,), plan.model_copy(update={"cutoffs": subset})).instruments[0]
            periods[label] = {
                "return_count": part.distribution.count,
                "mean_log_return_pct": part.distribution.mean * 100
                if part.distribution.mean is not None
                else None,
                "std_log_return_pct": part.distribution.std_dev * 100
                if part.distribution.std_dev is not None
                else None,
                "lag1_correlation": part.autocorrelation[0].correlation,
            }
        summaries[item.spec.quote_currency] = {
            "returns": instrument.distribution.count,
            "mean_log_return_pct": instrument.distribution.mean * 100
            if instrument.distribution.mean is not None
            else None,
            "std_log_return_pct": instrument.distribution.std_dev * 100
            if instrument.distribution.std_dev is not None
            else None,
            "p05_log_return_pct": instrument.distribution.p05 * 100
            if instrument.distribution.p05 is not None
            else None,
            "p95_log_return_pct": instrument.distribution.p95 * 100
            if instrument.distribution.p95 is not None
            else None,
            "lag1_correlation": instrument.autocorrelation[0].correlation,
            "abs_lag1_correlation": instrument.volatility_clustering[0].correlation,
            "level_slope_per_slot": instrument.level_slope_per_slot,
            "level_vs_next_change": instrument.level_vs_next_change.correlation,
            "shock_count": len(instrument.shocks),
            "weekday_mean_log_return_pct": {
                str(bucket.bucket): bucket.returns.mean * 100
                if bucket.returns.mean is not None
                else None
                for bucket in instrument.seasonality
            },
            "features_with_return": sum(row.values["return_log_1"] is not None for row in features),
            "features_with_volatility": sum(
                row.values["volatility"] is not None for row in features
            ),
            "periods": periods,
        }
    after = resource.getrusage(resource.RUSAGE_SELF)
    result = {
        "mode": "RETROSPECTIVE_DESCRIPTIVE_ONLY",
        "historical_availability": "UNKNOWN; analytical projection is not a PIT claim",
        "holdout_excluded": "2023-2025",
        "rows_read": len(rows),
        "dates": len(dates),
        "observed_range": [min(dates).isoformat(), max(dates).isoformat()],
        "status_counts": dict(Counter(row[3] for row in rows)),
        "feature_definition_id": config.definition_id,
        "instruments": summaries,
        "correlations": [
            {
                "left": pair.left_id,
                "right": pair.right_id,
                "pairs": pair.correlation.pairs,
                "r": pair.correlation.coefficient,
            }
            for pair in analyzed.pairs
        ],
        "wall_seconds": time.monotonic() - started,
        "cpu_seconds": after.ru_utime + after.ru_stime - before.ru_utime - before.ru_stime,
        "peak_rss_kib": after.ru_maxrss,
    }
    (output / "research-report.json").write_text(json.dumps(result, indent=2) + "\n")
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    print(json.dumps(research(args.output), indent=2))


if __name__ == "__main__":
    main()
