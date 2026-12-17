"""TASK-031 retrospective ECB feature quality; holdout values are never read."""

import argparse
import hashlib
import json
import resource
import time
from datetime import UTC, datetime, timedelta
from datetime import time as dtime
from decimal import Decimal
from pathlib import Path

import duckdb

from quantcore.research.feature_quality import audit_features, normalize
from quantcore.research.features import FeatureConfig, compute_features
from quantcore.research.models import PriceObservation, PriceSeries, SeriesSpec

TRAIN_END = datetime(2020, 1, 1, tzinfo=UTC)
HOLDOUT = datetime(2023, 1, 1, tzinfo=UTC)
SELECTED = (
    "return_log_1",
    "sma_ratio",
    "momentum",
    "rsi",
    "volatility",
    "regime_vol_ratio",
    "coverage",
    "missing_count",
    "age_seconds",
)


def study(root: Path) -> dict:
    root = root.resolve()
    manifest = json.loads((root / "manifest.json").read_text())
    if manifest["mode"] != "RETROSPECTIVE_ONLY" or manifest["point_in_time_eligible"]:
        raise ValueError("retrospective_manifest_required")
    years = {year: item["sha256"] for year, item in manifest["years"].items() if int(year) < 2023}
    if set(years) != {str(year) for year in range(2010, 2023)}:
        raise ValueError("incomplete_preholdout_manifest")
    source_sha = hashlib.sha256(json.dumps(years, sort_keys=True).encode()).hexdigest()
    started = time.monotonic()
    before = resource.getrusage(resource.RUSAGE_SELF)
    with duckdb.connect(str(root / "ecb-exr-history.duckdb"), read_only=True) as db:
        rows = db.execute(
            "SELECT currency, observed_date, value, status, raw_sha256 FROM exr "
            "WHERE observed_date < DATE '2023-01-01' ORDER BY currency, observed_date"
        ).fetchall()
    if not rows or any(row[1].year >= 2023 for row in rows):
        raise ValueError("holdout_violation")
    if any(digest != years[str(day.year)] for _, day, _, _, digest in rows):
        raise ValueError("source_snapshot_lineage_mismatch")
    dates = sorted({row[1] for row in rows})
    cutoffs = tuple(datetime.combine(day + timedelta(days=1), dtime(1), UTC) for day in dates)
    config = FeatureConfig(window=20, rsi_window=14, regime_window=20)
    result = {}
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
        points = tuple(
            PriceObservation(
                observed_at=datetime.combine(day, dtime(12), UTC),
                # Analytical projection only; not evidence of historical publication.
                available_at=datetime.combine(day + timedelta(days=1), dtime(), UTC),
                price=Decimal(value) if status == "A" and value is not None else None,
                provenance_id=f"ecb-retro:{digest}:{day}",
                usage_policy_id=manifest["policy_id"],
            )
            for name, day, value, status, digest in rows
            if name == currency
        )
        feature_rows = compute_features(
            PriceSeries(spec=spec, observations=points),
            cutoffs,
            config,
            as_of=datetime.now(UTC),
        )
        audit = audit_features(
            feature_rows,
            spec,
            config,
            source_snapshot_sha256=source_sha,
            mode="RETROSPECTIVE_EXPERIMENT",
            train_end=TRAIN_END,
            holdout_start=HOLDOUT,
        )
        selected = {}
        for quality in audit.features:
            if quality.feature not in SELECTED:
                continue
            validation = tuple(row for row in feature_rows if TRAIN_END <= row.cutoff < HOLDOUT)
            selected[quality.feature] = {
                "train_non_missing": quality.train_non_missing,
                "train_missing": quality.train_missing,
                "validation_non_missing": quality.validation_non_missing,
                "validation_missing": quality.validation_missing,
                "normalized_validation_non_missing": sum(
                    normalize(row.values[quality.feature], quality) is not None
                    for row in validation
                ),
                "normalizer_train_mean": quality.train_mean,
                "normalizer_train_std": quality.train_std,
            }
        result[currency] = {
            "rows_train": audit.rows_train,
            "rows_validation": audit.rows_validation,
            "observed_train": audit.observed_train,
            "observed_validation": audit.observed_validation,
            "horizon_eligible": audit.horizon_eligible,
            "features": selected,
        }
    after = resource.getrusage(resource.RUSAGE_SELF)
    report = {
        "mode": "RETROSPECTIVE_EXPERIMENT",
        "point_in_time_eligible": False,
        "train": "2010-2019",
        "validation": "2020-2022",
        "holdout_excluded": "2023-2025",
        "rows_read": len(rows),
        "source_snapshot_sha256": source_sha,
        "definition_id": config.definition_id,
        "horizons_publications": [1, 5, 20],
        "instruments": result,
        "wall_seconds": time.monotonic() - started,
        "cpu_seconds": after.ru_utime + after.ru_stime - before.ru_utime - before.ru_stime,
        "peak_rss_kib": after.ru_maxrss,
    }
    (root / "task031-report.json").write_text(json.dumps(report, indent=2) + "\n")
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    args = parser.parse_args()
    print(json.dumps(study(args.root), indent=2))


if __name__ == "__main__":
    main()
