"""Reproducible CPU benchmark for the synthetic Feature Engine workload."""

import json
import resource
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from time import perf_counter

from quantcore.research.features import FeatureConfig, FeatureEngine, compute_features
from quantcore.research.models import PriceObservation, PriceSeries, SeriesSpec


def main() -> None:
    start = datetime(2024, 1, 1, tzinfo=UTC)
    step = timedelta(hours=1)
    spec = SeriesSpec(
        series_id="benchmark",
        market_class="fx",
        market_id="synthetic",
        market_segment_id="synthetic",
        instrument_id="benchmark",
        source_id="synthetic",
        price_semantics="REFERENCE",
        price_metric="reference_rate",
        price_unit="EUR",
        quote_currency="USD",
        timeframe="1h",
        calendar_id="hourly",
        max_age=2 * step,
    )
    points = tuple(
        PriceObservation(
            observed_at=start + index * step,
            available_at=start + index * step,
            price=Decimal(100) + Decimal(index % 97) / 100,
            provenance_id=f"synthetic-{index}",
            usage_policy_id="synthetic",
        )
        for index in range(10_000)
    )
    series = PriceSeries(spec=spec, observations=points)
    cutoffs = tuple(point.observed_at for point in points)
    config = FeatureConfig()
    begun = perf_counter()
    batch = compute_features(series, cutoffs, config)
    batch_done = perf_counter()
    engine = FeatureEngine(series, config)
    incremental = tuple(engine.advance(cutoff) for cutoff in cutoffs)
    finished = perf_counter()
    print(
        json.dumps(
            {
                "rows": len(batch),
                "batch_seconds": batch_done - begun,
                "incremental_seconds": finished - batch_done,
                "equivalent": batch == incremental,
                "peak_rss_mib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024,
            }
        )
    )


if __name__ == "__main__":
    main()
