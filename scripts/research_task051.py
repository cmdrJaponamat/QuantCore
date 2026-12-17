"""Bounded pre-holdout H.10 research; source files stay outside Git."""

import argparse
import hashlib
import json
from datetime import UTC, date, datetime, time, timedelta
from email.utils import parsedate_to_datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import httpx

from quantcore.adapters.h10.parser import parse_release
from quantcore.core.enums import DataPermission, VerificationStatus
from quantcore.core.models import DataUsagePolicy
from quantcore.research.analysis import analyze
from quantcore.research.features import FeatureConfig, compute_features
from quantcore.research.models import PriceObservation, PriceSeries, ResearchPlan, SeriesSpec
from quantcore.storage.policy import StoragePermission, authorize

DATES = tuple(date(2012, 3, 5) + timedelta(days=7 * index) for index in range(12))
PAIRS = {
    "EUR/USD": ("EMU MEMBERS", "EURO", True),
    "GBP/USD": ("UNITED KINGDOM", "POUND", True),
    "USD/JPY": ("JAPAN", "YEN", False),
    "USD/CHF": ("SWITZERLAND", "FRANC", False),
    "AUD/USD": ("AUSTRALIA", "DOLLAR", True),
    "USD/CAD": ("CANADA", "DOLLAR", False),
}
START = datetime(2012, 3, 14, 12, tzinfo=UTC)
HOLDOUT = datetime(2023, 1, 1, tzinfo=UTC)
EASTERN = ZoneInfo("America/New_York")
MAX_BYTES = 10 * 1024 * 1024
POLICY_ID = "board-h10-public-domain-research-20261217-v2"
POLICY = DataUsagePolicy(
    usage_policy_id=POLICY_ID,
    source_id="federal-reserve:h10",
    dataset_scope="h10:board-weekly-bilateral-rates",
    policy_version="2026-12-17-research-v2",
    terms_url="https://www.federalreserve.gov/disclaimer.htm",
    valid_from=datetime(2026, 12, 17, tzinfo=UTC),
    verified_at=datetime(2026, 12, 17, tzinfo=UTC),
    verification_status=VerificationStatus.VERIFIED,
    evidence_reference=("https://www.federalreserve.gov/disclaimer.htm",),
    raw_storage_allowed=DataPermission.ALLOWED,
    statistical_analysis_allowed=DataPermission.ALLOWED,
    derived_data_allowed=DataPermission.ALLOWED,
    attribution_required=True,
)


def decision_calendar() -> tuple[datetime, ...]:
    return tuple(START + timedelta(days=7 * index) for index in range(len(DATES)))


def verified_availability(
    release_date: date, last_modified: str, body_bytes: int, cumulative_bytes: int
) -> datetime:
    if body_bytes > 512 * 1024 or cumulative_bytes + body_bytes > MAX_BYTES:
        raise ValueError("source_budget_exceeded")
    modified = parsedate_to_datetime(last_modified).astimezone(EASTERN)
    if not release_date <= modified.date() <= release_date + timedelta(days=14):
        raise ValueError("unproven_page_version")
    return datetime.combine(modified.date() + timedelta(days=1), time.min, EASTERN).astimezone(UTC)


def source_pages(output: Path, *, offline: bool) -> tuple[tuple, ...]:
    now = datetime.now(UTC)
    authorize(
        POLICY,
        (StoragePermission.RAW, StoragePermission.STATISTICAL, StoragePermission.DERIVED),
        received_at=now,
        now=now,
    )
    project_root = Path(__file__).resolve().parents[1]
    if output == project_root or project_root in output.parents:
        raise ValueError("source_files_must_stay_outside_git")
    output.mkdir(parents=True, exist_ok=True)
    headers_path = output / "headers.json"
    headers = json.loads(headers_path.read_text()) if offline else {}
    pages = []
    total = 0
    with httpx.Client(timeout=15, follow_redirects=False) as client:
        for release_date in DATES:
            url = f"https://www.federalreserve.gov/releases/h10/{release_date:%Y%m%d}/"
            path = output / f"{release_date:%Y%m%d}.html"
            if offline:
                body = path.read_bytes()
                last_modified = headers[url]
            else:
                response = client.get(url)
                response.raise_for_status()
                body = response.content
                last_modified = response.headers["last-modified"]
            available_at = verified_availability(release_date, last_modified, len(body), total)
            dates = tuple(release_date - timedelta(days=index) for index in range(7, 2, -1))
            values = {
                symbol: parse_release(
                    body,
                    release_date,
                    dates,
                    country=country,
                    unit=unit,
                    usd_per_currency=usd_per_currency,
                )
                for symbol, (country, unit, usd_per_currency) in PAIRS.items()
            }
            if not offline:
                path.write_bytes(body)
                headers[url] = last_modified
            total += len(body)
            pages.append(
                (
                    release_date,
                    url,
                    hashlib.sha256(body).hexdigest(),
                    available_at,
                    dates,
                    values,
                    len(body),
                    last_modified,
                )
            )
    if not offline:
        headers_path.write_text(json.dumps(headers, indent=2))
    return tuple(pages)


def research_plan(cutoffs: tuple[datetime, ...], as_of: datetime) -> ResearchPlan:
    if any(cutoff >= HOLDOUT for cutoff in cutoffs):
        raise ValueError("final_holdout_is_excluded")
    return ResearchPlan(
        cutoffs=cutoffs,
        holdout_start=HOLDOUT,
        as_of=as_of,
        lags=(1, 2),
        volatility_window=3,
        shock_window=5,
        block_size=2,
        bootstrap_draws=499,
        seed=51,
    )


def price_series(pages: tuple[tuple, ...]) -> tuple[PriceSeries, ...]:
    result = []
    for symbol in PAIRS:
        base, quote = symbol.split("/")
        spec = SeriesSpec(
            series_id=f"h10-preholdout:{symbol}",
            market_class="fx",
            market_id="h10",
            market_segment_id="fx:h10:reference",
            instrument_id=f"fx:h10:reference:{symbol}",
            source_id="federal-reserve:h10",
            price_semantics="REFERENCE",
            price_metric="reference_rate",
            price_unit=base,
            quote_currency=quote,
            timeframe="1d",
            aggregation_method="h10-noon-ny",
            calendar_id="weekly-wednesday-12utc-v1",
            max_age=timedelta(days=15),
            session_timezone="America/New_York",
        )
        observations = []
        for _, _, digest, available_at, dates, values, _, _ in pages:
            for observed_date, value in zip(dates, values[symbol], strict=True):
                observations.append(
                    PriceObservation(
                        observed_at=datetime.combine(observed_date, time(12), EASTERN).astimezone(
                            UTC
                        ),
                        available_at=available_at,
                        price=value,
                        provenance_id=f"h10:{digest}:{observed_date}",
                        usage_policy_id=POLICY_ID,
                    )
                )
        result.append(PriceSeries(spec=spec, observations=tuple(observations)))
    return tuple(result)


def study(pages: tuple[tuple, ...]) -> dict:
    as_of = datetime.now(UTC)
    cutoffs = decision_calendar()
    plan = research_plan(cutoffs, as_of)
    series = price_series(pages)
    report = analyze(series, plan)
    config = FeatureConfig(window=3, rsi_window=3, regime_window=3)
    summary = {}
    for instrument, data in zip(
        report.instruments, sorted(series, key=lambda x: x.spec.series_id), strict=True
    ):
        features = compute_features(data, cutoffs, config, as_of=as_of)
        first = analyze((data,), research_plan(cutoffs[:6], as_of)).instruments[0]
        second = analyze((data,), research_plan(cutoffs[6:], as_of)).instruments[0]
        summary[instrument.spec.series_id] = {
            "weekly_returns": instrument.distribution.count,
            "mean_log_return_pct": instrument.distribution.mean * 100
            if instrument.distribution.mean is not None
            else None,
            "std_log_return_pct": instrument.distribution.std_dev * 100
            if instrument.distribution.std_dev is not None
            else None,
            "lag1_correlation": instrument.autocorrelation[0].correlation,
            "lag1_pairs": instrument.autocorrelation[0].pairs,
            "level_slope_per_cutoff": instrument.level_slope_per_slot,
            "mean_reversion_correlation": instrument.level_vs_next_change.correlation,
            "seasonal_groups": {
                str(item.bucket): item.returns.count for item in instrument.seasonality
            },
            "shock_candidates": len(instrument.shocks),
            "extremes": [
                {
                    "detected_at": event.detected_at.isoformat(),
                    "z_score": event.z_score,
                    "status": event.status.value,
                    "recovered_at": event.recovered_at.isoformat()
                    if event.recovered_at is not None
                    else None,
                    "evaluated_through": event.evaluated_through.isoformat(),
                }
                for event in instrument.shocks
            ],
            "first_half_mean_pct": first.distribution.mean * 100
            if first.distribution.mean is not None
            else None,
            "second_half_mean_pct": second.distribution.mean * 100
            if second.distribution.mean is not None
            else None,
            "feature_returns": sum(row.values["return_log_1"] is not None for row in features),
            "feature_volatility": sum(row.values["volatility"] is not None for row in features),
        }
    return {
        "as_of": as_of.isoformat(),
        "holdout_start": HOLDOUT.isoformat(),
        "cutoffs": len(cutoffs),
        "releases": len(pages),
        "source_bytes": sum(page[6] for page in pages),
        "manifest": [
            {
                "release": page[0].isoformat(),
                "url": page[1],
                "sha256": page[2],
                "available_at": page[3].isoformat(),
                "bytes": page[6],
                "last_modified": page[7],
            }
            for page in pages
        ],
        "raw_slots": len(pages) * 5 * len(PAIRS),
        "missing_prices": sum(
            value is None for page in pages for values in page[5].values() for value in values
        ),
        "instruments": summary,
        "pair_correlations": [
            {
                "left": item.left_id,
                "right": item.right_id,
                "pairs": item.correlation.pairs,
                "coefficient": item.correlation.coefficient,
                "inference": item.correlation.inference.value,
                "adjusted_p": item.correlation.adjusted_p_value,
            }
            for item in report.pairs
        ],
        "factor": "independent USD factor unavailable; pair correlations are USD-confounded",
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--offline", action="store_true")
    args = parser.parse_args()
    print(json.dumps(study(source_pages(args.output.resolve(), offline=args.offline)), indent=2))


if __name__ == "__main__":
    main()
