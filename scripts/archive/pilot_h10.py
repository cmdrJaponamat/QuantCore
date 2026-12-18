"""Bounded, local H.10 pilot. Run only after reviewing the Board policy."""

import argparse
import hashlib
import json
import resource
import time
from datetime import UTC, date, datetime, timedelta
from email.utils import parsedate_to_datetime
from pathlib import Path

import duckdb
import httpx

from quantcore.adapters.base import MarketRequest
from quantcore.adapters.h10 import H10Adapter, H10Release, H10Settings
from quantcore.backfill.checkpoints import CheckpointStore
from quantcore.backfill.engine import BackfillEngine
from quantcore.backfill.models import BackfillRequest, TimeRange
from quantcore.collector.models import CollectionMode
from quantcore.core.enums import DataPermission, MarketDataType, Resolution, VerificationStatus
from quantcore.core.models import DataUsagePolicy
from quantcore.research.analysis import analyze
from quantcore.research.models import ResearchPlan, SeriesSpec
from quantcore.research.reference import reference_series
from quantcore.storage.duckdb import DuckDBStorage

DATES = (date(2024, 3, 11), date(2024, 3, 18), date(2025, 12, 22), date(2025, 12, 29))
SYMBOLS = ("EUR/USD", "GBP/USD", "USD/JPY", "USD/CHF", "AUD/USD", "USD/CAD")
LIMIT = 10 * 1024 * 1024


def verify_document(
    release_date: date, body: bytes, last_modified: str, used_bytes: int
) -> datetime:
    if used_bytes + len(body) > LIMIT or len(body) > 512 * 1024:
        raise RuntimeError("HTTP budget exceeded")
    modified = parsedate_to_datetime(last_modified)
    if modified.date() != release_date:
        raise RuntimeError("version date is unproven")
    return modified


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--offline", action="store_true", help="Повтор из локальных файлов пилота")
    parser.add_argument(
        "--research-policy", action="store_true", help="Проверенный допуск производного отчёта v2"
    )
    args = parser.parse_args()
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    started = time.perf_counter()
    cpu_start = resource.getrusage(resource.RUSAGE_SELF)
    bodies = {}
    manifest = []
    last_modified = {}
    total_bytes = 0
    with httpx.Client(timeout=15, follow_redirects=False) as client:
        for release_date in DATES:
            url = f"https://www.federalreserve.gov/releases/h10/{release_date:%Y%m%d}/"
            path = output / f"{release_date:%Y%m%d}.html"
            if args.offline:
                body = path.read_bytes()
                header = json.loads((output / "headers.json").read_text())[url]
            else:
                response = client.get(url)
                response.raise_for_status()
                body = response.content
                header = response.headers["last-modified"]
            modified = verify_document(release_date, body, header, total_bytes)
            total_bytes += len(body)
            if not args.offline:
                path.write_bytes(body)
            bodies[url] = body
            last_modified[url] = modified.strftime("%a, %d %b %Y %H:%M:%S GMT")
            manifest.append(
                H10Release(
                    release_date=release_date,
                    observation_dates=tuple(
                        release_date - timedelta(days=i) for i in range(7, 2, -1)
                    ),
                    sha256=hashlib.sha256(body).hexdigest(),
                    evidence_reference=url,
                )
            )
    if not args.offline:
        (output / "headers.json").write_text(json.dumps(last_modified, indent=2))
    downloaded = time.perf_counter()
    now = datetime.now(UTC)
    policy = DataUsagePolicy(
        usage_policy_id=(
            "board-h10-public-domain-research-20261217-v2"
            if args.research_policy
            else "board-h10-public-domain-pilot-20261217"
        ),
        source_id="federal-reserve:h10",
        dataset_scope="h10:board-weekly-bilateral-rates",
        policy_version="2026-12-17-research-v2" if args.research_policy else "2026-12-17",
        terms_url="https://www.federalreserve.gov/disclaimer.htm",
        valid_from=datetime(2024, 1, 1, tzinfo=UTC),
        verified_at=datetime(2026, 12, 17, tzinfo=UTC),
        verification_status=VerificationStatus.VERIFIED,
        evidence_reference=("https://www.federalreserve.gov/disclaimer.htm",),
        raw_storage_allowed=DataPermission.ALLOWED,
        normalized_storage_allowed=DataPermission.ALLOWED,
        historical_archive_allowed=DataPermission.ALLOWED,
        derived_data_allowed=(
            DataPermission.ALLOWED if args.research_policy else DataPermission.UNKNOWN
        ),
        statistical_analysis_allowed=DataPermission.ALLOWED,
        export_allowed=DataPermission.ALLOWED,
        attribution_required=True,
    )
    transport = httpx.MockTransport(
        lambda request: httpx.Response(200, content=bodies[str(request.url)])
    )
    reports = []
    with (
        H10Adapter(
            tuple(manifest),
            settings=H10Settings(min_request_interval=timedelta(0)),
            policy=policy,
            transport=transport,
        ) as adapter,
        DuckDBStorage(output / "market.duckdb") as storage,
    ):
        storage.initialize()
        catalog = adapter.get_instruments(MarketRequest(market=adapter.market_mapping))
        checkpoint_dir = "checkpoints-repeat" if args.offline else "checkpoints"
        engine = BackfillEngine(
            adapter, storage=storage, checkpoints=CheckpointStore(output / checkpoint_dir)
        )
        for release in manifest:
            for symbol in SYMBOLS:
                index = tuple(item.symbol for item in catalog.instruments).index(symbol)
                request = BackfillRequest(
                    market=adapter.market_mapping,
                    instruments=(catalog.mappings[index],),
                    data_type=MarketDataType.REFERENCE_HISTORY,
                    resolution=Resolution.DAILY,
                    interval=TimeRange(
                        start=datetime.combine(
                            release.observation_dates[0], datetime.min.time(), tzinfo=UTC
                        ),
                        end=datetime.combine(
                            release.observation_dates[-1] + timedelta(days=1),
                            datetime.min.time(),
                            tzinfo=UTC,
                        ),
                    ),
                    mode=CollectionMode.PERSIST,
                    batch_size=5,
                    request_budget=2,
                )
                result = engine.run(request)
                reports.append(
                    {
                        "release": release.release_date.isoformat(),
                        "symbol": symbol,
                        "status": result.status.value,
                        "stored": result.observations_stored,
                        "duplicates": result.duplicate_count,
                        "revisions": result.revision_count,
                        "codes": [str(code) for code in result.error_codes],
                    }
                )
        imported = time.perf_counter()
        rows = storage.read_reference_history()
        analysis_as_of = datetime.now(UTC)
        stats = {}
        for symbol in SYMBOLS:
            index = tuple(item.symbol for item in catalog.instruments).index(symbol)
            mapping = catalog.mappings[index]
            spec = SeriesSpec(
                series_id=f"h10-pilot-{symbol.replace('/', '-')}",
                market_class="fx",
                market_id="h10",
                market_segment_id=adapter.market_mapping.market_segment_id,
                instrument_id=mapping.instrument_id,
                source_id=adapter.source.source_id,
                price_semantics="REFERENCE",
                price_metric="reference_rate",
                price_unit=symbol.split("/")[0],
                quote_currency=symbol.split("/")[1],
                timeframe="1d",
                aggregation_method="h10-noon-ny",
                calendar_id="weekly",
                max_age=timedelta(days=15),
            )
            series = reference_series(
                spec,
                tuple(
                    row
                    for row in rows
                    if row.observation.instrument.instrument_id == mapping.instrument_id
                ),
                as_of=analysis_as_of,
            )
            cutoffs = tuple(release.available_at for release in manifest)
            analysis = analyze(
                (series,),
                ResearchPlan(cutoffs=cutoffs, holdout_start=analysis_as_of, as_of=analysis_as_of),
            )
            stats[symbol] = {
                "vintages": len(series.observations),
                "samples": [sample.status.value for sample in analysis.instruments[0].samples],
            }
        analyzed = time.perf_counter()
    # This Parquet is a policy-approved local reference projection, not a raw release archive.
    with duckdb.connect() as db:
        data = [
            (
                r.observation.instrument.instrument_id,
                r.observation.observed_at,
                r.observation.available_at,
                (
                    str(value)
                    if (value := r.observation.price_metrics.get("reference_rate")) is not None
                    else None
                ),
            )
            for r in rows
        ]
        db.execute(
            "CREATE TABLE pilot(instrument VARCHAR, observed_at TIMESTAMPTZ, "
            "available_at TIMESTAMPTZ, price VARCHAR)"
        )
        db.executemany("INSERT INTO pilot VALUES (?, ?, ?, ?)", data)
        parquet_path = str(output / "reference.parquet").replace("'", "''")
        db.execute(f"COPY pilot TO '{parquet_path}' (FORMAT PARQUET)")
    cpu_end = resource.getrusage(resource.RUSAGE_SELF)
    report = {
        "source": "Federal Reserve Board H.10",
        "run_at": now.isoformat(),
        "manifest": [
            {
                "release_date": item.release_date.isoformat(),
                "url": item.url,
                "sha256": item.sha256,
                "available_at": item.available_at.isoformat(),
                "last_modified": last_modified[item.url],
            }
            for item in manifest
        ],
        "http_requests": 0 if args.offline else len(manifest),
        "http_bytes": 0 if args.offline else total_bytes,
        "source_bytes": total_bytes,
        "rows": len(rows),
        "missing_prices": sum(
            row.observation.price_metrics.get("reference_rate") is None for row in rows
        ),
        "backfill": reports,
        "analysis": stats,
        "seconds": {
            "download": downloaded - started,
            "normalize_and_write": imported - downloaded,
            "analysis": analyzed - imported,
            "total": time.perf_counter() - started,
        },
        "cpu_user_seconds": cpu_end.ru_utime - cpu_start.ru_utime,
        "cpu_system_seconds": cpu_end.ru_stime - cpu_start.ru_stime,
        "peak_rss_mib": cpu_end.ru_maxrss / 1024,
        "duckdb_bytes": (output / "market.duckdb").stat().st_size,
        "parquet_bytes": (output / "reference.parquet").stat().st_size,
    }
    (output / "report.json").write_text(json.dumps(report, indent=2, ensure_ascii=False))
    print(json.dumps(report, ensure_ascii=False))


if __name__ == "__main__":
    main()
