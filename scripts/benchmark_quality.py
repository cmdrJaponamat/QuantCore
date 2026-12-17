"""Repeatable local comparison of mandatory validation and full quality checks."""

from argparse import ArgumentParser
from datetime import timedelta
from decimal import Decimal
from json import dumps, loads
from pathlib import Path
from platform import python_version
from resource import RUSAGE_SELF, getrusage
from subprocess import check_output
from sys import executable
from tempfile import TemporaryDirectory
from time import perf_counter

import duckdb
from benchmark_storage import START, make_snapshot

from quantcore.adapters.base import (
    HistoryRequest,
    InstrumentCatalog,
    MarketBarRequest,
    MarketBarResult,
    MarketRequest,
    SnapshotRequest,
)
from quantcore.adapters.synthetic import SyntheticHistoryAdapter
from quantcore.collector.collector import Collector
from quantcore.collector.models import CollectionMode, CollectionRequest, CollectionStatus
from quantcore.core.bars import MarketBar, PriceSemantics, StandardPriceMetric
from quantcore.core.enums import (
    Completeness,
    InstrumentType,
    MarketDataType,
    Resolution,
    SnapshotStatus,
)
from quantcore.core.models import Instrument
from quantcore.quality.engine import QualityEngine
from quantcore.quality.models import QualitySettings
from quantcore.storage.duckdb import DuckDBStorage

HOUR = timedelta(hours=1)
BAR_COUNT = 120
HISTORY_PACKETS = 4
HISTORY_ROWS = 24


class Fixture(SyntheticHistoryAdapter):
    def __init__(self, offers: int):
        super().__init__(observed_at=START + 7 * 24 * HOUR)
        self.snapshot = make_snapshot(0, offers)

    @property
    def source(self):
        source = super().source
        caps = source.capabilities.model_copy(
            update={
                "data_types": source.capabilities.data_types | {MarketDataType.MARKET_BAR},
                "bar_resolutions": frozenset({Resolution.HOURLY}),
            }
        )
        return source.model_copy(update={"capabilities": caps})

    def fetch_snapshot(self, request):
        result = self.snapshot
        return result.model_copy(
            update={
                "provenance": result.provenance.model_copy(update={"run_id": request.run_id}),
            }
        )

    def fetch_bars(self, request):
        response, provenance = self._response(request)
        instrument = Instrument(
            instrument_id="benchmark-spot",
            instrument_type=InstrumentType.SPOT_PAIR,
            namespace="benchmark",
            instrument_key="spot",
            symbol=request.symbol,
            base_asset="TEST",
            quote_asset="USD",
            unit_of_measure="TEST",
        )
        rows = []
        for index in range(BAR_COUNT):
            at = request.start + index * HOUR
            value = Decimal(300 if index == BAR_COUNT // 2 else 100 + index % 4)
            rows.append(
                MarketBar(
                    source_id=self.source.source_id,
                    market_segment_id=request.market.market_segment_id,
                    instrument_id=instrument.instrument_id,
                    timeframe=request.timeframe,
                    open_time=at,
                    close_time=at + HOUR,
                    open=value,
                    high=value,
                    low=value,
                    close=value,
                    volume=0,
                    quote_currency="USD",
                    volume_unit="TEST",
                    is_closed=True,
                    received_at=response.received_at,
                    available_at=response.received_at,
                    provenance=provenance,
                    price_semantics=PriceSemantics.TRADE_BASED,
                    price_metric=StandardPriceMetric.EXECUTED_TRADE,
                )
            )
        return MarketBarResult(
            market=request.market,
            source_type=self.source.source_type,
            response=response.model_copy(
                update={"records_received": BAR_COUNT, "records_rejected": 0}
            ),
            provenance=provenance,
            usage_policy=self.usage_policy,
            status=SnapshotStatus.NEW,
            symbol=request.symbol,
            timeframe=request.timeframe,
            observations=tuple(rows),
            catalog=InstrumentCatalog(
                market=request.market,
                source_type=self.source.source_type,
                instruments=(instrument,),
                mappings=(),
                completeness=Completeness.COMPLETE,
            ),
        )


def run_case(variant: str, offers: int) -> dict:
    adapter = Fixture(offers)
    market = adapter.market_mapping
    instrument = adapter.get_instruments(MarketRequest(market=market)).mappings[0]
    requests = [
        CollectionRequest(
            mode=CollectionMode.PERSIST, snapshot_request=SnapshotRequest(market=market)
        ),
        CollectionRequest(
            mode=CollectionMode.PERSIST,
            bar_request=MarketBarRequest(
                market=market,
                symbol="TEST/USD",
                timeframe=Resolution.HOURLY,
                limit=BAR_COUNT,
                start=START,
                end=START + BAR_COUNT * HOUR,
            ),
        ),
    ]
    for index in range(HISTORY_PACKETS):
        start = START + index * HISTORY_ROWS * HOUR
        requests.append(
            CollectionRequest(
                mode=CollectionMode.PERSIST,
                history_request=HistoryRequest(
                    market=market,
                    instrument=instrument,
                    resolution=Resolution.HOURLY,
                    period_start=start,
                    period_end=start + HISTORY_ROWS * HOUR,
                    limit=HISTORY_ROWS,
                ),
            )
        )
    settings = (
        QualitySettings()
        if variant == "quality"
        else QualitySettings(
            enabled_rules=frozenset(),
            persist_annotations=False,
        )
    )

    def clock():
        return START + 8 * 24 * HOUR

    with TemporaryDirectory(prefix="quantcore-quality-benchmark-") as directory:
        path = Path(directory) / "market.duckdb"
        with DuckDBStorage(path, clock=clock) as storage:
            collector = Collector(
                adapter, storage=storage, quality=QualityEngine(settings), clock=clock
            )
            started = perf_counter()
            results = [collector.collect(request) for request in requests]
            seconds = perf_counter() - started
            assert all(result.status == CollectionStatus.SUCCESS for result in results)
            findings = sum(sum(result.quality.findings_by_rule.values()) for result in results)
            observed = sum(result.records_validated for result in results)
            saved = sum(result.records_saved for result in results)
            assert saved == observed == offers + BAR_COUNT + HISTORY_PACKETS * HISTORY_ROWS
        with duckdb.connect(str(path), read_only=True) as db:
            annotations, annotation_bytes = db.execute(
                "SELECT count(*), coalesce(sum(strlen(CAST(report_json AS VARCHAR))), 0) "
                "FROM quality_assessments"
            ).fetchone()
        return {
            "variant": variant,
            "seconds": seconds,
            "throughput": observed / seconds,
            "observations": observed,
            "offers": offers,
            "market_bars": BAR_COUNT,
            "history_packets": HISTORY_PACKETS,
            "history_rows": HISTORY_PACKETS * HISTORY_ROWS,
            "findings": findings,
            "annotations": annotations,
            "annotation_json_bytes": annotation_bytes,
            "db_bytes": path.stat().st_size,
            "peak_rss_kib": getrusage(RUSAGE_SELF).ru_maxrss,
        }


def main() -> None:
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--offers", type=int, default=30_000)
    parser.add_argument("--variant", choices=("baseline", "quality"))
    args = parser.parse_args()
    if args.offers < 1:
        parser.error("--offers должен быть положительным")
    if args.variant:
        print(dumps(run_case(args.variant, args.offers)))
        return
    results = [
        loads(
            check_output([executable, __file__, "--variant", variant, "--offers", str(args.offers)])
        )
        for variant in ("baseline", "quality")
    ]
    baseline, quality = results
    print(
        dumps(
            {
                "python": python_version(),
                "duckdb": duckdb.__version__,
                "runs": results,
                "additional_seconds": quality["seconds"] - baseline["seconds"],
                "additional_db_bytes": quality["db_bytes"] - baseline["db_bytes"],
            }
        )
    )


if __name__ == "__main__":
    main()
