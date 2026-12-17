"""Collect one market snapshot and display a metadata-only report."""

from argparse import ArgumentParser
from contextlib import ExitStack
from datetime import UTC, datetime, timedelta
from json import dumps
from pathlib import Path
from sys import stderr

from pydantic import ValidationError

from quantcore.adapters.base import MarketBarRequest, SnapshotRequest
from quantcore.adapters.crypto.adapter import CCXTMarketAdapter
from quantcore.adapters.synthetic import SyntheticAdapter
from quantcore.adapters.umbral import UmbralMarketAdapter
from quantcore.adapters.umbral.config import ATTRIBUTION, ATTRIBUTION_URL
from quantcore.collector.collector import Collector
from quantcore.collector.models import CollectionMode, CollectionRequest, CollectionStatus
from quantcore.config import Settings
from quantcore.core.errors import AdapterError
from quantcore.logging_config import configure_logging
from quantcore.quality.engine import QualityEngine
from quantcore.storage.duckdb import DuckDBStorage

_EXIT_CODES = {
    CollectionStatus.FAILED: 1,
    CollectionStatus.POLICY_BLOCKED: 2,
    CollectionStatus.PARTIAL: 3,
}


def main(argv: list[str] | None = None) -> int:
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--source", required=True, choices=["synthetic", "umbral", "ccxt"])
    parser.add_argument("--mode", choices=["dry-run", "persist"], default="dry-run")
    parser.add_argument("--db", type=Path, help="Путь к базе DuckDB для режима persist.")
    args = parser.parse_args(argv)
    mode = CollectionMode.PERSIST if args.mode == "persist" else CollectionMode.DRY_RUN

    try:
        settings = Settings()
        configure_logging(settings.log_level)
        with ExitStack() as resources:
            if args.source == "synthetic":
                adapter = SyntheticAdapter(observed_at=datetime.now(UTC) - timedelta(seconds=1))
            elif args.source == "ccxt":
                adapter = resources.enter_context(CCXTMarketAdapter())
            else:
                adapter = resources.enter_context(UmbralMarketAdapter())
                print(f"{ATTRIBUTION} — {ATTRIBUTION_URL}", file=stderr)

            storage = None
            if mode == CollectionMode.PERSIST:
                storage = DuckDBStorage(args.db or settings.data_dir / f"{args.source}.duckdb")
                resources.callback(storage.close)
            collector = Collector(adapter, storage=storage, quality=QualityEngine(settings.quality))
            if isinstance(adapter, CCXTMarketAdapter):
                reports = []
                config = adapter.config
                for symbol in config.symbols:
                    for timeframe in config.timeframes:
                        report = collector.collect(
                            CollectionRequest(
                                mode=mode,
                                bar_request=MarketBarRequest(
                                    market=adapter.market_mapping,
                                    symbol=symbol,
                                    timeframe=timeframe,
                                    limit=config.limit,
                                ),
                            )
                        )
                        reports.append(report)
                        if report.status in (
                            CollectionStatus.FAILED,
                            CollectionStatus.POLICY_BLOCKED,
                        ):
                            break
                    if reports[-1].status in (
                        CollectionStatus.FAILED,
                        CollectionStatus.POLICY_BLOCKED,
                    ):
                        break
            else:
                reports = [
                    collector.collect(
                        CollectionRequest(
                            mode=mode,
                            snapshot_request=SnapshotRequest(market=adapter.market_mapping),
                        )
                    )
                ]
    except (ValidationError, AdapterError):
        print(
            dumps(
                {"error_category": "CONFIGURATION", "message": "Проверьте переменные QUANTCORE_*."},
                ensure_ascii=False,
            )
        )
        return 2

    for report in reports:
        print(report.model_dump_json())
    return next(
        (
            _EXIT_CODES[status]
            for status in (
                CollectionStatus.FAILED,
                CollectionStatus.POLICY_BLOCKED,
                CollectionStatus.PARTIAL,
            )
            if any(report.status == status for report in reports)
        ),
        0,
    )


if __name__ == "__main__":
    raise SystemExit(main())
