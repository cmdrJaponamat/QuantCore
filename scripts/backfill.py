"""Ограниченный импорт исторических наблюдений с отчётом и возобновлением."""

from argparse import ArgumentParser
from contextlib import ExitStack
from datetime import UTC, datetime, timedelta
from json import dumps
from pathlib import Path
from sys import stderr

from pydantic import ValidationError

from quantcore.adapters.base import MarketRequest
from quantcore.adapters.crypto.adapter import CCXTMarketAdapter
from quantcore.adapters.synthetic import SyntheticHistoryAdapter
from quantcore.adapters.umbral import UmbralMarketAdapter
from quantcore.adapters.umbral.config import ATTRIBUTION, ATTRIBUTION_URL
from quantcore.backfill.checkpoints import CheckpointStore
from quantcore.backfill.engine import BackfillEngine
from quantcore.backfill.models import BackfillRequest, BackfillStatus, TimeRange
from quantcore.collector.models import CollectionMode
from quantcore.config import Settings
from quantcore.core.enums import MarketDataType, Resolution
from quantcore.core.errors import AdapterError
from quantcore.logging_config import configure_logging
from quantcore.quality.engine import QualityEngine
from quantcore.storage.base import StorageError
from quantcore.storage.duckdb import DuckDBStorage

_EXIT_CODES = {
    BackfillStatus.FAILED: 1,
    BackfillStatus.POLICY_BLOCKED: 2,
    BackfillStatus.PARTIAL: 3,
    BackfillStatus.INTERRUPTED: 4,
}


def main(argv: list[str] | None = None) -> int:
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--source", required=True, choices=["synthetic", "umbral", "ccxt"])
    parser.add_argument("--mode", choices=["dry-run", "persist"], default="dry-run")
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    parser.add_argument("--resolution", choices=[item.value for item in Resolution])
    parser.add_argument("--instrument", action="append", help="Инструмент, для Umbral ID[:bkey].")
    parser.add_argument("--db", type=Path)
    parser.add_argument("--checkpoint-dir", type=Path)
    parser.add_argument("--resume-id")
    parser.add_argument("--batch-size", type=int)
    parser.add_argument("--request-budget", type=int)
    args = parser.parse_args(argv)
    mode = CollectionMode.PERSIST if args.mode == "persist" else CollectionMode.DRY_RUN
    if args.resume_id and mode == CollectionMode.DRY_RUN and not args.checkpoint_dir:
        parser.error("--resume-id для dry-run требует --checkpoint-dir")
    if args.source == "umbral" and not args.instrument:
        parser.error("для Umbral укажите --instrument с ID предмета")

    try:
        settings = Settings()
        interval = TimeRange(start=args.start, end=args.end)
        configure_logging(settings.log_level)
        with ExitStack() as context:
            resolution = args.resolution
            if args.source == "synthetic":
                adapter = SyntheticHistoryAdapter(
                    observed_at=datetime.now(UTC) - timedelta(seconds=1)
                )
                catalog = adapter.get_instruments(MarketRequest(market=adapter.market_mapping))
                instruments = tuple(
                    item
                    for item in catalog.mappings
                    if not args.instrument or item.source_instrument_mapping_id in args.instrument
                )
                if args.instrument and len(instruments) != len(args.instrument):
                    parser.error("для синтетики задайте ID из каталога или пропустите --instrument")
                data_type = MarketDataType.OFFER_HISTORY
            elif args.source == "umbral":
                adapter = context.enter_context(UmbralMarketAdapter())
                instruments = tuple(
                    adapter.historical_instrument(item.partition(":")[0], item.partition(":")[2])
                    for item in args.instrument
                )
                data_type = MarketDataType.OFFER_HISTORY
                print(f"{ATTRIBUTION} — {ATTRIBUTION_URL}", file=stderr)
            else:
                adapter = context.enter_context(CCXTMarketAdapter())
                instruments = tuple(args.instrument or adapter.config.symbols)
                resolution = resolution or adapter.config.timeframes[0]
                data_type = MarketDataType.MARKET_BAR
            request = BackfillRequest(
                market=adapter.market_mapping,
                instruments=instruments,
                data_type=data_type,
                resolution=resolution or Resolution.HOURLY,
                interval=interval,
                mode=mode,
                batch_size=settings.backfill_batch_size
                if args.batch_size is None
                else args.batch_size,
                request_budget=(
                    settings.backfill_request_budget
                    if args.request_budget is None
                    else args.request_budget
                ),
                resume_id=args.resume_id,
            )
            storage = None
            directory = args.checkpoint_dir
            if mode == CollectionMode.PERSIST:
                path = args.db or settings.data_dir / f"{args.source}.duckdb"
                storage = DuckDBStorage(path)
                context.callback(storage.close)
                directory = directory or path.with_suffix(".backfill")
            engine = BackfillEngine(
                adapter,
                storage=storage,
                quality=QualityEngine(settings.quality),
                checkpoints=CheckpointStore(directory) if directory else None,
            )
            report = engine.run(request)
    except (ValidationError, AdapterError, StorageError):
        print(dumps({"status": "FAILED", "error_codes": ["REQUEST_OR_CHECKPOINT"]}))
        return 2
    print(report.model_dump_json())
    return _EXIT_CODES.get(report.status, 0)


if __name__ == "__main__":
    raise SystemExit(main())
