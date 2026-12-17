"""Compose existing application services for one-shot operations."""

from collections.abc import Callable
from contextlib import ExitStack
from datetime import UTC, datetime, timedelta
from pathlib import Path

from pydantic import PositiveInt

from quantcore.adapters.base import MarketBarRequest, MarketRequest, SnapshotRequest
from quantcore.adapters.crypto.adapter import CCXTMarketAdapter
from quantcore.adapters.synthetic import SyntheticAdapter, SyntheticHistoryAdapter
from quantcore.adapters.umbral import UmbralMarketAdapter
from quantcore.backfill.checkpoints import CheckpointStore
from quantcore.backfill.engine import BackfillEngine
from quantcore.backfill.models import BackfillReport, BackfillRequest, TimeRange
from quantcore.collector.collector import Collector
from quantcore.collector.models import (
    CollectionMode,
    CollectionRequest,
    CollectionRun,
    CollectionStatus,
)
from quantcore.config import Settings
from quantcore.core.enums import MarketDataType, Resolution
from quantcore.core.models import DomainModel
from quantcore.quality.engine import QualityEngine
from quantcore.scheduler.launch import AdapterKind, SourceBinding
from quantcore.storage.base import StorageError
from quantcore.storage.duckdb import DuckDBStorage
from quantcore.storage.ownership import writer_lease
from quantcore.storage.raw import RawArchive
from quantcore.storage.retention import RetentionMode, RetentionOptions, RetentionReport


class CollectionOptions(DomainModel):
    source: AdapterKind
    mode: CollectionMode = CollectionMode.DRY_RUN


class BackfillOptions(CollectionOptions):
    interval: TimeRange
    resolution: Resolution | None = None
    instruments: tuple[str, ...] = ()
    checkpoint_dir: Path | None = None
    resume_id: str | None = None
    batch_size: PositiveInt | None = None
    request_budget: PositiveInt | None = None


def collect(
    options: CollectionOptions,
    settings: Settings,
    path: Path,
    *,
    binding: SourceBinding | None = None,
    database_factory: Callable[[Path], DuckDBStorage] = DuckDBStorage,
    umbral_factory: Callable[[], UmbralMarketAdapter] = UmbralMarketAdapter,
) -> tuple[CollectionRun, ...]:
    if options.source != "synthetic" and not settings.network_enabled(True):
        raise ValueError("NETWORK_DISABLED")
    with ExitStack() as resources:
        if options.source == "synthetic":
            adapter = SyntheticAdapter(observed_at=datetime.now(UTC) - timedelta(seconds=1))
        elif options.source == "umbral":
            adapter = resources.enter_context(
                UmbralMarketAdapter(binding.umbral) if binding else umbral_factory()
            )
        else:
            adapter = resources.enter_context(CCXTMarketAdapter(binding.ccxt if binding else None))
        storage = None
        if options.mode == CollectionMode.PERSIST:
            resources.enter_context(writer_lease(path))
            storage = database_factory(path)
            resources.callback(storage.close)
        collector = Collector(
            adapter,
            storage=storage,
            quality=QualityEngine(settings.quality),
            history_size=settings.collector_history_size,
        )
        if options.source != "ccxt":
            spec = CollectionRequest(
                mode=options.mode,
                snapshot_request=SnapshotRequest(market=adapter.market_mapping),
            )
            return (collector.collect(spec),)
        reports = []
        config = adapter.config
        for symbol in config.symbols:
            for timeframe in config.timeframes:
                spec = CollectionRequest(
                    mode=options.mode,
                    bar_request=MarketBarRequest(
                        market=adapter.market_mapping,
                        symbol=symbol,
                        timeframe=timeframe,
                        limit=config.limit,
                    ),
                )
                report = collector.collect(spec)
                reports.append(report)
                if report.status in (CollectionStatus.FAILED, CollectionStatus.POLICY_BLOCKED):
                    return tuple(reports)
        return tuple(reports)


def backfill(
    options: BackfillOptions,
    settings: Settings,
    path: Path,
    *,
    binding: SourceBinding | None = None,
) -> BackfillReport:
    if options.source != "synthetic" and not settings.network_enabled(True):
        raise ValueError("NETWORK_DISABLED")
    with ExitStack() as resources:
        if (
            options.resume_id
            and options.mode == CollectionMode.DRY_RUN
            and not options.checkpoint_dir
        ):
            raise ValueError("CHECKPOINT_DIRECTORY_REQUIRED")
        resolution = options.resolution
        if options.source == "synthetic":
            adapter = SyntheticHistoryAdapter(observed_at=datetime.now(UTC) - timedelta(seconds=1))
            catalog = adapter.get_instruments(MarketRequest(market=adapter.market_mapping))
            instruments = tuple(
                item
                for item in catalog.mappings
                if not options.instruments
                or item.source_instrument_mapping_id in options.instruments
            )
            if options.instruments and len(instruments) != len(options.instruments):
                raise ValueError("UNKNOWN_INSTRUMENT")
            data_type = MarketDataType.OFFER_HISTORY
        elif options.source == "umbral":
            if not options.instruments:
                raise ValueError("INSTRUMENT_REQUIRED")
            adapter = resources.enter_context(
                UmbralMarketAdapter(binding.umbral if binding else None)
            )
            instruments = tuple(
                adapter.historical_instrument(item.partition(":")[0], item.partition(":")[2])
                for item in options.instruments
            )
            data_type = MarketDataType.OFFER_HISTORY
        else:
            adapter = resources.enter_context(CCXTMarketAdapter(binding.ccxt if binding else None))
            instruments = options.instruments or adapter.config.symbols
            resolution = resolution or adapter.config.timeframes[0]
            data_type = MarketDataType.MARKET_BAR
        request = BackfillRequest(
            market=adapter.market_mapping,
            instruments=instruments,
            data_type=data_type,
            resolution=resolution or Resolution.HOURLY,
            interval=options.interval,
            mode=options.mode,
            batch_size=options.batch_size or settings.backfill_batch_size,
            request_budget=options.request_budget or settings.backfill_request_budget,
            resume_id=options.resume_id,
        )
        storage = None
        directory = options.checkpoint_dir
        if options.mode == CollectionMode.PERSIST:
            resources.enter_context(writer_lease(path))
            storage = DuckDBStorage(path)
            resources.callback(storage.close)
            directory = directory or path.with_suffix(".backfill")
        return BackfillEngine(
            adapter,
            storage=storage,
            quality=QualityEngine(settings.quality),
            checkpoints=CheckpointStore(directory) if directory else None,
        ).run(request)


def retention(
    mode: RetentionMode,
    settings: Settings,
    path: Path,
    *,
    raw_dir: Path | None = None,
    exports_dir: Path | None = None,
    batch_size: int | None = None,
) -> RetentionReport:
    if not path.is_file():
        raise StorageError("DATABASE_NOT_FOUND")
    options = RetentionOptions(
        batch_size=settings.retention_batch_size if batch_size is None else batch_size
    )
    raw_root = raw_dir or settings.retention_raw_dir
    storage = DuckDBStorage(
        path, managed_exports_root=exports_dir or settings.retention_exports_dir
    )
    with ExitStack() as resources:
        if mode == RetentionMode.EXECUTE:
            resources.enter_context(writer_lease(path))
        resources.callback(storage.close)
        if mode == RetentionMode.PLAN:
            storage.open_existing_for_plan()
        else:
            storage.initialize()
        raw = (
            RawArchive(raw_root, max_uncompressed_bytes=settings.raw_max_uncompressed_bytes)
            if raw_root
            else None
        )
        return storage.retain(mode, options=options, raw=raw)
