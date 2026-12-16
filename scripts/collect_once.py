"""Collect one market snapshot and display a metadata-only report."""

from argparse import ArgumentParser
from contextlib import ExitStack
from datetime import UTC, datetime, timedelta
from pathlib import Path
from sys import stderr

from pydantic import ValidationError

from quantcore.adapters.base import SnapshotRequest
from quantcore.adapters.synthetic import SyntheticAdapter
from quantcore.adapters.umbral import UmbralMarketAdapter
from quantcore.adapters.umbral.config import ATTRIBUTION, ATTRIBUTION_URL
from quantcore.collector.collector import Collector
from quantcore.collector.models import CollectionMode, CollectionRequest, CollectionStatus
from quantcore.config import Settings
from quantcore.logging_config import configure_logging
from quantcore.storage.duckdb import DuckDBStorage

_EXIT_CODES = {
    CollectionStatus.FAILED: 1,
    CollectionStatus.POLICY_BLOCKED: 2,
    CollectionStatus.PARTIAL: 3,
}


def main(argv: list[str] | None = None) -> int:
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--source", required=True, choices=["synthetic", "umbral"])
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
            else:
                adapter = resources.enter_context(UmbralMarketAdapter())
                print(f"{ATTRIBUTION} — {ATTRIBUTION_URL}", file=stderr)

            storage = None
            if mode == CollectionMode.PERSIST:
                storage = DuckDBStorage(args.db or settings.data_dir / f"{args.source}.duckdb")
                resources.callback(storage.close)
            collector = Collector(adapter, storage=storage)
            report = collector.collect(
                CollectionRequest(
                    mode=mode,
                    snapshot_request=SnapshotRequest(market=adapter.market_mapping),
                )
            )
    except ValidationError:
        print("Некорректная конфигурация. Проверьте переменные QUANTCORE_*.")
        return 2

    print(report.model_dump_json(indent=2))
    return _EXIT_CODES.get(report.status, 0)


if __name__ == "__main__":
    raise SystemExit(main())
