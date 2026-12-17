"""Collect one market snapshot and display a metadata-only report."""

from argparse import ArgumentParser
from json import dumps
from pathlib import Path
from sys import stderr

from pydantic_settings import SettingsError

from quantcore.adapters.umbral import UmbralMarketAdapter
from quantcore.adapters.umbral.config import ATTRIBUTION, ATTRIBUTION_URL
from quantcore.cli.actions import CollectionOptions, collect
from quantcore.cli.configuration import load_configuration
from quantcore.collector.models import CollectionMode, CollectionStatus
from quantcore.core.errors import AdapterError
from quantcore.logging_config import configure_logging
from quantcore.storage.base import StorageError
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
    parser.add_argument("--config", type=Path)
    parser.add_argument("--db", type=Path, help="Путь к базе DuckDB для режима persist.")
    args = parser.parse_args(argv)
    mode = CollectionMode.PERSIST if args.mode == "persist" else CollectionMode.DRY_RUN

    try:
        context = load_configuration(
            args.config, {"storage_path": args.db} if args.db is not None else {}
        )
        settings = context.settings
        configure_logging(settings.log_level)
        if args.source == "umbral":
            print(f"{ATTRIBUTION} — {ATTRIBUTION_URL}", file=stderr)
        reports = collect(
            CollectionOptions(source=args.source, mode=mode),
            settings,
            settings.storage_path or settings.data_dir / f"{args.source}.duckdb",
            binding=context.adapters.get(args.source),
            database_factory=DuckDBStorage,
            umbral_factory=UmbralMarketAdapter,
        )
    except (ValueError, SettingsError, AdapterError, OSError, StorageError):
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
