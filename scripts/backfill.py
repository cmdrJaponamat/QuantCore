"""Ограниченный импорт исторических наблюдений с отчётом и возобновлением."""

from argparse import ArgumentParser
from json import dumps
from pathlib import Path
from sys import stderr

from pydantic_settings import SettingsError

from quantcore.adapters.umbral.config import ATTRIBUTION, ATTRIBUTION_URL
from quantcore.backfill.models import BackfillStatus, TimeRange
from quantcore.cli.actions import BackfillOptions, backfill
from quantcore.cli.configuration import load_configuration
from quantcore.collector.models import CollectionMode
from quantcore.core.enums import Resolution
from quantcore.core.errors import AdapterError
from quantcore.logging_config import configure_logging
from quantcore.storage.base import StorageError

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
    parser.add_argument("--config", type=Path)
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
        context = load_configuration(
            args.config, {"storage_path": args.db} if args.db is not None else {}
        )
        settings = context.settings
        interval = TimeRange(start=args.start, end=args.end)
        configure_logging(settings.log_level)
        if args.source == "umbral":
            print(f"{ATTRIBUTION} — {ATTRIBUTION_URL}", file=stderr)
        report = backfill(
            BackfillOptions(
                source=args.source,
                mode=mode,
                interval=interval,
                resolution=args.resolution,
                instruments=tuple(args.instrument or ()),
                checkpoint_dir=args.checkpoint_dir,
                resume_id=args.resume_id,
                batch_size=args.batch_size,
                request_budget=args.request_budget,
            ),
            settings,
            settings.storage_path or settings.data_dir / f"{args.source}.duckdb",
            binding=context.adapters.get(args.source),
        )
    except (ValueError, SettingsError, AdapterError, StorageError, OSError):
        print(dumps({"status": "FAILED", "error_codes": ["REQUEST_OR_CHECKPOINT"]}))
        return 2
    print(report.model_dump_json())
    return _EXIT_CODES.get(report.status, 0)


if __name__ == "__main__":
    raise SystemExit(main())
