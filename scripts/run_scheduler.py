"""Compatibility entry point for the local QuantCore scheduler."""

from argparse import ArgumentParser
from pathlib import Path
from sqlite3 import Error as SQLiteError

from pydantic_settings import SettingsError

from quantcore.cli.configuration import load_configuration
from quantcore.core.errors import AdapterError
from quantcore.observability.logging import configure_operational_logging
from quantcore.scheduler.runtime import RunOptions, run_scheduler
from quantcore.storage.base import StorageError


def main(argv: list[str] | None = None) -> int:
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--max-iterations", type=int)
    parser.add_argument("--duration", type=float)
    parser.add_argument("--trigger", action="append", default=[])
    parser.add_argument("--resume", action="append", default=[])
    parser.add_argument("--allow-network", action="store_true")
    args = parser.parse_args(argv)
    if args.max_iterations is not None and args.max_iterations < 1:
        parser.error("INVALID_ITERATIONS")
    if args.duration is not None and not 0 < args.duration <= 31_536_000:
        parser.error("INVALID_DURATION")
    try:
        context = load_configuration(args.config, {})
        config = context.launch
        if config is None:
            raise ValueError("SCHEDULER_CONFIGURATION_REQUIRED")
        settings = context.settings
        configure_operational_logging(settings)
        options = RunOptions(
            max_iterations=args.max_iterations,
            duration=args.duration,
            allow_network=args.allow_network,
            trigger=tuple(args.trigger),
            resume=tuple(args.resume),
        )
        result = run_scheduler(
            config, settings, options, lambda report: print(report.model_dump_json(), flush=True)
        )
    except (OSError, SQLiteError, StorageError, AdapterError, KeyError, ValueError, SettingsError):
        print('{"status":"FAILED","code":"SCHEDULER_STARTUP"}')
        return 2
    if result.code:
        print(result.model_dump_json(), flush=True)
    return 3 if result.status == "INTERRUPTED" else int(result.status == "FAILED")


if __name__ == "__main__":
    raise SystemExit(main())
