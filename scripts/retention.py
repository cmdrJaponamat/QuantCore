"""Диагностика сроков хранения в существующей базе QuantCore."""

import json
from argparse import ArgumentParser
from pathlib import Path

from duckdb import Error as DuckDBError
from pydantic_settings import SettingsError

from quantcore.cli.actions import retention
from quantcore.cli.configuration import load_configuration
from quantcore.storage.base import StorageError
from quantcore.storage.retention import RetentionMode, RetentionStatus


def main() -> int:
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path)
    parser.add_argument("--db", type=Path)
    parser.add_argument("--mode", choices=("plan", "execute"), default="plan")
    parser.add_argument("--raw-dir", type=Path)
    parser.add_argument("--exports-dir", type=Path)
    parser.add_argument("--batch-size", type=int)
    args = parser.parse_args()
    mode = RetentionMode(args.mode.upper())
    try:
        context = load_configuration(
            args.config, {"storage_path": args.db} if args.db is not None else {}
        )
        settings = context.settings
        if not context.market_path.is_file():
            print(json.dumps({"status": "FAILED", "error_codes": ["DATABASE_NOT_FOUND"]}))
            return 2
        report = retention(
            mode,
            settings,
            context.market_path,
            raw_dir=args.raw_dir,
            exports_dir=args.exports_dir,
            batch_size=args.batch_size,
        )
        print(report.model_dump_json())
        return int(report.status != RetentionStatus.COMPLETE)
    except (ValueError, SettingsError):
        print(json.dumps({"status": "FAILED", "error_codes": ["INVALID_CONFIGURATION"]}))
        return 2
    except (DuckDBError, StorageError, OSError):
        print(json.dumps({"status": "FAILED", "error_codes": ["STORAGE_UNAVAILABLE"]}))
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
