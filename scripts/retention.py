"""Диагностика сроков хранения в существующей базе QuantCore."""

import json
from argparse import ArgumentParser
from pathlib import Path

from duckdb import Error as DuckDBError
from pydantic import ValidationError

from quantcore.cli.actions import retention
from quantcore.config import Settings
from quantcore.storage.base import StorageError
from quantcore.storage.retention import RetentionMode, RetentionStatus


def main() -> int:
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, required=True)
    parser.add_argument("--mode", choices=("plan", "execute"), default="plan")
    parser.add_argument("--raw-dir", type=Path)
    parser.add_argument("--exports-dir", type=Path)
    parser.add_argument("--batch-size", type=int)
    args = parser.parse_args()
    if not args.db.is_file():
        print(json.dumps({"status": "FAILED", "error_codes": ["DATABASE_NOT_FOUND"]}))
        return 2
    mode = RetentionMode(args.mode.upper())
    try:
        settings = Settings()
        report = retention(
            mode,
            settings,
            args.db,
            raw_dir=args.raw_dir,
            exports_dir=args.exports_dir,
            batch_size=args.batch_size,
        )
        print(report.model_dump_json())
        return int(report.status != RetentionStatus.COMPLETE)
    except ValidationError:
        print(json.dumps({"status": "FAILED", "error_codes": ["INVALID_CONFIGURATION"]}))
        return 2
    except (DuckDBError, StorageError, OSError):
        print(json.dumps({"status": "FAILED", "error_codes": ["STORAGE_UNAVAILABLE"]}))
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
