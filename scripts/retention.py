"""Диагностика сроков хранения в существующей базе QuantCore."""

import json
from argparse import ArgumentParser
from pathlib import Path

from duckdb import Error as DuckDBError
from pydantic import ValidationError

from quantcore.config import Settings
from quantcore.storage.base import StorageError
from quantcore.storage.duckdb import DuckDBStorage
from quantcore.storage.raw import RawArchive
from quantcore.storage.retention import RetentionMode, RetentionOptions, RetentionStatus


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
        options = RetentionOptions(
            batch_size=(
                args.batch_size if args.batch_size is not None else settings.retention_batch_size
            )
        )
        raw_dir = args.raw_dir or settings.retention_raw_dir
        storage = DuckDBStorage(
            args.db, managed_exports_root=args.exports_dir or settings.retention_exports_dir
        )
        try:
            if mode == RetentionMode.PLAN:
                storage.open_existing_for_plan()
            else:
                storage.initialize()
            report = storage.retain(
                mode, options=options, raw=RawArchive(raw_dir) if raw_dir else None
            )
        finally:
            storage.close()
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
