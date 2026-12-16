"""Repeatable retention benchmark on synthetic snapshots in a temporary directory."""

from argparse import ArgumentParser
from datetime import timedelta
from pathlib import Path
from platform import python_version
from tempfile import TemporaryDirectory
from time import perf_counter

import duckdb
from benchmark_storage import START, make_snapshot

from quantcore.adapters.base import SnapshotResult
from quantcore.storage.duckdb import DuckDBStorage
from quantcore.storage.retention import RetentionMode


def main() -> None:
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--rows-per-snapshot", type=int, default=10_000)
    args = parser.parse_args()
    if args.rows_per_snapshot < 1:
        parser.error("--rows-per-snapshot должен быть положительным")
    print(f"SYNTHETIC | Python {python_version()} | DuckDB {duckdb.__version__}", flush=True)

    def size(path: Path) -> int:
        return sum(
            file.stat().st_size
            for file in (path, path.with_suffix(path.suffix + ".wal"))
            if file.is_file()
        )

    now = [START + timedelta(hours=3)]
    with TemporaryDirectory(prefix="quantcore-retention-benchmark-") as root:
        path = Path(root) / "market.duckdb"
        compact = Path(root) / "compact.duckdb"
        with DuckDBStorage(path, clock=lambda: now[0]) as storage:
            for index, hours in enumerate((4, 6, 48)):
                original = make_snapshot(index, args.rows_per_snapshot)
                policy_id = f"synthetic-retention-benchmark-{index}"
                fixture = SnapshotResult.model_validate(
                    {
                        **dict(original),
                        "provenance": original.provenance.model_copy(
                            update={"usage_policy_id": policy_id}
                        ),
                        "usage_policy": original.usage_policy.model_copy(
                            update={
                                "usage_policy_id": policy_id,
                                "allowed_retention_period": timedelta(hours=hours),
                            }
                        ),
                    }
                )
                storage.save_snapshot(fixture)
        initial = size(path)
        now[0] = START + timedelta(hours=12)
        with DuckDBStorage(path, clock=lambda: now[0]) as storage:
            started = perf_counter()
            plan = storage.retain()
            plan_time = perf_counter() - started
            started = perf_counter()
            report = storage.retain(RetentionMode.EXECUTE)
            delete_time = perf_counter() - started
            remaining = storage.get_storage_stats().observations
            deleted = 3 * args.rows_per_snapshot - remaining
            assert remaining == args.rows_per_snapshot and report.pending_operations == 0
            assert report.deleted_records == plan.expired_records == deleted + 4
            after_sql = size(path)
        with duckdb.connect(str(path)) as db:
            db.execute("CHECKPOINT")
            checkpoint = size(path)
            free_blocks = db.execute("SELECT free_blocks FROM pragma_database_size()").fetchone()[0]
            filename = str(compact).replace("'", "''")
            db.execute(f"ATTACH '{filename}' AS compact")
            db.execute("COPY FROM DATABASE market TO compact")
            assert (
                db.execute("SELECT count(*) FROM compact.market_offer_observations").fetchone()[0]
                == remaining
            )
            db.execute("DETACH compact")
        print(
            f"observations={3 * args.rows_per_snapshot} deleted_observations={deleted} "
            f"retained_observations={remaining} deleted_records={report.deleted_records} "
            f"plan_seconds={plan_time:.6f} execute_seconds={delete_time:.6f}",
            flush=True,
        )
        print(
            f"bytes_before={initial} bytes_after_sql_including_wal={after_sql} "
            f"bytes_after_checkpoint={checkpoint} free_blocks_after_checkpoint={free_blocks} "
            f"bytes_compacted_copy={size(compact)}",
            flush=True,
        )


if __name__ == "__main__":
    main()
