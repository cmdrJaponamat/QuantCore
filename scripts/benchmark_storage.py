"""Repeatable local storage smoke test. All observations are synthetic."""

from argparse import ArgumentParser
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from platform import python_version
from tempfile import TemporaryDirectory
from time import perf_counter

import duckdb

from quantcore.adapters.base import SnapshotRequest, SnapshotResult
from quantcore.adapters.synthetic import SyntheticAdapter
from quantcore.storage.base import SaveStatus, StorageFilter
from quantcore.storage.duckdb import DuckDBStorage

START = datetime(2026, 12, 16, tzinfo=UTC)


def make_snapshot(index: int, count: int) -> SnapshotResult:
    adapter = SyntheticAdapter(observed_at=START + timedelta(hours=index))
    result = adapter.fetch_snapshot(
        SnapshotRequest(market=adapter.market_mapping, run_id=f"benchmark-{index}")
    )
    template = result.observations[0]
    return SnapshotResult.model_validate(
        {
            **dict(result),
            "catalog": None,
            "response": result.response.model_copy(
                update={"records_received": count, "records_rejected": 0}
            ),
            "observations": tuple(
                template.model_copy(
                    update={
                        "source_instrument_mapping_id": f"synthetic:benchmark:{item}",
                        "instrument_id": f"synthetic:item:{item}",
                        "minimum_offer_price": Decimal(1000 + item % 997),
                        "listed_quantity": Decimal(1 + item % 43),
                    }
                )
                for item in range(count)
            ),
        }
    )


def main() -> None:
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=30_000)
    parser.add_argument("--snapshots", type=int, default=1)
    args = parser.parse_args()
    if args.rows < 1 or args.snapshots < 1:
        parser.error("--rows и --snapshots должны быть положительными")

    print(f"SYNTHETIC | Python {python_version()} | DuckDB {duckdb.__version__}", flush=True)
    with TemporaryDirectory(prefix="quantcore-storage-benchmark-") as root:
        path = Path(root) / "market.duckdb"
        output = Path(root) / "snapshot.parquet"
        with DuckDBStorage(
            path, clock=lambda: START + timedelta(hours=args.snapshots + 1)
        ) as storage:
            first = make_snapshot(0, args.rows)
            started = perf_counter()
            saved = storage.save_snapshot(first)
            write_time = perf_counter() - started
            assert saved.observations_written == args.rows

            started = perf_counter()
            repeated = storage.save_snapshot(first)
            repeat_time = perf_counter() - started
            assert repeated.status == SaveStatus.DUPLICATE and repeated.duplicates == args.rows

            selection = StorageFilter(start=START, end=START + timedelta(hours=1))
            started = perf_counter()
            assert len(storage.read_observations(selection)) == args.rows
            read_time = perf_counter() - started

            started = perf_counter()
            assert storage.export_parquet(output, selection) == args.rows
            export_time = perf_counter() - started
            print(
                f"rows={args.rows} write={write_time:.3f}s repeat={repeat_time:.3f}s "
                f"read={read_time:.3f}s export={export_time:.3f}s "
                f"parquet_bytes={output.stat().st_size}",
                flush=True,
            )

            additional_write = 0.0
            for index in range(1, args.snapshots):
                result = make_snapshot(index, args.rows)
                started = perf_counter()
                saved = storage.save_snapshot(result)
                additional_write += perf_counter() - started
                assert saved.observations_written == args.rows
            stats = storage.get_storage_stats()
            assert stats.snapshots == args.snapshots
            assert stats.observations == args.rows * args.snapshots
        with duckdb.connect() as database:
            assert database.execute(
                "SELECT count(*) FROM read_parquet(?)", [str(output)]
            ).fetchone() == (args.rows,)
        print(
            f"snapshots={stats.snapshots} observations={stats.observations} "
            f"write_total={write_time + additional_write:.3f}s "
            f"database_bytes_after_close={path.stat().st_size}"
        )


if __name__ == "__main__":
    main()
