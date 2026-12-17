"""Measure local CLI and bounded operational telemetry on synthetic data."""

import json
import logging
import subprocess
import sys
from argparse import ArgumentParser
from datetime import UTC, datetime, timedelta
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter

from quantcore.adapters.base import SnapshotRequest
from quantcore.adapters.synthetic import SyntheticAdapter
from quantcore.config import Settings
from quantcore.observability.inspection import Inspector
from quantcore.observability.logging import (
    OperationalFormatter,
    configure_operational_logging,
    event,
)
from quantcore.scheduler.models import JobOutcome, JobReport, JobState, JobStatus
from quantcore.scheduler.state import StateStore
from quantcore.storage.duckdb import DuckDBStorage


def elapsed(function) -> float:
    start = perf_counter()
    function()
    return (perf_counter() - start) * 1000


def run(iterations: int) -> dict:
    with TemporaryDirectory(prefix="quantcore-observation-") as directory:
        root = Path(directory)
        db_path = root / "market.duckdb"
        ops = root / "jobs.sqlite3"
        when = datetime.now(UTC)
        adapter = SyntheticAdapter(observed_at=when - timedelta(seconds=5))
        with DuckDBStorage(db_path) as storage:
            storage.save_snapshot(
                adapter.fetch_snapshot(SnapshotRequest(market=adapter.market_mapping))
            )
        state = JobState(config_id="benchmark", next_scheduled_at=when)
        with StateStore(ops) as owner:
            initial = ops.stat().st_size
            changes = []
            for sequence in range(iterations):
                report = JobReport(
                    job_id="fixture",
                    run_id=f"run-{sequence}",
                    job_type="RETENTION",
                    scheduled_at=when,
                    started_at=when,
                    finished_at=when,
                    duration_seconds=0.01,
                    delay_seconds=0.002,
                    attempt=1,
                    status=JobStatus.SUCCESS,
                    outcome=JobOutcome(
                        status=JobStatus.SUCCESS,
                        records_deleted=0,
                        files_deleted=0,
                    ),
                    next_scheduled_at=when,
                    next_attempt_at=None,
                    consecutive_failures=0,
                    requests=0,
                )
                updated = state.model_copy(update={"last_report": report, "last_success_at": when})
                changes.append(elapsed(lambda: owner.save("fixture", updated, report=report)))
            records = owner._db.execute("SELECT COUNT(*) FROM execution_history").fetchone()[0]
            size = ops.stat().st_size
        settings = Settings(log_path=root / "operational.log", log_format="json")
        status_times = []
        health_times = []
        metrics_times = []
        for _ in range(min(iterations, 20)):

            def inspect():
                return Inspector(settings, db_path, ops)

            status_times.append(elapsed(lambda: inspect().status()))
            health_times.append(elapsed(lambda: inspect().status().sources))
            metrics_times.append(elapsed(lambda: inspect().metrics()))

        def cold(arguments):
            return median(
                [
                    elapsed(
                        lambda: subprocess.run(
                            [sys.executable, "-m", "quantcore", *arguments],
                            check=True,
                            stdout=subprocess.DEVNULL,
                            stderr=subprocess.DEVNULL,
                            timeout=15,
                        )
                    )
                    for _ in range(5)
                ]
            )

        startup = cold(["--version"])
        cold_status = cold(
            [
                "status",
                "--format",
                "json",
                "--db",
                str(db_path),
                "--state",
                str(ops),
            ]
        )
        formatter = OperationalFormatter("json")
        record = logging.LogRecord("quantcore.benchmark", logging.INFO, "", 0, "safe", (), None)
        record.event_code = "JOB_FINISHED"
        record.operational = {"job_id": "fixture", "run_id": "sample", "duration_seconds": 0.01}
        count = iterations * 3

        def format_batch():
            for _ in range(count):
                formatter.format(record)

        formatting = elapsed(format_batch)
        logger = logging.getLogger("quantcore")
        previous = logger.handlers[:]
        level, propagation = logger.level, logger.propagate
        logger.handlers = []
        configure_operational_logging(settings)
        console = next(
            handler for handler in logger.handlers if handler.name == "quantcore.console"
        )
        logger.removeHandler(console)
        console.close()
        try:

            def write_batch():
                for _ in range(count):
                    event(
                        logger,
                        logging.INFO,
                        "JOB_FINISHED",
                        run_id="sample",
                        job_id="fixture",
                        duration_seconds=0.01,
                    )

            file_cost = elapsed(write_batch)
        finally:
            for handler in logger.handlers:
                handler.close()
            logger.handlers = previous
            logger.setLevel(level)
            logger.propagate = propagation
        return {
            "attempts": iterations,
            "history_rows": records,
            "state_initial_bytes": initial,
            "state_final_bytes": size,
            "state_write_median_ms": median(changes),
            "cold_cli_version_median_ms": startup,
            "cold_cli_status_median_ms": cold_status,
            "status_median_ms": median(status_times),
            "health_median_ms": median(health_times),
            "metrics_median_ms": median(metrics_times),
            "json_log_format_us_per_event": (formatting / count) * 1000,
            "json_log_file_us_per_event": (file_cost / count) * 1000,
        }


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--iterations", type=int, default=250)
    args = parser.parse_args()
    if not 1 <= args.iterations <= 10000:
        parser.error("INVALID_ITERATIONS")
    print(json.dumps(run(args.iterations), indent=2))
