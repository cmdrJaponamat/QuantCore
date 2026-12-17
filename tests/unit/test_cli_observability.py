"""Offline checks for CLI presentation, safety and operational telemetry."""

import json
import logging
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path
from threading import Event

import duckdb
import pytest

from quantcore.cli import actions
from quantcore.cli.configuration import load_configuration
from quantcore.cli.i18n import Translator
from quantcore.cli.main import main
from quantcore.config import Settings
from quantcore.observability.inspection import Availability, Inspector, JobPhase
from quantcore.observability.logging import configure_operational_logging, event
from quantcore.observability.models import OperationalSettings
from quantcore.scheduler.engine import JobExecutor, Scheduler
from quantcore.scheduler.models import (
    JobDefinition,
    JobOutcome,
    JobSchedule,
    JobState,
    JobStatus,
    RetentionJob,
    SchedulerSettings,
)
from quantcore.scheduler.state import StateStore
from quantcore.storage.base import StoragePolicyError
from quantcore.storage.duckdb import DuckDBStorage
from quantcore.storage.ownership import writer_lease

ROOT = Path(__file__).resolve().parents[2]
NOW = datetime(2026, 12, 17, tzinfo=UTC)


@pytest.fixture(autouse=True)
def isolated(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    for name in tuple(os.environ):
        if name.startswith("QUANTCORE_"):
            monkeypatch.delenv(name)
    logger = logging.getLogger("quantcore")
    monkeypatch.setattr(logger, "handlers", [])
    monkeypatch.setattr(logger, "propagate", logger.propagate)
    monkeypatch.setattr(logger, "level", logger.level)
    yield
    for handler in logger.handlers:
        handler.close()


def command(capsys, *args):
    code = main([*args, "--format", "json"])
    data = capsys.readouterr()
    return code, [json.loads(line) for line in data.out.splitlines()], data.err


def test_help_version_locale_and_no_arg_safety(capsys, tmp_path):
    assert main([]) == 0
    assert "Market data operations" in capsys.readouterr().out
    assert main(["--locale", "ru", "collect", "--help"]) == 0
    assert "Разовый сбор" in capsys.readouterr().out
    assert main(["--locale", "ru-RU", "scheduler", "run", "--help"]) == 0
    assert "Запуск настроенных расписаний" in capsys.readouterr().out
    code, (version,), _ = command(capsys, "--version")
    assert code == 0 and version["command"] == "version" and version["schema_version"] == 1
    assert not list(tmp_path.iterdir())


def test_config_layers_and_safe_effective_settings(capsys, monkeypatch, tmp_path):
    configured = tmp_path / "settings.json"
    configured.write_text(
        json.dumps(
            {
                "settings": {"log_level": "ERROR", "locale": "ru", "data_dir": "file"},
                "storage_path": "from-file.duckdb",
            }
        )
    )
    (tmp_path / ".env").write_text("QUANTCORE_LOG_LEVEL=WARNING\nQUANTCORE_DATA_DIR=dotenv\n")
    monkeypatch.setenv("QUANTCORE_DATA_DIR", "env")
    monkeypatch.setenv("QUANTCORE_STORAGE_PATH", "from-env.duckdb")
    monkeypatch.setenv("QUANTCORE_LOG_PATH", "do-not-print-sensitive-token")
    ctx = load_configuration(configured, {"log_level": "INFO"})
    assert ctx.settings.log_level == "INFO"
    assert ctx.settings.data_dir == Path("env")
    assert ctx.market_path == Path("from-env.duckdb")
    assert ctx.state_path == Path("env/scheduler.sqlite3")
    code, (result,), err = command(
        capsys, "config", "show", "--config", str(configured), "--db", "from-options.duckdb"
    )
    assert code == 0 and not err
    assert result["data"]["storage_path"] == "from-options.duckdb"
    assert result["data"]["log_level"] == "WARNING"
    assert "sensitive-token" not in json.dumps(result)
    assert not (tmp_path / "do-not-print-sensitive-token").exists()


def test_parameterized_locale_extension_and_fallback(tmp_path):
    (tmp_path / "es.json").write_text('{"result.title":"Hola {command} — {status}"}')
    assert (
        Translator("es-MX", "en", tmp_path)("result.title", command="CLI", status="OK")
        == "Hola CLI — OK"
    )
    # A regional locale with missing keys falls back to the configured catalog.
    assert Translator("es", "ru", tmp_path)("value.true") == "да"
    assert Translator("xx", "ru")("not.in.any.catalog") == "[not.in.any.catalog]"
    assert Translator("ru")("result.title") == "[result.title]"


def test_invalid_arguments_and_secrets_are_redacted(capsys, monkeypatch):
    code, (report,), err = command(capsys, "collect", "--source", "private-unknown-value")
    assert code == 2 and report["error"]["code"] == "INVALID_ARGUMENTS"
    assert "private-unknown-value" not in str(report) + err
    monkeypatch.setenv("QUANTCORE_LOG_LEVEL", "sensitive-test-token")
    code, (report,), err = command(capsys, "config", "validate")
    assert code == 2 and report["error"]["code"] == "INVALID_CONFIGURATION"
    assert report["data"]["issues"][0]["field"] == "log_level"
    assert "sensitive" not in json.dumps(report) + err


def test_network_requires_explicit_opt_in_and_policy_exit_code(capsys, monkeypatch, tmp_path):
    def never(*args, **kwargs):
        raise AssertionError("Network-capable operation must not be constructed")

    monkeypatch.setattr(actions, "collect", never)
    code, (report,), _ = command(capsys, "collect", "--source", "umbral")
    assert code == 2 and report["error"]["code"] == "NETWORK_DISABLED"

    def blocked(*args, **kwargs):
        raise StoragePolicyError("secret upstream body")

    monkeypatch.setattr(actions, "collect", blocked)
    code, (report,), stderr = command(
        capsys, "collect", "--source", "synthetic", "--mode", "persist"
    )
    assert code == 4 and report["status"] == "POLICY_BLOCKED"
    assert "secret" not in json.dumps(report) + stderr
    assert not list(tmp_path.iterdir())


def test_cli_collect_backfill_retention_and_active_writer_guard(capsys, tmp_path):
    market = tmp_path / "market.duckdb"
    prefix = ("--db", str(market))
    code, (dry,), _ = command(capsys, *prefix, "collect", "--source", "synthetic")
    assert code == 0 and dry["data"]["reports"][0]["records_saved"] is None
    assert not market.exists()
    code, (persist,), _ = command(
        capsys, *prefix, "collect", "--source", "synthetic", "--mode", "persist"
    )
    assert code == 0 and persist["data"]["reports"][0]["records_saved"] == 3
    with writer_lease(market):
        code, (busy,), _ = command(
            capsys, *prefix, "collect", "--source", "synthetic", "--mode", "persist"
        )
        assert code == 1 and busy["error"]["code"] == "STORAGE_WRITER_BUSY"
    history = command(
        capsys,
        *prefix,
        "backfill",
        "--source",
        "synthetic",
        "--start",
        "2026-12-10T00:00:00Z",
        "--end",
        "2026-12-10T01:00:00Z",
        "--mode",
        "persist",
    )
    assert history[0] == 0 and history[1][0]["data"]["observations_stored"] == 3
    before = market.read_bytes()
    code, (plan,), _ = command(capsys, *prefix, "retention", "plan")
    assert code == 0 and plan["data"]["mode"] == "PLAN" and market.read_bytes() == before
    code, (cleanup,), _ = command(capsys, *prefix, "retention", "execute")
    assert code == 0 and cleanup["data"]["mode"] == "EXECUTE"


def test_status_health_metrics_doctor_read_only_on_legacy_schemas(capsys, monkeypatch, tmp_path):
    market = tmp_path / "legacy.duckdb"
    state_path = tmp_path / "old.sqlite3"
    import sqlite3

    with duckdb.connect(str(market)) as db:
        db.execute(
            "CREATE TABLE schema_metadata(version INTEGER); INSERT INTO schema_metadata VALUES (5)"
        )
    with sqlite3.connect(state_path) as db:
        db.execute("CREATE TABLE job_state(job_id TEXT PRIMARY KEY, payload TEXT NOT NULL)")
    log = tmp_path / "should-not-be-created.log"
    monkeypatch.setenv("QUANTCORE_LOG_PATH", str(log))
    before = {path.name: path.read_bytes() for path in tmp_path.iterdir()}

    def never(*args, **kwargs):
        raise AssertionError("Diagnostics may not execute ingestion")

    monkeypatch.setattr(actions, "collect", never)
    monkeypatch.setattr(actions, "backfill", never)
    monkeypatch.setattr(DuckDBStorage, "initialize", never)
    for task in ("status", "health", "metrics", "doctor"):
        code, (report,), stderr = command(
            capsys, task, "--db", str(market), "--state", str(state_path)
        )
        assert not stderr
        assert code == (1 if task == "doctor" else 0)
        data = report["data"]
        if task != "health":
            storage = data["status"]["storage"] if task == "doctor" else data["storage"]
            assert storage["status"] == "SCHEMA_MISMATCH" and storage["schema_version"] == 5
    assert before == {path.name: path.read_bytes() for path in tmp_path.iterdir()}


def test_structured_logging_with_rotation_retention_and_redaction(tmp_path, capsys):
    path = tmp_path / "quantcore.log"
    settings = Settings(
        log_path=path, log_format="json", log_max_bytes=400, log_backups=2, log_retention_days=1
    )
    configure_operational_logging(settings)
    older = tmp_path / "quantcore.log.1"
    older.write_text('{"timestamp":"2020-01-01T00:00:00+00:00","event":"OLD"}\n')
    logger = logging.getLogger("quantcore.test")
    for _ in range(10):
        try:
            raise OSError("https://provider.test?token=untrusted")
        except OSError:
            logger.exception("password=do-not-log")
        event(
            logger,
            logging.INFO,
            "JOB_FINISHED",
            run_id="normal-run",
            attempt=1,
            source_id="https://provider.test?token=untrusted",
            raw_body="private-payload",
        )
    captured = capsys.readouterr().err
    lines = [json.loads(line) for line in captured.splitlines()]
    assert lines[-1]["event"] == "JOB_FINISHED" and lines[-1]["attempt"] == 1
    assert lines[-1]["source_id"] == "[REDACTED]"
    files = [p for p in tmp_path.glob("quantcore.log*") if p.suffix != ".lock"]
    assert 1 < len(files) <= 3 and all(p.stat().st_size <= 400 for p in files)
    assert path.stat().st_mode & 0o777 == 0o600
    all_text = captured + "".join(p.read_text() for p in files)
    for secret in ("do-not-log", "untrusted", "private-payload", '"event":"OLD"'):
        assert secret not in all_text


def test_live_lease_heartbeat_staleness_and_clean_shutdown(tmp_path):
    market = tmp_path / "market.duckdb"
    ops = tmp_path / "ops.sqlite3"
    alive = Event()
    release = Event()
    job = JobDefinition(
        job_id="clean",
        execution=RetentionJob(),
        timeout_seconds=30,
        schedule=JobSchedule(interval_seconds=30),
    )
    conf = SchedulerSettings(jobs=(job,))
    settings = Settings(observation=OperationalSettings(stale_after_seconds=3))

    def hold(_):
        alive.set()
        assert release.wait(5)
        return JobOutcome(status=JobStatus.SUCCESS)

    with StateStore(ops) as owner, writer_lease(market), DuckDBStorage(market) as db:
        scheduler = Scheduler(conf, owner, {"clean": JobExecutor(hold)}, clock=lambda: NOW)
        try:
            scheduler.tick()
            assert alive.wait(5)
            current = Inspector(settings, market, ops, now=NOW).status()
            assert db.get_storage_stats().observations == 0
            assert current.supervisor.responsive and current.jobs[0].phase == JobPhase.RUNNING
            assert current.storage.status == Availability.BUSY
            old = Inspector(settings, market, ops, now=NOW + timedelta(seconds=4)).status()
            assert old.supervisor.local_coordinator_lease and not old.supervisor.responsive
            assert old.jobs[0].phase == JobPhase.STALE
        finally:
            release.set()
            assert scheduler.shutdown()[1]
    final = Inspector(settings, market, ops, now=NOW).status()
    assert not final.supervisor.responsive and final.supervisor.heartbeat.phase == "STOPPED"
    assert final.jobs[0].last_success_at == NOW


def test_bounded_history_metrics_and_obsolete_cleanup(tmp_path):
    ops = tmp_path / "ops.sqlite3"
    job = JobDefinition(
        job_id="clean",
        execution=RetentionJob(),
        timeout_seconds=30,
        schedule=JobSchedule(interval_seconds=30),
    )
    clock = [NOW]
    options = OperationalSettings(
        history_per_job=2, history_days=1, obsolete_jobs_days=2, maintenance_seconds=1
    )
    with StateStore(ops) as store:
        executor = JobExecutor(
            lambda _: JobOutcome(
                status=JobStatus.SUCCESS,
                retention_run_id="safe-id",
                records_deleted=2,
                files_deleted=1,
            )
        )
        runner = Scheduler(
            SchedulerSettings(jobs=(job,)),
            store,
            {"clean": executor},
            observation=options,
            clock=lambda: clock[0],
            steady=lambda: (clock[0] - NOW).total_seconds(),
        )
        try:
            for index in range(4):
                clock[0] = NOW + timedelta(seconds=30 * index)
                runner.tick()
                assert runner.wait_for_progress(2)
                assert runner.tick()[0].status == JobStatus.SUCCESS
            metrics = Inspector(Settings(), tmp_path / "market.duckdb", ops, now=clock[0]).metrics()
            observed = metrics.counters_and_durations[0].metrics
            assert (observed.attempts, observed.records_deleted, observed.files_deleted) == (
                4,
                8,
                4,
            )
            assert store._db.execute("SELECT COUNT(*) FROM execution_history").fetchone() == (2,)
        finally:
            runner.shutdown()
    clock[0] = NOW + timedelta(days=3)
    disabled = job.model_copy(update={"job_id": "new", "enabled": False})
    with StateStore(ops) as store:
        runner = Scheduler(
            SchedulerSettings(jobs=(disabled,)),
            store,
            {},
            observation=options,
            clock=lambda: clock[0],
        )
        try:
            assert store.load("clean") is None
            assert store._db.execute("SELECT COUNT(*) FROM execution_history").fetchone() == (0,)
        finally:
            runner.shutdown()


def test_configured_synthetic_probe_is_explicit(capsys, tmp_path):
    file = tmp_path / "scheduler.json"
    file.write_bytes((ROOT / "configs/scheduler.example.json").read_bytes())
    code, (passive,), _ = command(capsys, "health", "--config", str(file))
    assert code == 0 and passive["data"]["sources"][0]["health"] == "UNKNOWN"
    assert not (tmp_path / "data").exists()
    code, (probe,), _ = command(
        capsys, "health", "--config", str(file), "--active-job", "demo-offers"
    )
    assert code == 0 and probe["data"]["requests"] == 1
    assert not (tmp_path / "data/scheduler-demo.duckdb").exists()


def test_old_operational_state_upgrades_only_when_opened_as_writer(tmp_path):
    import sqlite3

    path = tmp_path / "legacy.sqlite"
    saved = JobState(config_id="previous", next_scheduled_at=NOW, missed_runs=2)
    with sqlite3.connect(path) as old:
        old.execute("CREATE TABLE job_state(job_id TEXT PRIMARY KEY, payload TEXT NOT NULL)")
        old.execute("INSERT INTO job_state VALUES (?, ?)", ("old", saved.model_dump_json()))
    contents = path.read_bytes()
    inspector = Inspector(Settings(), tmp_path / "market.duckdb", path, now=NOW)
    assert inspector.status().jobs[0].missed_runs == 2 and path.read_bytes() == contents
    with StateStore(path) as upgraded:
        assert upgraded.load("old") == saved
        names = {name for (name,) in upgraded._db.execute("SELECT name FROM sqlite_master")}
        assert {"job_registry", "execution_history", "scheduler_heartbeat", "job_metrics"} <= names


def test_one_shot_adapter_settings_follow_environment_precedence(tmp_path, monkeypatch):
    file = tmp_path / "source.json"
    file.write_text(
        json.dumps(
            {
                "adapters": {
                    "umbral": {
                        "adapter": "umbral",
                        "umbral": {
                            "house_id": 111,
                            "read_timeout": 7,
                            "user_agent": "unpublished-test-value",
                        },
                    }
                }
            }
        )
    )
    monkeypatch.setenv("QUANTCORE_UMBRAL_HOUSE_ID", "333")
    config = load_configuration(file, {})
    assert config.adapters["umbral"].umbral.house_id == 333
    assert config.adapters["umbral"].umbral.read_timeout == 7
    assert "unpublished-test-value" not in json.dumps(config.effective())
