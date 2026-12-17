"""Regression coverage for configuration precedence and execution boundaries."""

import json
from datetime import UTC, datetime
from pathlib import Path

import pytest
from pydantic import ValidationError

from quantcore.adapters.base import SnapshotRequest
from quantcore.adapters.crypto.config import CCXTSettings
from quantcore.adapters.synthetic import SyntheticAdapter
from quantcore.cli.configuration import load_configuration
from quantcore.cli.main import main
from quantcore.collector.collector import Collector
from quantcore.collector.models import CollectionRequest
from quantcore.settings_sources import configured

EXAMPLE = Path(__file__).resolve().parents[2] / "configs" / "scheduler.example.json"


@pytest.fixture(autouse=True)
def workspace(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)


def write_config(data):
    path = Path("quantcore.json")
    path.write_text(json.dumps(data), encoding="utf-8")
    return path


def test_nested_values_keep_unrelated_lower_priority_fields(monkeypatch):
    path = write_config({"settings": {"quality": {"max_series": 32, "max_findings": 20}}})
    Path(".env").write_text(
        "QUANTCORE_QUALITY__MAX_SERIES=64\nQUANTCORE_QUALITY__MINIMUM_RETURNS=6\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("QUANTCORE_QUALITY__MAX_SERIES", "128")
    quality = load_configuration(path, {"quality": {"max_series": 192}}).settings.quality
    assert (quality.max_series, quality.minimum_returns, quality.max_findings) == (192, 6, 20)
    assert quality.history_per_series == 32


def test_legacy_and_canonical_paths_resolve_to_one_value(monkeypatch):
    example = json.loads(EXAMPLE.read_text())
    path = write_config(
        {**example, "raw_root": "bronze", "settings": {"retention_exports_dir": "exports"}}
    )
    Path(".env").write_text("QUANTCORE_RETENTION_RAW_DIR=dotenv\n", encoding="utf-8")
    monkeypatch.setenv("QUANTCORE_RETENTION_RAW_DIR", "environment")
    context = load_configuration(path, {})
    assert context.launch.raw_root == context.settings.retention_raw_dir == Path("environment")
    assert context.launch.exports_root == context.settings.retention_exports_dir == Path("exports")

    monkeypatch.setenv("QUANTCORE_RETENTION_RAW_DIR", "null")
    assert load_configuration(path, {}).launch.raw_root is None
    context = load_configuration(path, {"retention_exports_dir": None})
    assert context.settings.retention_exports_dir is context.launch.exports_root is None

    path = write_config({"raw_root": "different", "settings": {"retention_raw_dir": "bronze"}})
    with pytest.raises(ValueError, match="CONFLICTING_CONFIGURATION_PATHS"):
        load_configuration(path, {})


def test_one_shot_retention_paths_accept_legacy_file_keys():
    path = write_config({"raw_root": "bronze", "exports_root": "parquet"})
    context = load_configuration(path, {})
    assert context.launch is None
    assert context.settings.retention_raw_dir == Path("bronze")
    assert context.settings.retention_exports_dir == Path("parquet")


def test_scheduler_and_adapter_dotenv_and_env_override_json(monkeypatch):
    example = json.loads(EXAMPLE.read_text())
    path = write_config(
        {**example, "adapters": {"ccxt": {"adapter": "ccxt", "ccxt": {"limit": 4}}}}
    )
    Path(".env").write_text(
        "QUANTCORE_SCHEDULER__NETWORK_WORKERS=3\nQUANTCORE_CCXT_LIMIT=5\n", encoding="utf-8"
    )
    monkeypatch.setenv("QUANTCORE_SCHEDULER__NETWORK_WORKERS", "4")
    monkeypatch.setenv("QUANTCORE_CCXT_LIMIT", "6")
    context = load_configuration(path, {})
    assert context.launch.scheduler.network_workers == 4
    assert context.launch.scheduler.jobs[0].job_id == "demo-offers"
    assert context.adapters["ccxt"].ccxt.limit == 6


@pytest.mark.parametrize(
    "contents, code",
    [
        ('{"settings": {"state_path": "a", "state_path": "b"}}', "DUPLICATE_CONFIGURATION_FIELD"),
        ('{"settings": {"storage_path": "shared", "log_path": "shared"}}', "FILE_PATH_COLLISION"),
    ],
)
def test_invalid_config_rejected_without_opening_files(contents, code):
    path = Path("invalid.json")
    path.write_text(contents, encoding="utf-8")
    with pytest.raises(ValueError, match=code):
        load_configuration(path, {})
    assert list(Path().iterdir()) == [path]


def test_ccxt_limit_and_supported_timeframes_validated_before_start():
    with pytest.raises(ValidationError):
        configured(CCXTSettings, {"max_candles": 721})
    with pytest.raises(ValidationError):
        configured(CCXTSettings, {"timeframes": ["1m"]})
    with pytest.raises(ValidationError):
        configured(CCXTSettings, {"limit": 6, "max_candles": 5})


def test_collector_report_buffer_respects_configuration():
    adapter = SyntheticAdapter(observed_at=datetime(2026, 1, 1, tzinfo=UTC))
    request = CollectionRequest(snapshot_request=SnapshotRequest(market=adapter.market_mapping))
    path = write_config({"settings": {"collector_history_size": 2}})
    collector = Collector(
        adapter, history_size=load_configuration(path, {}).settings.collector_history_size
    )
    runs = [collector.collect(request) for _ in range(3)]
    assert collector.list_runs() == tuple(runs[-2:])


@pytest.mark.parametrize("profile", ["synthetic", "test"])
def test_profile_blocks_explicit_network_before_running(profile, monkeypatch, capsys):
    monkeypatch.setenv("QUANTCORE_ENVIRONMENT", profile)
    for args in (
        ["collect", "--source", "umbral", "--mode", "persist"],
        ["backfill", "--source", "ccxt", "--start", "2026-01-01", "--end", "2026-01-02"],
    ):
        assert main(["--format", "json", *args, "--allow-network"]) == 2
        assert json.loads(capsys.readouterr().out)["error"]["code"] == "NETWORK_DISABLED"
    assert not list(Path().iterdir())


def test_runtime_dsn_is_excluded_from_all_settings_diagnostics(monkeypatch, capsys):
    marker = "never-output-secret-dsn"
    monkeypatch.setenv(
        "QUANTCORE_PERSONAL_POSTGRES__DSN", "postgresql://runtime:" + marker + "@db/x"
    )
    monkeypatch.setenv("QUANTCORE_PERSONAL_POSTGRES__MAX_CONNECTIONS", "3")
    settings = load_configuration(None, {}).settings
    assert settings.personal_postgres.max_connections == 3
    assert marker not in repr(settings)
    assert marker not in settings.model_dump_json()
    assert "dsn" not in settings.model_dump()["personal_postgres"]

    for status in (0, 2):
        assert main(["--format", "json", "config", "show"]) == status
        result = capsys.readouterr()
        assert marker not in result.out + result.err
        if status == 0:
            assert json.loads(result.out)["data"]["postgres_configured"]
            monkeypatch.setenv("QUANTCORE_PERSONAL_POSTGRES__MAX_CONNECTIONS", "0")


def test_malformed_nested_environment_value_does_not_leak(capsys, monkeypatch):
    secret = "unparseable-secret-config-value"
    monkeypatch.setenv("QUANTCORE_OBSERVATION", secret)
    assert main(["--format", "json", "config", "validate"]) == 2
    output = capsys.readouterr()
    assert secret not in output.out + output.err
    assert json.loads(output.out)["error"]["code"] == "INVALID_CONFIGURATION"


def test_scheduler_validation_uses_same_polling_checks_as_start(capsys):
    example = json.loads(EXAMPLE.read_text())
    job = example["scheduler"]["jobs"][0]
    job["execution"] = {"kind": "COLLECTION", "source_id": "umbral"}
    example["bindings"][job["job_id"]] = {"adapter": "umbral"}
    path = write_config(example)
    assert main(["--format", "json", "--config", str(path), "config", "validate"]) == 2
    assert json.loads(capsys.readouterr().out)["error"]["code"] == "INVALID_CONFIGURATION"
    assert not Path("data").exists()


def test_postgres_driver_diagnostics_drop_connection_details(monkeypatch):
    psycopg = pytest.importorskip("psycopg")
    pytest.importorskip("psycopg_pool")
    from quantcore.personal.postgres import PostgresPersonalStore, _PersonalConnection

    secret = "test-dsn-marker-secret"
    with pytest.raises(ValueError, match="^INVALID_PERSONAL_POSTGRES_DSN$"):
        PostgresPersonalStore(secret)

    def rejected(*args, **kwargs):
        raise psycopg.OperationalError(secret)

    monkeypatch.setattr(psycopg.Connection, "connect", rejected)
    with pytest.raises(psycopg.OperationalError, match="^PERSONAL_POSTGRES_CONNECT_FAILED$"):
        _PersonalConnection.connect()


def test_invalid_adapter_json_and_environment_are_detected(capsys, monkeypatch):
    path = write_config({"adapters": {"ccxt": {"adapter": "ccxt", "ccxt": {"limitt": 1}}}})
    assert main(["--format", "json", "--config", str(path), "config", "validate"]) == 2
    assert json.loads(capsys.readouterr().out)["error"]["code"] == "INVALID_CONFIGURATION"

    monkeypatch.setenv("QUANTCORE_CCXT_EXCHANGE_ID", "unimplemented-exchange")
    assert main(["--format", "json", "config", "validate"]) == 2
    assert json.loads(capsys.readouterr().out)["error"]["code"] == "INVALID_CONFIGURATION"


def test_json_cannot_supply_postgres_dsn(capsys):
    marker = "never-output-secret-dsn-from-json"
    path = write_config({"settings": {"personal_postgres": {"dsn": marker}}})
    assert main(["--format", "json", "--config", str(path), "config", "validate"]) == 2
    result = capsys.readouterr()
    assert marker not in result.out + result.err
    assert json.loads(result.out)["error"]["code"] == "INVALID_CONFIGURATION"
