import logging
import os
import re
import subprocess
import sys
from importlib.metadata import version
from pathlib import Path

import pytest
from pydantic import ValidationError

import quantcore
from quantcore.config import Settings
from quantcore.logging_config import configure_logging


@pytest.fixture(autouse=True)
def isolated_settings(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.chdir(tmp_path)
    for name in os.environ:
        if name.upper().startswith("QUANTCORE_"):
            monkeypatch.delenv(name)


@pytest.fixture
def app_logger(monkeypatch: pytest.MonkeyPatch) -> logging.Logger:
    logger = logging.getLogger("quantcore")
    monkeypatch.setattr(logger, "handlers", [])
    monkeypatch.setattr(logger, "level", logger.level)
    monkeypatch.setattr(logger, "propagate", logger.propagate)
    return logger


def test_import_reads_installed_package_version() -> None:
    assert quantcore.__version__ == version("quantcore")


def test_default_settings() -> None:
    settings = Settings()
    assert settings.environment == "development"
    assert settings.log_level == "INFO"
    assert settings.data_dir == Path("data")
    assert settings.config_dir == Path("configs")
    assert settings.timezone == "UTC"


def test_environment_settings_override_dotenv(monkeypatch: pytest.MonkeyPatch) -> None:
    Path(".env").write_text(
        "QUANTCORE_LOG_LEVEL=WARNING\nQUANTCORE_CONFIG_DIR=example-config\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("QUANTCORE_ENVIRONMENT", "test")
    monkeypatch.setenv("QUANTCORE_LOG_LEVEL", "DEBUG")
    monkeypatch.setenv("QUANTCORE_DATA_DIR", "example-data")

    settings = Settings()

    assert settings.environment == "test"
    assert settings.log_level == "DEBUG"
    assert settings.data_dir == Path("example-data")
    assert settings.config_dir == Path("example-config")


@pytest.mark.parametrize(
    ("variable", "value", "field"),
    [
        ("QUANTCORE_LOG_LEVEL", "VERBOSE", "log_level"),
        ("QUANTCORE_TIMEZONE", "Europe/Moscow", "timezone"),
        ("QUANTCORE_ENVIRONMENT", "wrong", "environment"),
        ("QUANTCORE_DATA_DIR", "", "data_dir"),
    ],
)
def test_invalid_settings(
    monkeypatch: pytest.MonkeyPatch, variable: str, value: str, field: str
) -> None:
    monkeypatch.setenv(variable, value)
    with pytest.raises(ValidationError) as error:
        Settings()
    assert error.value.errors()[0]["loc"] == (field,)


def test_logging_format_and_level(
    app_logger: logging.Logger, capsys: pytest.CaptureFixture[str]
) -> None:
    configure_logging("WARNING")
    logger = app_logger.getChild("test_module")
    logger.info("скрыто уровнем")
    logger.warning("сообщение")

    lines = capsys.readouterr().err.splitlines()

    assert len(lines) == 1
    assert re.fullmatch(
        r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z WARNING quantcore\.test_module сообщение",
        lines[0],
    )
    assert app_logger.handlers[0].formatter.converter(0).tm_hour == 0


def test_repeated_logging_configuration_reuses_handler(
    app_logger: logging.Logger, capsys: pytest.CaptureFixture[str]
) -> None:
    configure_logging("WARNING")
    handler = app_logger.handlers[0]
    configure_logging("DEBUG")
    app_logger.debug("одна запись")

    assert app_logger.handlers == [handler]
    assert capsys.readouterr().err.count("одна запись") == 1


def test_module_startup() -> None:
    result = subprocess.run(
        [sys.executable, "-m", "quantcore"], capture_output=True, text=True, timeout=10
    )

    assert result.returncode == 0
    assert f"QuantCore {quantcore.__version__}" in result.stdout
    assert "инициализация выполнена" in result.stdout
    assert result.stderr == ""


def test_module_reports_invalid_configuration_without_input(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    invalid_value = "sensitive-test-value"
    monkeypatch.setenv("QUANTCORE_LOG_LEVEL", invalid_value)
    result = subprocess.run(
        [sys.executable, "-m", "quantcore"], capture_output=True, text=True, timeout=10
    )

    assert result.returncode == 2
    assert "QUANTCORE_LOG_LEVEL" in result.stderr
    assert invalid_value not in result.stderr
    assert "Traceback" not in result.stderr


def test_shared_market_models_do_not_require_server_platform_modules():
    import subprocess
    import sys

    result = subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys; sys.modules['fcntl'] = None; "
            "from quantcore.core import bars, models; "
            "assert not any(k.startswith('quantcore.storage') for k in sys.modules)",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
