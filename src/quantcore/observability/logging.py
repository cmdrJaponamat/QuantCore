"""Allowlisted operational records and bounded local log files."""

import json
import logging
import math
import os
import re
from datetime import UTC, datetime, timedelta
from fcntl import LOCK_EX, LOCK_NB, flock
from logging.handlers import RotatingFileHandler
from pathlib import Path
from time import monotonic

from quantcore.config import Settings

_CODE = re.compile(r"[A-Za-z][A-Za-z0-9_]{0,63}")
_ID = re.compile(r"[A-Za-z0-9_.:/+-]{1,160}")
_SENSITIVE = re.compile(r"(://|bearer|password|secret|credential|token|api[_-]?key)", re.I)
_FIELDS = frozenset(
    {
        "job_id",
        "run_id",
        "correlation_id",
        "source_id",
        "market_id",
        "status",
        "mode",
        "duration_seconds",
        "attempt",
        "error_code",
        "records_received",
        "records_saved",
        "duplicates",
        "revisions",
        "http_status",
        "retryable",
    }
)


def event(logger: logging.Logger, level: int, code: str, **fields: object) -> None:
    logger.log(level, code, extra={"event_code": code, "operational": fields})


def safe_value(value: object) -> str | int | float | bool | None:
    if isinstance(value, str):
        return value if _ID.fullmatch(value) and not _SENSITIVE.search(value) else "[REDACTED]"
    if isinstance(value, int) or isinstance(value, float) and math.isfinite(value):
        return value
    return None


class OperationalFormatter(logging.Formatter):
    def __init__(self, encoding: str) -> None:
        super().__init__()
        self.encoding = encoding

    def format(self, record: logging.LogRecord) -> str:
        code = getattr(record, "event_code", None)
        component = record.name if _ID.fullmatch(record.name) else "quantcore"
        fields = {
            "timestamp": datetime.fromtimestamp(record.created, UTC).isoformat(
                timespec="milliseconds"
            ),
            "level": record.levelname,
            "component": safe_value(component),
            "event": code
            if isinstance(code, str) and _CODE.fullmatch(code) and not _SENSITIVE.search(code)
            else "UNCLASSIFIED",
        }
        supplied = getattr(record, "operational", {})
        if isinstance(supplied, dict):
            fields.update(
                (key, safe_value(supplied[key]))
                for key in sorted(_FIELDS & supplied.keys())
                if supplied[key] is not None
            )
        if self.encoding == "json":
            return json.dumps(fields, ensure_ascii=False, separators=(",", ":"))
        timestamp = fields.pop("timestamp")
        level = fields.pop("level")
        component = fields.pop("component")
        return f"{timestamp} {level} {component} " + " ".join(
            f"{key}={value}" for key, value in fields.items()
        )


class _Console(logging.StreamHandler):
    def handleError(self, record: logging.LogRecord) -> None:  # noqa: N802
        # A broken diagnostic stream must not print the unfiltered LogRecord.
        pass


class _BoundedFile(RotatingFileHandler):
    def __init__(self, settings: Settings) -> None:
        assert settings.log_path is not None
        self.path = settings.log_path.absolute()
        self._lease: int | None = os.open(
            self.path.with_name(self.path.name + ".lock"),
            os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW,
            0o600,
        )
        self.age = timedelta(days=settings.log_retention_days)
        self._next_maintenance = 0.0
        self._maintenance_seconds = settings.observation.maintenance_seconds
        try:
            flock(self._lease, LOCK_EX | LOCK_NB)
            super().__init__(
                self.path,
                maxBytes=settings.log_max_bytes,
                backupCount=settings.log_backups,
                encoding="utf-8",
                delay=True,
            )
        except BaseException:
            os.close(self._lease)
            self._lease = None
            raise

    def _open(self):
        fd = os.open(self.path, os.O_CREAT | os.O_WRONLY | os.O_APPEND | os.O_NOFOLLOW, 0o600)
        return open(fd, "a", encoding="utf-8")

    def _first_timestamp(self, path: Path) -> datetime | None:
        try:
            fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            with open(fd, encoding="utf-8") as file:
                line = file.readline(8192)
            stamp = json.loads(line).get("timestamp") if line.startswith("{") else line.split()[0]
            instant = datetime.fromisoformat(stamp)
            return instant if instant.tzinfo is not None else None
        except (OSError, ValueError, TypeError, IndexError, AttributeError):
            return None

    def maintain(self, now: datetime) -> None:
        cutoff = now - self.age
        for path in self.path.parent.glob(self.path.name + ".*"):
            version = path.name.removeprefix(self.path.name + ".")
            if not version.isascii() or not version.isdecimal() or path.is_symlink():
                continue
            stamp = self._first_timestamp(path)
            if int(version) > self.backupCount or (stamp is not None and stamp <= cutoff):
                path.unlink(missing_ok=True)
        stamp = self._first_timestamp(self.path)
        if stamp is not None and stamp <= cutoff and not self.path.is_symlink():
            if self.stream is not None:
                self.stream.close()
                self.stream = None
            self.path.unlink(missing_ok=True)

    def emit(self, record: logging.LogRecord) -> None:
        try:
            if monotonic() >= self._next_maintenance:
                self.maintain(datetime.now(UTC))
                self._next_maintenance = monotonic() + self._maintenance_seconds
            super().emit(record)
        except Exception:
            self.handleError(record)

    def handleError(self, record: logging.LogRecord) -> None:  # noqa: N802
        # The default logging handler prints the original message and traceback.
        # Report only a fixed event via the console handler, with no recursion.
        logger = logging.getLogger("quantcore")
        failure = logger.makeRecord(
            logger.name,
            logging.ERROR,
            "",
            0,
            "LOG_FILE_UNAVAILABLE",
            (),
            None,
            extra={"event_code": "LOG_FILE_UNAVAILABLE"},
        )
        for handler in logger.handlers:
            if handler.name == "quantcore.console":
                handler.handle(failure)

    def close(self) -> None:
        try:
            super().close()
        finally:
            if self._lease is not None:
                os.close(self._lease)
                self._lease = None


def configure_operational_logging(settings: Settings) -> None:
    logger = logging.getLogger("quantcore")
    formatter = OperationalFormatter(settings.log_format)
    console = _Console()
    console.set_name("quantcore.console")
    handlers = [console]
    # Release the previous owned log-file lease before reopening it.
    for old in tuple(logger.handlers):
        if old.name in ("quantcore.console", "quantcore.file"):
            logger.removeHandler(old)
            old.close()
    logger.propagate = False
    logger.setLevel(settings.log_level)
    if settings.log_path is not None:
        file = _BoundedFile(settings)
        file.set_name("quantcore.file")
        handlers.append(file)
    for handler in handlers:
        handler.setLevel(settings.log_level)
        handler.setFormatter(formatter)
        logger.addHandler(handler)
