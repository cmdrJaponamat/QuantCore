"""Atomic, policy-checked JSON.gz storage for raw JSON responses."""

import gzip
import json
import os
import re
import zlib
from collections.abc import Callable
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from tempfile import NamedTemporaryFile
from threading import RLock
from typing import Annotated, Literal

from pydantic import Field, StringConstraints, TypeAdapter, ValidationError

from quantcore.adapters.base import AdapterResult, MarketBarResult
from quantcore.config import DEFAULT_RAW_MAX_UNCOMPRESSED_BYTES
from quantcore.core.bars import BarOrigin
from quantcore.core.models import DataUsagePolicy, DomainModel, Id, Instant
from quantcore.storage.base import StorageError, StoragePolicyError
from quantcore.storage.managed import file_info, managed_directory, root_identity, unlink_managed
from quantcore.storage.policy import ConditionEvidence, StoragePermission, authorize, earliest

_INSTANT = TypeAdapter(Instant)
type Digest = Annotated[str, StringConstraints(strict=True, pattern=r"^[a-f0-9]{64}$")]
_SENSITIVE_KEY = re.compile(
    r"authorization|cookie|headers?|passwo?rd|passwd|secret|token|apikey|credential"
    r"|privatekey|signature|sessionid"
)
_SENSITIVE_TEXT = re.compile(
    r"(?i)\b(?:bearer|basic)\s+[A-Za-z0-9+/_.=-]+|https?://[^/\s]+@"
    r"|[?&](?:access_token|token|key|api_key|sig|signature|x-amz-signature|x-amz-credential)="
)


class RawReceipt(DomainModel):
    archive_id: Digest
    format_version: Literal[1] = 1
    source_id: Id
    response_id: Id
    received_at: Instant
    sha256: Digest
    expires_at: Instant | None = None


class _RawEnvelope(DomainModel):
    receipt: RawReceipt
    policy: DataUsagePolicy
    body: bytes = Field(repr=False)
    retention_started_at: Instant | None = None


class RawArchive:
    """One writer, one content-addressed file per source and market response body."""

    def __init__(
        self,
        root: Path,
        *,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
        max_uncompressed_bytes: int = DEFAULT_RAW_MAX_UNCOMPRESSED_BYTES,
    ) -> None:
        if type(max_uncompressed_bytes) is not int or max_uncompressed_bytes < 1:
            raise ValueError("Лимит распаковки Bronze должен быть положительным целым.")
        self._max_uncompressed_bytes = max_uncompressed_bytes
        self._root = root.absolute()
        self._clock = clock
        self._lock = RLock()

    def save(
        self, result: AdapterResult, *, evidence: tuple[ConditionEvidence, ...] = ()
    ) -> RawReceipt:
        with self._lock:
            now = _INSTANT.validate_python(self._clock())
            if isinstance(result, MarketBarResult) and any(
                bar.inputs or bar.origin == BarOrigin.QUANTCORE for bar in result.observations
            ):
                raise StoragePolicyError(
                    "Производные свечи QuantCore записываются только в Silver."
                )
            response = result.response
            expiry = authorize(
                result.usage_policy,
                (StoragePermission.RAW, StoragePermission.ARCHIVE),
                received_at=response.received_at,
                retention_started_at=result.provenance.retention_started_at,
                now=now,
                evidence=evidence,
            )
            if response.raw_body is None:
                raise StorageError("Для локального Bronze требуется тело JSON, а не ссылка.")
            body = response.raw_body
            self._check_size(body)
            digest = sha256(body).hexdigest()
            if response.raw_checksum not in (None, digest, f"sha256:{digest}"):
                raise StorageError("Контрольная сумма ответа не совпадает с телом.")
            _validate_safe_json(body)
            market = result.market
            key = json.dumps(
                (
                    market.source_id,
                    market.source_market_namespace,
                    market.source_region,
                    market.source_market_id,
                    digest,
                )
            ).encode()
            archive_id = sha256(key).hexdigest()
            target = self._path(archive_id)
            try:
                with managed_directory(self._root, create=True) as directory:
                    if self._exists(directory, f"{archive_id}.retired"):
                        raise StoragePolicyError("Удалённый архив Bronze нельзя получить повторно.")
            except OSError as error:
                raise StorageError("Каталог Bronze недоступен.") from error
            if target.is_symlink() or target.exists():
                existing = self._load(archive_id)
                receipt = existing.receipt
                expiry = earliest(expiry, receipt.expires_at)
                if expiry is not None and expiry <= now:
                    raise StoragePolicyError("Повторная доставка не продлевает срок Bronze.")
                if expiry != receipt.expires_at:
                    receipt = receipt.model_copy(update={"expires_at": expiry})
                    self._write(target, existing.model_copy(update={"receipt": receipt}))
                return receipt
            receipt = RawReceipt(
                archive_id=archive_id,
                source_id=market.source_id,
                response_id=response.response_id,
                received_at=response.received_at,
                sha256=digest,
                expires_at=expiry,
            )
            self._write(
                target,
                _RawEnvelope(
                    receipt=receipt,
                    policy=result.usage_policy,
                    body=body,
                    retention_started_at=result.provenance.retention_started_at,
                ),
            )
            return receipt

    def read(
        self, archive_id: str, *, evidence: tuple[ConditionEvidence, ...] = ()
    ) -> tuple[RawReceipt, bytes]:
        # Standalone envelope inspection for the trusted local filesystem boundary.
        # Committed serving goes through DuckDBStorage.read_raw.
        with self._lock:
            self._path(archive_id)
            try:
                with managed_directory(self._root) as directory:
                    if self._exists(directory, f"{archive_id}.retired"):
                        raise StoragePolicyError("Архив Bronze отозван.")
            except OSError as error:
                raise StorageError("Каталог Bronze недоступен.") from error
            envelope = self._load(archive_id)
            receipt = envelope.receipt
            authorize(
                envelope.policy,
                (StoragePermission.RAW, StoragePermission.ARCHIVE),
                received_at=receipt.received_at,
                now=_INSTANT.validate_python(self._clock()),
                existing_expiry=receipt.expires_at,
                retention_started_at=envelope.retention_started_at,
                evidence=evidence,
            )
            return receipt, envelope.body

    def list_receipts(self) -> tuple[RawReceipt, ...]:
        """Return safe metadata for completed archive files, including unlinked ones."""
        with self._lock:
            return tuple(
                self._load(path.name.removesuffix(".json.gz")).receipt
                for path in sorted(self._root.glob("*.json.gz"))
                if re.fullmatch(r"[a-f0-9]{64}\.json\.gz", path.name)
            )

    @staticmethod
    def _exists(directory: int, name: str) -> bool:
        try:
            file_info(directory, name)
            return True
        except FileNotFoundError:
            return False

    def retention_root_id(self) -> str | None:
        try:
            with managed_directory(self._root) as directory:
                return root_identity(self._root, directory)
        except FileNotFoundError:
            return None

    def retention_inventory(self) -> tuple[dict[str, RawReceipt], int]:
        """Inspect checked envelopes, reporting unreadable or unsafe entries by count."""
        with self._lock:
            receipts = {}
            failures = 0
            try:
                with managed_directory(self._root) as directory:
                    names = os.listdir(directory)
            except FileNotFoundError:
                return receipts, failures
            for name in sorted(names):
                if re.fullmatch(r"[a-f0-9]{64}\.json\.gz", name):
                    archive_id = name.removesuffix(".json.gz")
                    try:
                        receipts[archive_id] = self._load(archive_id).receipt
                    except StorageError:
                        failures += 1
            return receipts, failures

    def retire(
        self, archive_id: str, deadline: datetime, now: datetime, expected_root: str | None
    ) -> int | None:
        """Persist a replay tombstone, then unlink a verified expired envelope."""
        name = self._path(archive_id).name
        with self._lock:
            if deadline > now:
                raise StoragePolicyError("Срок хранения Bronze ещё не истёк.")
            try:
                with managed_directory(self._root) as directory:
                    if (
                        expected_root is not None
                        and root_identity(self._root, directory) != expected_root
                    ):
                        raise StorageError("Каталог Bronze не соответствует журналу удаления.")
                    if self._exists(directory, name):
                        self._load(archive_id)
                    marker = os.open(
                        f"{archive_id}.retired",
                        os.O_CREAT | os.O_WRONLY | os.O_NOFOLLOW | os.O_NONBLOCK,
                        0o600,
                        dir_fd=directory,
                    )
                    os.close(marker)
                    os.fsync(directory)
                    return unlink_managed(directory, name)
            except FileNotFoundError:
                if expected_root is not None:
                    raise StorageError("Каталог из журнала удаления Bronze отсутствует.") from None
                return None

    def count_pending(self) -> int:
        with self._lock:
            try:
                with managed_directory(self._root) as directory:
                    return len(self._pending_names(directory))
            except FileNotFoundError:
                return 0
            except OSError as error:
                raise StorageError("Временные файлы Bronze недоступны.") from error

    def cleanup_pending(self, *, limit: int | None = None) -> int:
        """Remove temporary files left by an interrupted Bronze writer."""
        with self._lock:
            try:
                with managed_directory(self._root) as directory:
                    return sum(
                        unlink_managed(directory, name) is not None
                        for name in self._pending_names(directory)[:limit]
                    )
            except FileNotFoundError:
                return 0
            except OSError as error:
                raise StorageError("Не удалось очистить временные файлы Bronze.") from error

    @staticmethod
    def _pending_names(directory: int) -> list[str]:
        names = []
        for name in sorted(os.listdir(directory)):
            if name.startswith(".quantcore-raw-") and name.endswith(".tmp"):
                try:
                    file_info(directory, name)
                except (FileNotFoundError, StorageError):
                    continue
                names.append(name)
        return names

    def _path(self, archive_id: str) -> Path:
        if not re.fullmatch(r"[a-f0-9]{64}", archive_id):
            raise StorageError("Некорректный идентификатор Bronze.")
        return self._root / f"{archive_id}.json.gz"

    def _check_size(self, body: bytes) -> None:
        if len(body) > self._max_uncompressed_bytes:
            raise StorageError("Превышен лимит распакованного конверта Bronze.")

    def _load(self, archive_id: str) -> _RawEnvelope:
        name = self._path(archive_id).name
        try:
            with managed_directory(self._root) as directory:
                file_info(directory, name)
                with os.fdopen(
                    os.open(name, os.O_RDONLY | os.O_NOFOLLOW, dir_fd=directory), "rb"
                ) as source:
                    with gzip.GzipFile(fileobj=source, mode="rb") as file:
                        unpacked = file.read(self._max_uncompressed_bytes + 1)
                        self._check_size(unpacked)
                        envelope = _RawEnvelope.model_validate_json(unpacked)
            receipt = envelope.receipt
            if (
                receipt.archive_id != archive_id
                or receipt.source_id != envelope.policy.source_id
                or receipt.sha256 != sha256(envelope.body).hexdigest()
            ):
                raise StorageError("Метаданные или контрольная сумма Bronze не совпадают.")
            return envelope
        except (OSError, EOFError, ValidationError, zlib.error) as error:
            raise StorageError("Не удалось прочитать JSON.gz из Bronze.") from error

    def _write(self, target: Path, envelope: _RawEnvelope) -> None:
        body = envelope.model_dump_json().encode()
        self._check_size(body)
        temporary = None
        try:
            with managed_directory(self._root, create=True) as directory:
                try:
                    with NamedTemporaryFile(
                        dir=f"/proc/self/fd/{directory}",
                        prefix=".quantcore-raw-",
                        suffix=".tmp",
                        delete=False,
                    ) as file:
                        temporary = Path(file.name).name
                        with gzip.GzipFile(
                            filename="", fileobj=file, mode="wb", mtime=0
                        ) as compressed:
                            compressed.write(body)
                        file.flush()
                        os.fsync(file.fileno())
                    root_fd = Path(f"/proc/self/fd/{directory}")
                    (root_fd / temporary).replace(root_fd / target.name)
                    os.fsync(directory)
                finally:
                    if temporary is not None:
                        unlink_managed(directory, temporary)
        except OSError as error:
            raise StorageError("Не удалось атомарно сохранить JSON.gz.") from error


def _reject_constant(value: str) -> None:
    raise ValueError(f"Недопустимая JSON-константа: {value}")


def _validate_safe_json(body: bytes) -> None:
    try:
        payload = json.loads(body, parse_constant=_reject_constant)
    except (ValueError, RecursionError) as error:
        raise StorageError("Исходный ответ должен содержать корректный JSON.") from error
    stack = [payload]
    while stack:
        item = stack.pop()
        if isinstance(item, dict):
            if any(_SENSITIVE_KEY.search(re.sub(r"[^a-z0-9]", "", key.lower())) for key in item):
                raise StoragePolicyError("Исходный ответ содержит чувствительное поле.")
            stack.extend(item.values())
        elif isinstance(item, list):
            stack.extend(item)
        elif isinstance(item, str) and _SENSITIVE_TEXT.search(item):
            raise StoragePolicyError("Исходный ответ содержит возможные учётные данные.")
