"""Atomic, policy-checked JSON.gz storage for raw JSON responses."""

import gzip
import json
import os
import re
from collections.abc import Callable
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from tempfile import NamedTemporaryFile
from threading import RLock
from typing import Annotated, Literal

from pydantic import Field, StringConstraints, TypeAdapter, ValidationError

from quantcore.adapters.base import AdapterResult
from quantcore.core.models import DataUsagePolicy, DomainModel, Id, Instant
from quantcore.storage.base import StorageError, StoragePolicyError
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


class RawArchive:
    """One writer, one content-addressed file per source and market response body."""

    def __init__(
        self, root: Path, *, clock: Callable[[], datetime] = lambda: datetime.now(UTC)
    ) -> None:
        self._root = root.resolve()
        self._clock = clock
        self._lock = RLock()

    def save(
        self, result: AdapterResult, *, evidence: tuple[ConditionEvidence, ...] = ()
    ) -> RawReceipt:
        with self._lock:
            now = _INSTANT.validate_python(self._clock())
            response = result.response
            expiry = authorize(
                result.usage_policy,
                (StoragePermission.RAW, StoragePermission.ARCHIVE),
                received_at=response.received_at,
                now=now,
                evidence=evidence,
            )
            if response.raw_body is None:
                raise StorageError("Для локального Bronze требуется тело JSON, а не ссылка.")
            body = response.raw_body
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
                target, _RawEnvelope(receipt=receipt, policy=result.usage_policy, body=body)
            )
            return receipt

    def read(
        self, archive_id: str, *, evidence: tuple[ConditionEvidence, ...] = ()
    ) -> tuple[RawReceipt, bytes]:
        with self._lock:
            envelope = self._load(archive_id)
            receipt = envelope.receipt
            authorize(
                envelope.policy,
                (StoragePermission.RAW, StoragePermission.ARCHIVE),
                received_at=receipt.received_at,
                now=_INSTANT.validate_python(self._clock()),
                existing_expiry=receipt.expires_at,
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

    def cleanup_pending(self) -> int:
        """Remove files left by a previous interrupted writer."""
        with self._lock:
            removed = 0
            for path in self._root.glob(".quantcore-raw-*.tmp"):
                if not path.is_symlink() and path.is_file():
                    path.unlink()
                    removed += 1
            return removed

    def _path(self, archive_id: str) -> Path:
        if not re.fullmatch(r"[a-f0-9]{64}", archive_id):
            raise StorageError("Некорректный идентификатор Bronze.")
        return self._root / f"{archive_id}.json.gz"

    def _load(self, archive_id: str) -> _RawEnvelope:
        path = self._path(archive_id)
        if path.is_symlink():
            raise StorageError("Символьные ссылки в Bronze запрещены.")
        try:
            with gzip.open(path, "rb") as file:
                envelope = _RawEnvelope.model_validate_json(file.read())
            receipt = envelope.receipt
            if (
                receipt.archive_id != archive_id
                or receipt.source_id != envelope.policy.source_id
                or receipt.sha256 != sha256(envelope.body).hexdigest()
            ):
                raise StorageError("Метаданные или контрольная сумма Bronze не совпадают.")
            return envelope
        except (OSError, EOFError, ValidationError) as error:
            raise StorageError("Не удалось прочитать JSON.gz из Bronze.") from error

    def _write(self, target: Path, envelope: _RawEnvelope) -> None:
        temporary = None
        try:
            self._root.mkdir(parents=True, exist_ok=True)
            with NamedTemporaryFile(
                dir=self._root, prefix=".quantcore-raw-", suffix=".tmp", delete=False
            ) as file:
                temporary = Path(file.name)
                with gzip.GzipFile(filename="", fileobj=file, mode="wb", mtime=0) as compressed:
                    compressed.write(envelope.model_dump_json().encode())
                file.flush()
                os.fsync(file.fileno())
            temporary.replace(target)
            directory_fd = os.open(self._root, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)
        except OSError as error:
            raise StorageError("Не удалось атомарно сохранить JSON.gz.") from error
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)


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
