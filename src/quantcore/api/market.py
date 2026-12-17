"""Read-only, short-lived publication boundary for authorized synthetic observations."""

import os
import stat
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Literal
from uuid import UUID, uuid4

from quantcore.adapters.synthetic import SyntheticAdapter
from quantcore.core.enums import SourceType
from quantcore.core.models import (
    DataUsagePolicy,
    DomainModel,
    Id,
    Instant,
    MarketOfferSnapshot,
    Revision,
)
from quantcore.storage.base import StorageFilter, StoragePolicyError
from quantcore.storage.duckdb import DuckDBStorage
from quantcore.storage.policy import StoragePermission, authorize, earliest

_PERMISSIONS = (
    StoragePermission.NORMALIZED,
    StoragePermission.ARCHIVE,
    StoragePermission.DERIVED,
    StoragePermission.EXPORT,
    StoragePermission.REDISTRIBUTE,
)
_MAX_LEASE = timedelta(minutes=5)
_MAX_ROWS = 1000


class Projection(DomainModel):
    schema_version: Literal[1] = 1
    generation: UUID
    as_of: Instant
    available_at: Instant
    expires_at: Instant
    received_at: Instant
    retention_started_at: Instant | None
    policy: DataUsagePolicy
    source_id: Id
    market_mapping_id: Id
    snapshot_id: Id
    revision: Revision
    items: tuple[MarketOfferSnapshot, ...]


class Artifact(DomainModel):
    projection: Projection
    checksum: str


class MarketPage(DomainModel):
    schema_version: Literal[1] = 1
    synthetic: Literal[True] = True
    generation: UUID
    as_of: Instant
    available_at: Instant
    expires_at: Instant
    policy_version: Id
    items: tuple[MarketOfferSnapshot, ...]
    next_offset: int | None


def current_synthetic_policy() -> DataUsagePolicy:
    return SyntheticAdapter(share_offers=True).usage_policy


def _check(projection: Projection, current: DataUsagePolicy | None, now: datetime) -> datetime:
    if (
        current is None
        or current != projection.policy
        or current.source_id != projection.source_id
        or not projection.available_at <= projection.as_of <= now < projection.expires_at
        or projection.expires_at > projection.as_of + _MAX_LEASE
        or len(projection.items) > _MAX_ROWS
        or any(
            row.source_id != projection.source_id
            or row.source_market_mapping_id != projection.market_mapping_id
            or row.snapshot_id != projection.snapshot_id
            or row.snapshot_revision != projection.revision
            or row.received_at > projection.as_of
            for row in projection.items
        )
    ):
        raise StoragePolicyError("MARKET_PROJECTION_UNAVAILABLE")
    return authorize(
        current,
        _PERMISSIONS,
        received_at=projection.received_at,
        retention_started_at=projection.retention_started_at,
        existing_expiry=projection.expires_at,
        now=now,
    )


def publish_offers(
    storage: DuckDBStorage,
    path: Path,
    *,
    snapshot_id: str,
    max_bytes: int,
    now: datetime,
) -> UUID:
    """Run on the market writer's side with its open store. Publish one synthetic revision."""
    policy = current_synthetic_policy()
    with storage.write_scope():
        stored = storage.get_snapshot(policy.source_id, snapshot_id, as_of=now)
        if (
            stored is None
            or stored.usage_policy != policy
            or stored.provenance.source_type != SourceType.SYNTHETIC
        ):
            raise StoragePolicyError("MARKET_PROJECTION_UNAVAILABLE")
        deadline = authorize(
            policy,
            _PERMISSIONS,
            received_at=stored.response.received_at,
            retention_started_at=stored.provenance.retention_started_at,
            existing_expiry=stored.expires_at,
            now=now,
        )
        expires_at = earliest(deadline, now + _MAX_LEASE)
        assert expires_at is not None
        market = stored.market.source_market_mapping_id
        rows = storage.read_observations(
            StorageFilter(source_id=policy.source_id, source_market_mapping_id=market, as_of=now),
            snapshot_id=snapshot_id,
            revision=stored.snapshot.revision,
            limit=_MAX_ROWS + 1,
        )
        projection = Projection(
            generation=uuid4(),
            as_of=now,
            available_at=stored.available_at,
            expires_at=expires_at,
            received_at=stored.response.received_at,
            retention_started_at=stored.provenance.retention_started_at,
            policy=policy,
            source_id=policy.source_id,
            market_mapping_id=market,
            snapshot_id=snapshot_id,
            revision=stored.snapshot.revision,
            items=rows,
        )
        _check(projection, policy, now)
    payload = projection.model_dump_json()
    data = (
        Artifact(projection=projection, checksum=sha256(payload.encode()).hexdigest())
        .model_dump_json()
        .encode()
    )
    if len(data) > max_bytes:
        raise StoragePolicyError("MARKET_PROJECTION_UNAVAILABLE")
    temporary = None
    try:
        with NamedTemporaryFile(dir=path.parent, delete=False) as handle:
            temporary = Path(handle.name)
            handle.write(data)
            # The worker and API can share a restricted OS group.
            os.fchmod(handle.fileno(), 0o640)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)
    return projection.generation


class MarketReader:
    def __init__(
        self,
        path: Path | None,
        max_bytes: int,
        *,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
        policy: Callable[[], DataUsagePolicy | None] = current_synthetic_policy,
    ) -> None:
        self.path = path
        self.max_bytes = max_bytes
        self.clock = clock
        self.policy = policy

    def read(self, offset: int, limit: int, generation: UUID | None) -> MarketPage:
        if self.path is None:
            raise StoragePolicyError("MARKET_PROJECTION_UNAVAILABLE")
        try:
            fd = os.open(self.path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
            with os.fdopen(fd, "rb") as handle:
                if not stat.S_ISREG(os.fstat(handle.fileno()).st_mode):
                    raise ValueError("INVALID_PROJECTION")
                data = handle.read(self.max_bytes + 1)
            if len(data) > self.max_bytes:
                raise ValueError("INVALID_PROJECTION")
            artifact = Artifact.model_validate_json(data)
            projection = artifact.projection
            if sha256(projection.model_dump_json().encode()).hexdigest() != artifact.checksum:
                raise ValueError("INVALID_PROJECTION")
        except (OSError, ValueError):
            raise StoragePolicyError("MARKET_PROJECTION_UNAVAILABLE") from None
        expires = _check(projection, self.policy(), self.clock())
        if generation is not None and projection.generation != generation:
            raise StaleProjection()
        end = offset + limit
        return MarketPage(
            generation=projection.generation,
            as_of=projection.as_of,
            available_at=projection.available_at,
            expires_at=expires,
            policy_version=projection.policy.policy_version,
            items=projection.items[offset:end],
            next_offset=end if end < len(projection.items) else None,
        )


class StaleProjection(Exception):
    pass
