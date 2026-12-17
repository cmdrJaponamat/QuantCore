"""Typed storage operations, selection criteria and outcomes."""

from datetime import datetime
from enum import StrEnum
from typing import TYPE_CHECKING, Protocol, Self

from pydantic import Field, model_validator

from quantcore.adapters.base import (
    HistoricalPriceObservation,
    HistoryResult,
    InstrumentCatalog,
    MarketBarResult,
    SnapshotResult,
)
from quantcore.core.bars import MarketBar, PriceSemantics
from quantcore.core.enums import Resolution, SnapshotStatus
from quantcore.core.models import (
    Count,
    DataProvenance,
    DataQualityIssue,
    DataUsagePolicy,
    DomainModel,
    Id,
    Instant,
    MarketOfferSnapshot,
    MarketSnapshot,
    Revision,
    SourceMarketMapping,
    SourceResponse,
)

if TYPE_CHECKING:
    from quantcore.storage.policy import ConditionEvidence


class StorageError(Exception):
    """Storage operation failed without committing a partial result."""


class StorageConflictError(StorageError):
    """Stored identifiers conflict with the incoming data."""


class OutOfOrderRevisionError(StorageConflictError):
    """A superseded observation cannot replace a later revision."""


class StoragePrecisionError(StorageError):
    """A value does not fit the exact physical representation."""


class StoragePolicyError(StorageError):
    """The operation is not explicitly permitted."""


class SaveStatus(StrEnum):
    SAVED = "SAVED"
    DUPLICATE = "DUPLICATE"
    NO_UPDATE = "NO_UPDATE"


class SaveResult(DomainModel):
    status: SaveStatus
    snapshot_id: Id | None = None
    revision: Revision | None = None
    observations_written: Count = 0
    duplicates: Count = 0
    rejected: Count = 0
    new_revisions: Count = 0
    delivery_replayed: bool = Field(default=False, exclude_if=lambda value: not value)


class StorageFilter(DomainModel):
    source_id: Id | None = None
    market_segment_id: Id | None = None
    source_market_mapping_id: Id | None = None
    instrument_id: Id | None = None
    start: Instant | None = None
    end: Instant | None = None
    as_of: Instant | None = None

    @model_validator(mode="after")
    def check_range(self) -> Self:
        if self.start is not None and self.end is not None and self.start >= self.end:
            raise ValueError("start должен быть раньше end")
        return self


class BarFilter(StorageFilter):
    instrument_variant_id: Id | None = None
    timeframe: Resolution | None = None
    quote_currency: Id | None = None
    price_semantics: PriceSemantics | None = None
    price_metric: Id | None = None
    aggregation_method: Id | None = None


class StoredSnapshot(DomainModel):
    snapshot: MarketSnapshot
    market: SourceMarketMapping
    response: SourceResponse
    provenance: DataProvenance
    usage_policy: DataUsagePolicy
    status: SnapshotStatus
    ingested_at: Instant
    available_at: Instant
    expires_at: Instant | None = None
    quality_issues: tuple[DataQualityIssue, ...] = ()
    catalog: InstrumentCatalog | None = None


class StoredHistory(DomainModel):
    observation_id: Id
    observation: HistoricalPriceObservation
    provenance: DataProvenance
    usage_policy: DataUsagePolicy
    ingested_at: Instant
    available_at: Instant
    expires_at: Instant | None = None


class HistoryStorage(Protocol):
    def initialize(self) -> None: ...

    def save_history(
        self, result: HistoryResult, *, evidence: tuple["ConditionEvidence", ...] = ()
    ) -> SaveResult: ...

    def read_history(self, selection: StorageFilter | None = None) -> tuple[StoredHistory, ...]: ...


class StorageStats(DomainModel):
    snapshots: Count
    revisions: Count
    observations: Count
    deliveries: Count
    size_bytes: Count


class Storage(Protocol):
    def initialize(self) -> None: ...

    def save_snapshot(
        self, result: SnapshotResult, *, evidence: tuple["ConditionEvidence", ...] = ()
    ) -> SaveResult: ...

    def get_snapshot(
        self,
        source_id: str,
        snapshot_id: str,
        *,
        source_market_mapping_id: str | None = None,
        revision: int | None = None,
        as_of: datetime | None = None,
    ) -> StoredSnapshot | None: ...

    def list_snapshots(
        self, selection: StorageFilter | None = None
    ) -> tuple[StoredSnapshot, ...]: ...

    def read_observations(
        self, selection: StorageFilter | None = None
    ) -> tuple[MarketOfferSnapshot, ...]: ...

    def has_archived_response(self, source_id: str, archive_id: str) -> bool: ...

    def get_storage_stats(self) -> StorageStats: ...

    def close(self) -> None: ...


class BarStorage(Protocol):
    def initialize(self) -> None: ...

    def save_bars(
        self, result: MarketBarResult, *, evidence: tuple["ConditionEvidence", ...] = ()
    ) -> SaveResult: ...

    def read_bars(self, selection: StorageFilter | None = None) -> tuple[MarketBar, ...]: ...
