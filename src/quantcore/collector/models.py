"""Requests and reports contain references and counts, never market rows."""

from datetime import timedelta
from enum import StrEnum
from typing import Annotated, Self

from pydantic import Field, StrictBool, model_validator

from quantcore.adapters.base import HistoryRequest, MarketBarRequest, SnapshotRequest
from quantcore.collector.errors import ErrorCategory
from quantcore.core.enums import MarketDataType, Resolution, SnapshotStatus
from quantcore.core.models import (
    Count,
    DomainModel,
    HttpStatus,
    Id,
    Instant,
    Label,
    Revision,
    SnapshotIdentity,
)
from quantcore.quality.models import QualityReport
from quantcore.storage.base import SaveStatus


class CollectionMode(StrEnum):
    DRY_RUN = "DRY_RUN"
    PERSIST = "PERSIST"


class CollectionStatus(StrEnum):
    SUCCESS = "SUCCESS"
    NO_UPDATE = "NO_UPDATE"
    EMPTY = "EMPTY"
    PARTIAL = "PARTIAL"
    POLICY_BLOCKED = "POLICY_BLOCKED"
    FAILED = "FAILED"


class RawStatus(StrEnum):
    SKIPPED = "SKIPPED"
    UNAVAILABLE = "UNAVAILABLE"
    PENDING_SILVER = "PENDING_SILVER"
    LINKED = "LINKED"


class CollectionRequest(DomainModel):
    snapshot_request: SnapshotRequest | None = None
    bar_request: MarketBarRequest | None = None
    history_request: HistoryRequest | None = None
    mode: CollectionMode = CollectionMode.DRY_RUN
    archive_raw: StrictBool = False

    @model_validator(mode="after")
    def check_request(self) -> Self:
        if (
            sum(
                item is not None
                for item in (self.snapshot_request, self.bar_request, self.history_request)
            )
            != 1
        ):
            raise ValueError("задайте один тип запроса рыночных данных")
        return self


class CollectionRun(DomainModel):
    run_id: Id
    source_id: Id
    market_segment_id: Id | None = None
    source_market_mapping_id: Id
    collection_mode: CollectionMode
    started_at: Instant
    finished_at: Instant
    duration: Annotated[timedelta, Field(ge=timedelta(0))]
    status: CollectionStatus
    data_type: MarketDataType = MarketDataType.OFFER_SNAPSHOT
    snapshot_status: SnapshotStatus | None = None
    bar_status: SnapshotStatus | None = None
    symbol: Id | None = None
    timeframe: Resolution | None = None
    bars_closed: Count | None = None
    bars_open: Count | None = None
    observation_at: Instant | None = Field(default=None, exclude_if=lambda value: value is None)
    first_bar_open_at: Instant | None = None
    last_bar_open_at: Instant | None = None
    covered_starts: tuple[Instant, ...] = Field(default=(), exclude_if=lambda value: not value)
    provisional_starts: tuple[Instant, ...] = Field(default=(), exclude_if=lambda value: not value)
    next_cursor: Id | None = Field(default=None, exclude_if=lambda value: value is None)
    request_duration: Annotated[timedelta, Field(ge=timedelta(0))] | None = None
    save_status: SaveStatus | None = None
    records_received: Count | None = None
    records_validated: Count | None = None
    records_rejected: Count | None = None
    records_saved: Count | None = None
    duplicate_count: Count | None = None
    revision_count: Count | None = None
    snapshot_id: Id | None = None
    snapshot_identity: SnapshotIdentity | None = Field(default=None, exclude_if=lambda v: v is None)
    revision: Revision | None = None
    source_response_id: Id | None = None
    raw_status: RawStatus = RawStatus.SKIPPED
    quality: QualityReport | None = Field(default=None, exclude_if=lambda value: value is None)
    bronze_archive_id: Id | None = None
    error_category: ErrorCategory | None = None
    safe_error_message: Label | None = None
    timed_out: StrictBool = Field(default=False, exclude_if=lambda value: not value)
    retryable: StrictBool | None = None
    retry_after: Annotated[timedelta, Field(ge=timedelta(0))] | None = None
    http_status: HttpStatus | None = None

    @model_validator(mode="after")
    def check_run(self) -> Self:
        if (
            self.finished_at < self.started_at
            or self.duration != self.finished_at - self.started_at
        ):
            raise ValueError("время запуска и его длительность не совпадают")
        if self.save_status is None and any(
            count is not None
            for count in (self.records_saved, self.duplicate_count, self.revision_count)
        ):
            raise ValueError("счётчики сохранения требуют результата Storage")
        if (self.bronze_archive_id is not None) != (
            self.raw_status in (RawStatus.PENDING_SILVER, RawStatus.LINKED)
        ):
            raise ValueError("состояние архива требует согласованного идентификатора")
        return self
