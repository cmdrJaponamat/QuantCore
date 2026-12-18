"""Typed requests, coverage and checkpoint metadata for historical jobs."""

from datetime import timedelta
from enum import StrEnum
from typing import Annotated, Literal, Self

from pydantic import Field, PositiveInt, StringConstraints, model_validator

from quantcore.collector.errors import ErrorCategory
from quantcore.collector.models import CollectionMode
from quantcore.core.bars import aligned
from quantcore.core.enums import MarketDataType, Resolution
from quantcore.core.models import (
    Count,
    DomainModel,
    Id,
    Instant,
    SourceInstrumentMapping,
    SourceMarketMapping,
)

type JobId = Annotated[str, StringConstraints(strict=True, pattern=r"^[a-f0-9]{32}$")]
type Cursor = Annotated[Id, Field(max_length=512)]


class BackfillStatus(StrEnum):
    COMPLETED = "COMPLETED"
    PARTIAL = "PARTIAL"
    NO_DATA = "NO_DATA"
    POLICY_BLOCKED = "POLICY_BLOCKED"
    FAILED = "FAILED"
    INTERRUPTED = "INTERRUPTED"


class BackfillCode(StrEnum):
    UNSUPPORTED = "UNSUPPORTED"
    SOURCE_WINDOW = "SOURCE_WINDOW"
    REQUEST_BUDGET = "REQUEST_BUDGET"
    RATE_WAIT = "RATE_WAIT"
    CANCELLED = "CANCELLED"
    NO_PROGRESS = "NO_PROGRESS"
    UNEXPECTED_CURSOR = "UNEXPECTED_CURSOR"
    PARTIAL_RESPONSE = "PARTIAL_RESPONSE"


class GapReason(StrEnum):
    OUTSIDE_SOURCE_WINDOW = "OUTSIDE_SOURCE_WINDOW"
    UNPROCESSED = "UNPROCESSED"
    NO_OBSERVATION = "NO_OBSERVATION"
    EXPECTED_CLOSURE = "EXPECTED_CLOSURE"


class TimeRange(DomainModel):
    start: Instant
    end: Instant

    @model_validator(mode="after")
    def check_range(self) -> Self:
        if self.start >= self.end:
            raise ValueError("исторический диапазон должен иметь положительную длину")
        return self


def nonempty_range(start: Instant, end: Instant) -> TimeRange | None:
    return TimeRange(start=start, end=end) if start < end else None


class BackfillRequest(DomainModel):
    market: SourceMarketMapping
    instruments: tuple[Id | SourceInstrumentMapping, ...] = Field(min_length=1)
    data_type: MarketDataType
    resolution: Resolution
    interval: TimeRange
    mode: CollectionMode = CollectionMode.DRY_RUN
    batch_size: PositiveInt
    request_budget: PositiveInt
    resume_id: JobId | None = None

    @property
    def series(self) -> tuple[str, ...]:
        return tuple(
            item if isinstance(item, str) else item.source_instrument_mapping_id
            for item in self.instruments
        )

    @model_validator(mode="after")
    def check_request(self) -> Self:
        if (
            self.market.market_segment_id is None
            or self.data_type
            not in (
                MarketDataType.OFFER_HISTORY,
                MarketDataType.REFERENCE_HISTORY,
                MarketDataType.MARKET_BAR,
            )
            or not aligned(self.interval.start, self.resolution)
            or not aligned(self.interval.end, self.resolution)
            or len(set(self.series)) != len(self.series)
        ):
            raise ValueError("несогласованный запрос исторического импорта")
        for item in self.instruments:
            if isinstance(item, str):
                if self.data_type != MarketDataType.MARKET_BAR:
                    raise ValueError("для истории предложений нужно соответствие инструмента")
            elif (
                self.data_type == MarketDataType.MARKET_BAR
                or item.source_id != self.market.source_id
                or item.source_market_mapping_id not in (None, self.market.source_market_mapping_id)
            ):
                raise ValueError("соответствие инструмента относится к другому источнику")
        return self


class PageProgress(DomainModel):
    instrument_index: Count
    interval: TimeRange
    starts: tuple[Instant, ...] = ()
    provisional: tuple[Instant, ...] = ()
    received: Count | None = None
    accepted: Count
    rejected: Count | None = None
    stored: Count | None = None
    duplicates: Count | None = None
    revisions: Count | None = None
    observations_with_warnings: Count | None = None
    unknown_coverage: bool | None = None
    duplicate_deliveries: Count | None = None
    partial: bool = False


class BackfillCheckpoint(DomainModel):
    schema_version: Literal[1] = 1
    job_id: JobId
    request_identity: JobId
    source_id: Id
    market_segment_id: Id
    data_type: MarketDataType
    requested_range: TimeRange
    source_window: TimeRange | None
    storage_target: JobId | None = None
    storage_generation: JobId | None = None
    instrument_index: Count = 0
    next_start: Instant | None
    cursor: Cursor | None = None
    visited_cursors: tuple[Cursor, ...] = ()
    closed_weekdays: frozenset[Annotated[int, Field(ge=0, le=6)]] = frozenset()
    requests: Count = 0
    pages_received: Count = 0
    pages: tuple[PageProgress, ...] = ()
    failed_quality_rejections: Count = 0
    next_not_before: Instant | None = None
    status: BackfillStatus = BackfillStatus.INTERRUPTED


class BackfillGap(DomainModel):
    instrument: Id
    interval: TimeRange
    reason: GapReason


class BackfillReport(DomainModel):
    job_id: JobId
    source_id: Id
    market_segment_id: Id
    mode: CollectionMode
    requested_range: TimeRange
    source_window: TimeRange | None
    available_range: TimeRange | None
    processed_range: TimeRange | None
    stored_range: TimeRange | None
    requests_performed: Count
    requests_this_run: Count
    pages_received: Count
    pages_confirmed: Count
    observations_received: Count | None
    observations_accepted: Count
    observations_rejected: Count | None
    observations_with_warnings: Count | None = None
    quality_rejected_on_failed_pages: Count = 0
    unknown_coverage_pages: Count | None = None
    duplicate_deliveries: Count | None = None
    observations_stored: Count | None
    duplicate_count: Count | None
    revision_count: Count | None
    provisional_intervals: Count
    gaps: tuple[BackfillGap, ...]
    started_at: Instant
    finished_at: Instant
    duration: timedelta
    resume_id: JobId | None
    next_instrument: Id | None
    next_start: Instant | None
    retry_at: Instant | None
    status: BackfillStatus
    error_codes: tuple[BackfillCode | ErrorCategory, ...] = ()
