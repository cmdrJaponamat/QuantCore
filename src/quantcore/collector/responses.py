"""Fetch and validate adapter responses and summarize confirmed page coverage."""

from datetime import datetime

from quantcore.adapters.base import (
    HistoryRequest,
    HistoryResult,
    MarketBarRequest,
    MarketBarResult,
    MarketDataAdapter,
    SnapshotRequest,
    SnapshotResult,
)
from quantcore.collector.errors import CollectionValidationError
from quantcore.collector.models import CollectionStatus
from quantcore.core.enums import (
    MarketDataType,
    ObservationState,
    Operation,
    PeriodStatus,
    SnapshotStatus,
    SourceType,
)
from quantcore.core.errors import UnsupportedOperationError
from quantcore.core.execution import before_request

type Request = SnapshotRequest | MarketBarRequest | HistoryRequest
type Result = SnapshotResult | MarketBarResult | HistoryResult


def fetch_response(
    adapter: MarketDataAdapter,
    market_request: Request,
    source_id: str,
    operation: Operation,
    data_type: MarketDataType,
) -> Result:
    capabilities = adapter.get_capabilities()
    if isinstance(market_request, MarketBarRequest):
        if market_request.timeframe not in capabilities.bar_resolutions:
            raise UnsupportedOperationError(source_id=source_id, operation=operation)
        if not adapter.guards_transport_requests:
            before_request(operation.value)
        return adapter.fetch_bars(market_request)
    elif isinstance(market_request, HistoryRequest):
        if (
            market_request.resolution not in capabilities.history_resolutions
            or data_type not in capabilities.data_types
        ):
            raise UnsupportedOperationError(source_id=source_id, operation=operation)
        if not adapter.guards_transport_requests:
            before_request(operation.value)
        return adapter.fetch_history(market_request)
    else:
        if not capabilities.supports_snapshot:
            raise UnsupportedOperationError(source_id=source_id, operation=operation)
        if not adapter.guards_transport_requests:
            before_request(operation.value)
        return adapter.fetch_snapshot(market_request)


def validate_response(
    result: SnapshotResult | MarketBarResult | HistoryResult,
    request: SnapshotRequest | MarketBarRequest | HistoryRequest,
    source_type: SourceType,
) -> SnapshotResult | MarketBarResult | HistoryResult:
    if isinstance(request, MarketBarRequest):
        if not isinstance(result, MarketBarResult):
            raise CollectionValidationError()
        result = MarketBarResult.model_validate(dict(result))
        if (
            result.symbol != request.symbol
            or result.timeframe != request.timeframe
            or len(result.observations) > request.limit
            or any(
                (request.start is not None and bar.open_time < request.start)
                or (request.end is not None and bar.open_time >= request.end)
                for bar in result.observations
            )
        ):
            raise CollectionValidationError()
    elif isinstance(request, HistoryRequest):
        if not isinstance(result, HistoryResult):
            raise CollectionValidationError()
        result = HistoryResult.model_validate(dict(result))
        if result.request != request:
            raise CollectionValidationError()
    else:
        if not isinstance(result, SnapshotResult):
            raise CollectionValidationError()
        result = SnapshotResult.model_validate(dict(result))
        if (
            result.status == SnapshotStatus.NO_UPDATE
            and result.previous_snapshot != request.known_snapshot
        ):
            raise CollectionValidationError()

    if (
        result.market != request.market
        or result.source_type != source_type
        or result.provenance.run_id != request.run_id
        or result.response.bronze_archive_id is not None
    ):
        raise CollectionValidationError()
    if result.status != SnapshotStatus.NO_UPDATE:
        validated = len(result.observations)
        received = result.response.records_received
        rejected = result.response.records_rejected
        if received is not None and (
            (validated > received) or (rejected is not None and validated + rejected != received)
        ):
            raise CollectionValidationError()
    return result


def duplicate_rows(result: object) -> int:
    if isinstance(result, SnapshotResult):
        keys = [row.source_instrument_mapping_id for row in result.observations]
    elif isinstance(result, MarketBarResult):
        # The result contract is one series within an adapter delivery.
        keys = [(row.open_time, row.series_dimensions) for row in result.observations]
    elif isinstance(result, HistoryResult):
        keys = [row.period_start for row in result.observations]
    else:
        return 0
    return len(keys) - len(set(keys))


def page_coverage(
    result: Result | None,
    market_request: Request,
    status: CollectionStatus,
) -> tuple[tuple[datetime, ...], tuple[datetime, ...], str | None]:
    covered = ()
    provisional = ()
    cursor = None
    if status in (CollectionStatus.SUCCESS, CollectionStatus.PARTIAL, CollectionStatus.EMPTY):
        if isinstance(result, HistoryResult):
            observed = tuple(
                row
                for row in result.observations
                if row.observation_state != ObservationState.MISSING
            )
            covered = tuple(row.period_start for row in observed)
            provisional = tuple(
                row.period_start for row in observed if row.period_status == PeriodStatus.OPEN
            )
            cursor = result.next_cursor
        elif (
            isinstance(result, MarketBarResult)
            and isinstance(market_request, MarketBarRequest)
            and market_request.start is not None
        ):
            covered = tuple(bar.open_time for bar in result.observations)
            provisional = tuple(bar.open_time for bar in result.observations if not bar.is_closed)
            cursor = result.next_cursor
    return covered, provisional, cursor
