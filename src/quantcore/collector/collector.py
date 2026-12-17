"""Orchestrate one adapter request and, when allowed, one storage write."""

import logging
from collections import deque
from collections.abc import Callable
from contextlib import nullcontext
from datetime import UTC, datetime
from uuid import uuid4

from pydantic import TypeAdapter, ValidationError

from quantcore.adapters.base import (
    HistoryRequest,
    HistoryResult,
    MarketBarRequest,
    MarketBarResult,
    MarketDataAdapter,
    SnapshotRequest,
    SnapshotResult,
)
from quantcore.collector.errors import CollectionValidationError, ErrorCategory
from quantcore.collector.models import (
    CollectionMode,
    CollectionRequest,
    CollectionRun,
    CollectionStatus,
    RawStatus,
)
from quantcore.config import DEFAULT_COLLECTOR_HISTORY_SIZE
from quantcore.core.enums import (
    MarketDataType,
    ObservationState,
    Operation,
    PeriodStatus,
    QualitySeverity,
    SnapshotStatus,
    SourceType,
)
from quantcore.core.errors import (
    AdapterError,
    AuthenticationError,
    ConfigurationError,
    InvalidResponseError,
    RateLimitError,
    SchemaMismatchError,
    SourceTimeoutError,
    SourceUnavailableError,
    UnsupportedOperationError,
)
from quantcore.core.execution import before_request, checkpoint
from quantcore.core.models import Instant, MarketSnapshot, SnapshotIdentity
from quantcore.observability.logging import event
from quantcore.quality.engine import QualityEngine
from quantcore.quality.models import QualityCode, QualityDecision, QualityDimension, QualityRule
from quantcore.storage.base import (
    BarStorage,
    HistoryStorage,
    OutOfOrderRevisionError,
    SaveStatus,
    Storage,
    StorageConflictError,
    StorageError,
    StoragePolicyError,
    StoragePrecisionError,
)
from quantcore.storage.policy import (
    ConditionEvidence,
    StoragePermission,
    authorize,
    authorize_derivation,
    earliest,
)
from quantcore.storage.raw import RawArchive, RawReceipt

_LOG = logging.getLogger(__name__)
_INSTANT = TypeAdapter(Instant)
_SUCCESS_STATUS = {
    SnapshotStatus.NEW: CollectionStatus.SUCCESS,
    SnapshotStatus.EMPTY: CollectionStatus.EMPTY,
    SnapshotStatus.PARTIAL: CollectionStatus.PARTIAL,
    SnapshotStatus.NO_UPDATE: CollectionStatus.NO_UPDATE,
}
_ADAPTER_FAILURES = (
    (SourceUnavailableError, ErrorCategory.SOURCE_UNAVAILABLE),
    (RateLimitError, ErrorCategory.RATE_LIMIT),
    (AuthenticationError, ErrorCategory.AUTHENTICATION),
    (SchemaMismatchError, ErrorCategory.SCHEMA_MISMATCH),
    (InvalidResponseError, ErrorCategory.INVALID_RESPONSE),
    (UnsupportedOperationError, ErrorCategory.UNSUPPORTED_OPERATION),
    (ConfigurationError, ErrorCategory.CONFIGURATION),
    (AdapterError, ErrorCategory.ADAPTER),
)


class Collector:
    """The caller owns the injected resources and their lifetimes."""

    def __init__(
        self,
        adapter: MarketDataAdapter,
        *,
        storage: Storage | BarStorage | HistoryStorage | None = None,
        quality: QualityEngine | None = None,
        raw_archive: RawArchive | None = None,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
        new_run_id: Callable[[], str] = lambda: str(uuid4()),
        history_size: int = DEFAULT_COLLECTOR_HISTORY_SIZE,
    ) -> None:
        self._adapter = adapter
        self._storage = storage
        self._quality = quality or QualityEngine()
        self._raw_archive = raw_archive
        self._clock = clock
        self._new_run_id = new_run_id
        self._history: deque[CollectionRun] = deque(maxlen=history_size)

    @property
    def last_run(self) -> CollectionRun | None:
        return self._history[-1] if self._history else None

    def list_runs(self) -> tuple[CollectionRun, ...]:
        """Return the bounded collection of metadata-only reports from this process."""
        return tuple(self._history)

    def pending_raw(self) -> tuple[RawReceipt, ...]:
        """Find completed Bronze artifacts without a committed link in Silver."""
        if self._raw_archive is None or not callable(
            getattr(self._storage, "has_archived_response", None)
        ):
            raise StorageError("Для сверки необходимы Bronze и Silver.")
        assert self._storage is not None
        receipts = self._raw_archive.list_receipts()
        if not receipts:
            return ()
        self._storage.initialize()
        return tuple(
            receipt
            for receipt in receipts
            if not self._storage.has_archived_response(receipt.source_id, receipt.archive_id)
        )

    def collect(
        self, request: CollectionRequest, *, evidence: tuple[ConditionEvidence, ...] = ()
    ) -> CollectionRun:
        incoming = request.bar_request or request.history_request or request.snapshot_request
        assert incoming is not None
        started = self._now()
        run_id = incoming.run_id or self._new_run_id()
        bar_request = isinstance(incoming, MarketBarRequest)
        history_request = isinstance(incoming, HistoryRequest)
        if bar_request:
            operation, save_name, data_type = (
                Operation.FETCH_BARS,
                "save_bars",
                MarketDataType.MARKET_BAR,
            )
        elif history_request:
            operation, save_name, data_type = (
                Operation.FETCH_HISTORY,
                "save_history",
                incoming.data_type,
            )
        else:
            operation, save_name, data_type = (
                Operation.FETCH_SNAPSHOT,
                "save_snapshot",
                MarketDataType.OFFER_SNAPSHOT,
            )
        if isinstance(incoming, SnapshotRequest) and incoming.known_snapshot is not None:
            known = incoming.known_snapshot
            incoming = incoming.model_copy(
                update={
                    "known_snapshot": SnapshotIdentity(
                        snapshot_id=known.snapshot_id,
                        revision=known.revision,
                        content_fingerprint=known.content_fingerprint,
                    )
                }
            )
        market_request = incoming.model_copy(update={"run_id": run_id})
        market = market_request.market
        market_id = market.market_segment_id or market.source_market_mapping_id
        event(
            _LOG,
            logging.INFO,
            "COLLECTION_STARTED",
            run_id=run_id,
            source_id=market.source_id,
            market_id=market_id,
            mode=request.mode,
        )

        assessment = self._quality.begin(
            run_id,
            market.source_id,
            market.market_segment_id,
            data_type,
            request.mode,
            started,
        )
        fetched = None
        result = None
        saved = None
        receipt = None
        raw_status = RawStatus.SKIPPED
        error_category = None
        safe_message = None
        adapter_error = None
        raw_stage = False
        try:
            source = self._adapter.source
            storage = self._storage
            save_method = getattr(storage, save_name, None)
            if market.source_id != source.source_id or (
                request.mode == CollectionMode.PERSIST and not callable(save_method)
            ):
                raise ConfigurationError(source_id=source.source_id, operation=operation)
            capabilities = self._adapter.get_capabilities()
            if isinstance(market_request, MarketBarRequest):
                if market_request.timeframe not in capabilities.bar_resolutions:
                    raise UnsupportedOperationError(source_id=source.source_id, operation=operation)
                if not self._adapter.guards_transport_requests:
                    before_request(operation.value)
                fetched = self._adapter.fetch_bars(market_request)
            elif isinstance(market_request, HistoryRequest):
                if (
                    market_request.resolution not in capabilities.history_resolutions
                    or data_type not in capabilities.data_types
                ):
                    raise UnsupportedOperationError(source_id=source.source_id, operation=operation)
                if not self._adapter.guards_transport_requests:
                    before_request(operation.value)
                fetched = self._adapter.fetch_history(market_request)
            else:
                if not capabilities.supports_snapshot:
                    raise UnsupportedOperationError(source_id=source.source_id, operation=operation)
                if not self._adapter.guards_transport_requests:
                    before_request(operation.value)
                fetched = self._adapter.fetch_snapshot(market_request)
            checkpoint()
            result = _validate_result(fetched, market_request, source.source_type)
            self._quality.assess(
                assessment,
                result,
                market_request,
                source,
                self._now(),
                evidence=evidence,
                history_limits=(
                    self._adapter.history_limits(data_type, market_request.timeframe)
                    if isinstance(market_request, MarketBarRequest)
                    else self._adapter.history_limits(data_type, market_request.resolution)
                    if isinstance(market_request, HistoryRequest)
                    else None
                ),
                retained_inputs=(
                    getattr(storage, "retained_quality_inputs", None)
                    if request.mode == CollectionMode.PERSIST
                    else None
                ),
            )
            if assessment.report.decision == QualityDecision.REJECTED:
                raise CollectionValidationError()
            if isinstance(result, MarketBarResult) and request.mode == CollectionMode.DRY_RUN:
                authorize_derivation(
                    result.observations,
                    result.usage_policy,
                    (),
                    received_at=result.response.received_at,
                    retention_started_at=result.provenance.retention_started_at,
                    now=self._now(),
                    evidence=evidence,
                )

            result_status = result.status
            if request.mode == CollectionMode.PERSIST:
                assert storage is not None and callable(save_method)
                raw = request.archive_raw and result.response.raw_body is not None
                if raw and self._raw_archive is None:
                    raise ConfigurationError(
                        source_id=source.source_id,
                        operation=operation,
                    )
                if request.archive_raw and not raw:
                    raw_status = RawStatus.UNAVAILABLE
                self._authorize_persistence(result, raw=raw, evidence=evidence)

                write_scope = getattr(storage, "write_scope", nullcontext)
                with write_scope():
                    checkpoint()
                    if raw:
                        assert self._raw_archive is not None
                        raw_stage = True
                        receipt = self._raw_archive.save(result, evidence=evidence)
                        raw_status = RawStatus.PENDING_SILVER
                        if receipt.expires_at is not None:
                            raise StoragePolicyError("Архиву требуется автоматическое удаление.")
                        result = result.model_copy(
                            update={
                                "response": result.response.model_copy(
                                    update={"bronze_archive_id": receipt.archive_id}
                                ),
                            }
                        )
                        raw_stage = False
                    storage.initialize()

                    def write():
                        outcome = save_method(result, evidence=evidence)
                        if (outcome.status == SaveStatus.NO_UPDATE) != (
                            result_status == SnapshotStatus.NO_UPDATE
                        ) or outcome.observations_written + outcome.duplicates != len(
                            result.observations
                        ):
                            raise StorageError(
                                "Отчёт записи не согласован с полученным результатом."
                            )
                        return outcome

                    save_quality = getattr(storage, "save_with_quality", None)
                    if self._quality.settings.persist_annotations and callable(save_quality):
                        saved = save_quality(write, result, assessment, evidence=evidence)
                    else:
                        saved = write()
                        assessment.after_save(saved)
                    if receipt is not None:
                        raw_status = RawStatus.LINKED
            self._quality.confirm(assessment)
            status = _SUCCESS_STATUS[result_status]
        except AdapterError as error:
            status = CollectionStatus.FAILED
            if isinstance(error, InvalidResponseError):
                assessment.finding(
                    QualityRule.STRUCTURE,
                    QualityDimension.STRUCTURE,
                    QualityCode.SCHEMA_MISMATCH
                    if isinstance(error, SchemaMismatchError)
                    else QualityCode.INVALID_STRUCTURE,
                    QualitySeverity.ERROR,
                )
                assessment.report = assessment.report.model_copy(
                    update={"decision": QualityDecision.REJECTED}
                )
            adapter_error = error
            for error_type, category in _ADAPTER_FAILURES:
                if isinstance(error, error_type):
                    error_category, safe_message = category, error_type.description
                    break
        except (ValidationError, CollectionValidationError):
            status = CollectionStatus.FAILED
            error_category = ErrorCategory.VALIDATION
            safe_message = "Ответ не прошёл проверку контракта сбора."
            if assessment.report.decision != QualityDecision.REJECTED:
                duplicates = _duplicate_rows(fetched)
                assessment.finding(
                    QualityRule.STRUCTURE,
                    QualityDimension.STRUCTURE,
                    QualityCode.DUPLICATE_RECORD if duplicates else QualityCode.INVALID_STRUCTURE,
                    QualitySeverity.ERROR,
                    count=duplicates or None,
                )
                assessment.report = assessment.report.model_copy(
                    update={"decision": QualityDecision.REJECTED}
                )
        except (StorageConflictError, StoragePrecisionError) as error:
            status = CollectionStatus.FAILED
            # Preserve the existing Collector category while exposing a typed root cause.
            error_category = ErrorCategory.STORAGE
            safe_message = "Нарушена совместимость данных с хранилищем."
            if isinstance(error, StoragePrecisionError):
                assessment.finding(
                    QualityRule.PRECISION,
                    QualityDimension.STRUCTURE,
                    QualityCode.INVALID_PRECISION,
                    QualitySeverity.ERROR,
                )
            else:
                assessment.finding(
                    QualityRule.DELIVERY,
                    QualityDimension.DELIVERY,
                    QualityCode.OUT_OF_ORDER_REVISION
                    if isinstance(error, OutOfOrderRevisionError)
                    else QualityCode.IDENTITY_CONFLICT,
                    QualitySeverity.ERROR,
                )
            assessment.report = assessment.report.model_copy(
                update={
                    "decision": QualityDecision.REJECTED,
                    "accepted": 0,
                    "accepted_with_warnings": 0,
                    "rejected": assessment.report.evaluated,
                }
            )
        except StoragePolicyError:
            status = CollectionStatus.POLICY_BLOCKED
            error_category = ErrorCategory.POLICY
            safe_message = "Политика или обязательный срок хранения блокирует запись."
        except StorageError:
            status = CollectionStatus.FAILED
            if raw_stage:
                error_category = ErrorCategory.RAW_STORAGE
                safe_message = "Не удалось записать исходный ответ."
            else:
                error_category = ErrorCategory.STORAGE
                safe_message = "Не удалось подтвердить запись нормализованного снимка."

        finished = max(started, self._now())
        snapshot = (
            (result.snapshot or result.previous_snapshot)
            if isinstance(result, SnapshotResult)
            else None
        )
        bars = result.observations if isinstance(result, MarketBarResult) else None
        closed = sum(bar.is_closed for bar in bars) if bars is not None else None
        response = result.response if result is not None else None
        validated = None
        if result is not None and (
            result.status != SnapshotStatus.NO_UPDATE or result.response.records_received == 0
        ):
            validated = len(result.observations)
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
                provisional = tuple(
                    bar.open_time for bar in result.observations if not bar.is_closed
                )
                cursor = result.next_cursor
        run = CollectionRun(
            run_id=run_id,
            source_id=market.source_id,
            market_segment_id=market.market_segment_id,
            source_market_mapping_id=market.source_market_mapping_id,
            collection_mode=request.mode,
            started_at=started,
            finished_at=finished,
            duration=finished - started,
            status=status,
            data_type=data_type,
            covered_starts=covered,
            provisional_starts=provisional,
            next_cursor=cursor,
            snapshot_status=result.status if isinstance(result, SnapshotResult) else None,
            bar_status=result.status if bars is not None else None,
            symbol=market_request.symbol if isinstance(market_request, MarketBarRequest) else None,
            timeframe=market_request.timeframe
            if isinstance(market_request, MarketBarRequest)
            else None,
            bars_closed=closed,
            bars_open=len(bars) - closed if bars is not None and closed is not None else None,
            observation_at=(
                snapshot.observed_at
                if isinstance(snapshot, MarketSnapshot)
                else max((min(bar.close_time, bar.received_at) for bar in bars), default=None)
                if bars is not None
                else None
            )
            if saved and saved.observations_written
            else None,
            first_bar_open_at=min(bar.open_time for bar in bars) if bars else None,
            last_bar_open_at=max(bar.open_time for bar in bars) if bars else None,
            request_duration=response.request_duration if response else None,
            save_status=saved.status if saved else None,
            records_received=response.records_received if response else None,
            records_validated=validated,
            records_rejected=response.records_rejected if response else None,
            records_saved=saved.observations_written if saved else None,
            duplicate_count=saved.duplicates if saved else None,
            revision_count=saved.new_revisions if saved else None,
            snapshot_identity=SnapshotIdentity(
                snapshot_id=snapshot.snapshot_id,
                revision=snapshot.revision,
                content_fingerprint=snapshot.content_fingerprint,
            )
            if snapshot is not None
            else None,
            snapshot_id=saved.snapshot_id if saved else snapshot.snapshot_id if snapshot else None,
            revision=saved.revision if saved else snapshot.revision if snapshot else None,
            source_response_id=response.response_id if response else None,
            raw_status=raw_status,
            bronze_archive_id=receipt.archive_id if receipt else None,
            quality=assessment.finish(finished),
            error_category=error_category,
            safe_error_message=safe_message,
            timed_out=isinstance(adapter_error, SourceTimeoutError),
            retryable=adapter_error.retryable if adapter_error is not None else None,
            retry_after=adapter_error.retry_after
            if isinstance(adapter_error, RateLimitError)
            else None,
            http_status=adapter_error.http_status
            if adapter_error
            else response.http_status
            if response
            else None,
        )
        self._history.append(run)
        event(
            _LOG,
            logging.WARNING if error_category else logging.INFO,
            "COLLECTION_FINISHED",
            run_id=run.run_id,
            source_id=run.source_id,
            market_id=market_id,
            mode=run.collection_mode,
            status=run.status,
            duration_seconds=run.duration.total_seconds(),
            records_received=run.records_received,
            records_saved=run.records_saved,
            duplicates=run.duplicate_count,
            revisions=run.revision_count,
            error_code=run.error_category,
            http_status=run.http_status,
            retryable=run.retryable,
        )
        return run

    def _now(self) -> datetime:
        return _INSTANT.validate_python(self._clock())

    def _authorize_persistence(
        self,
        result: SnapshotResult | MarketBarResult | HistoryResult,
        *,
        raw: bool,
        evidence: tuple[ConditionEvidence, ...],
    ) -> None:
        permissions = (StoragePermission.NORMALIZED, StoragePermission.ARCHIVE)
        if raw:
            permissions += (StoragePermission.RAW,)
        now = self._now()
        received_at = result.response.received_at
        expiry = authorize(
            result.usage_policy,
            permissions,
            received_at=received_at,
            retention_started_at=result.provenance.retention_started_at,
            now=now,
            evidence=evidence,
        )
        if isinstance(result, MarketBarResult):
            expiry = earliest(
                expiry,
                authorize_derivation(
                    result.observations,
                    result.usage_policy,
                    permissions,
                    received_at=received_at,
                    retention_started_at=result.provenance.retention_started_at,
                    now=now,
                    evidence=evidence,
                ),
            )
        if expiry is not None:
            raise StoragePolicyError(
                "Постоянному хранению с TTL требуется автоматическое удаление."
            )


def _validate_result(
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


def _duplicate_rows(result: object) -> int:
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
