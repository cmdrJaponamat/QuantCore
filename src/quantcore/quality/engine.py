"""Shared assessment of normalized snapshots, historical offers and bars."""

from collections import Counter, OrderedDict
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from decimal import Decimal
from hashlib import sha256
from json import dumps
from statistics import median

from pydantic import ValidationError

from quantcore.adapters.base import (
    HistoricalPriceObservation,
    HistoryLimits,
    HistoryRequest,
    HistoryResult,
    MarketBarRequest,
    MarketBarResult,
    SnapshotRequest,
    SnapshotResult,
)
from quantcore.core.bars import BAR_PERIODS, MarketBar
from quantcore.core.enums import (
    Completeness,
    MarketDataType,
    ObservationState,
    PeriodStatus,
    QualitySeverity,
)
from quantcore.core.models import DataSource, MarketOfferSnapshot
from quantcore.quality.freshness import classify_freshness
from quantcore.quality.models import (
    AssessmentMode,
    Freshness,
    QualityCode,
    QualityDecision,
    QualityDimension,
    QualityFinding,
    QualityReport,
    QualityRule,
    QualitySettings,
)
from quantcore.storage.base import SaveResult, StoragePolicyError, StoragePrecisionError
from quantcore.storage.policy import (
    ConditionEvidence,
    StoragePermission,
    authorize,
    authorize_derivation,
    earliest,
)
from quantcore.storage.schema import DECIMAL_COLUMNS, encode_decimal

type MarketResult = SnapshotResult | HistoryResult | MarketBarResult
type MarketRequest = SnapshotRequest | HistoryRequest | MarketBarRequest
type Observation = MarketBar | MarketOfferSnapshot | HistoricalPriceObservation

_ERROR = QualitySeverity.ERROR
_WARNING = QualitySeverity.WARNING
_INFO = QualitySeverity.INFO
_PRICE_FIELDS = ("open", "high", "low", "close")
_UTC_GRID = datetime.fromisoformat("1970-01-01T00:00:00+00:00")


def _digest(*parts: object) -> str:
    return sha256(
        dumps(parts, default=str, sort_keys=True, ensure_ascii=False).encode()
    ).hexdigest()


@dataclass(frozen=True)
class Sample:
    series: tuple
    observation_id: str
    observed: datetime
    available: datetime
    value: Decimal
    source: str
    response: str
    expiry: datetime | None
    annotation_allowed: bool


@dataclass
class Assessment:
    """Bounded details and uncapped counters; reference prices stay in memory only."""

    report: QualityReport
    limit: int
    samples: list[Sample] = field(default_factory=list)
    stream_stamp: tuple[tuple, datetime, datetime] | None = None
    dependencies: set[tuple[str, str]] = field(default_factory=set)
    annotation_allowed: bool = True
    warnings: set[str] = field(default_factory=set)
    by_severity: Counter = field(default_factory=Counter)
    by_rule: Counter = field(default_factory=Counter)
    details: list[QualityFinding] = field(default_factory=list)

    def finding(
        self,
        rule: QualityRule,
        dimension: QualityDimension,
        code: QualityCode,
        severity: QualitySeverity,
        *,
        row_id: str | None = None,
        at: datetime | None = None,
        revision: int | None = None,
        count: int | None = None,
    ) -> None:
        self.by_severity[severity] += 1
        self.by_rule[rule] += 1
        if row_id is not None and severity == _WARNING:
            self.warnings.add(row_id)
        if len(self.details) < self.limit:
            self.details.append(
                QualityFinding(
                    finding_id=_digest(self.report.assessment_id, rule, code, row_id, at),
                    rule=rule,
                    dimension=dimension,
                    code=code,
                    severity=severity,
                    observation_id=row_id,
                    observation_at=at,
                    observation_revision=revision,
                    count=count,
                )
            )

    def finish(self, now: datetime) -> QualityReport:
        self.report = self.report.model_copy(
            update={
                "finished_at": now,
                "duration": now - self.report.started_at,
                "findings": tuple(self.details),
                "findings_by_severity": dict(self.by_severity),
                "findings_by_rule": dict(self.by_rule),
                "omitted_findings": self.by_severity.total() - len(self.details),
            }
        )
        return self.report

    def after_save(self, result: SaveResult) -> None:
        for code, count in (
            (QualityCode.DUPLICATE_DELIVERY, int(result.delivery_replayed)),
            (QualityCode.DUPLICATE_RECORD, 0 if result.delivery_replayed else result.duplicates),
            (QualityCode.VALID_REVISION, result.new_revisions),
        ):
            if count:
                self.finding(
                    QualityRule.DELIVERY, QualityDimension.DELIVERY, code, _INFO, count=count
                )
        self.report = self.report.model_copy(
            update={
                "duplicate_deliveries": int(result.delivery_replayed),
                "duplicate_records": 0 if result.delivery_replayed else result.duplicates,
                "valid_revisions": result.new_revisions,
            }
        )


def _observation_time(row: Observation) -> datetime | None:
    if isinstance(row, MarketBar):
        return row.open_time
    if isinstance(row, HistoricalPriceObservation):
        return row.period_start
    return row.observed_at


def _identity(result: MarketResult, row: Observation) -> str:
    if isinstance(row, MarketBar):
        series = (row.instrument_id, row.timeframe, row.series_dimensions)
    elif isinstance(row, HistoricalPriceObservation):
        series = (
            row.instrument.source_instrument_mapping_id,
            row.resolution,
            row.currency,
            row.aggregation_method,
        )
    else:
        series = (row.snapshot_id, row.source_instrument_mapping_id, row.currency)
    return _digest(
        result.market.source_id,
        result.market.source_market_mapping_id,
        _observation_time(row),
        series,
    )


def _revision(row: Observation) -> int | None:
    return row.snapshot_revision if isinstance(row, MarketOfferSnapshot) else row.revision


def _check_precision(row: Observation) -> None:
    if isinstance(row, MarketBar):
        for name in _PRICE_FIELDS:
            encode_decimal(getattr(row, name), signed=True)
        for value in (row.volume, row.coverage):
            encode_decimal(value)
    elif isinstance(row, HistoricalPriceObservation):
        for value in row.price_metrics.values():
            encode_decimal(value, signed=row.data_type == MarketDataType.REFERENCE_HISTORY)
        for value in row.quantity_metrics.values():
            encode_decimal(value)
    else:
        for name in DECIMAL_COLUMNS:
            encode_decimal(getattr(row, name))
        if row.active_listings_count is not None and row.active_listings_count > 2**63 - 1:
            raise StoragePrecisionError("Счётчик превышает точность хранилища.")


class QualityEngine:
    def __init__(self, settings: QualitySettings | None = None) -> None:
        self.settings = settings or QualitySettings()
        profile = self.settings.model_dump(mode="json")
        for key in ("enabled_rules", "observation_types", "required_instruments"):
            profile[key] = sorted(profile[key])
        self.fingerprint = _digest(profile)
        self._history: OrderedDict[tuple, dict[datetime, Sample]] = OrderedDict()
        self._latest_stream: OrderedDict[tuple, tuple[datetime, datetime]] = OrderedDict()

    def begin(
        self,
        run_id: str,
        source: str,
        segment: str | None,
        data_type: MarketDataType,
        collection_mode: str,
        started: datetime,
        mode: AssessmentMode = AssessmentMode.POINT_IN_TIME,
    ) -> Assessment:
        return Assessment(
            QualityReport(
                assessment_id=_digest(run_id, source, started, self.fingerprint, mode),
                source_id=source,
                market_segment_id=segment,
                data_type=data_type,
                collection_mode=collection_mode,
                assessment_mode=mode,
                configuration_version=self.settings.version,
                configuration_fingerprint=self.fingerprint,
                started_at=started,
                finished_at=started,
                duration=timedelta(0),
                decision=QualityDecision.NOT_ASSESSED,
            ),
            self.settings.max_findings,
        )

    def assess(
        self,
        assessment: Assessment,
        result: MarketResult,
        request: MarketRequest,
        source: DataSource,
        now: datetime,
        *,
        evidence: tuple[ConditionEvidence, ...] = (),
        as_of: datetime | None = None,
        history_limits: HistoryLimits | None = None,
        retained_inputs: Callable[[set[tuple[str, str]], datetime], set[tuple[str, str]]]
        | None = None,
    ) -> None:
        cutoff = (
            now
            if assessment.report.assessment_mode == AssessmentMode.RETROSPECTIVE
            else min(as_of or now, now)
        )
        assessment.report = assessment.report.model_copy(
            update={
                "as_of": cutoff,
                "assessment_id": _digest(
                    assessment.report.assessment_id, result.response.response_id
                ),
            }
        )
        invalid = 0
        valid_rows = []
        response = result.response
        tol = self.settings.timestamp_tolerance
        snapshot = result.snapshot if isinstance(result, SnapshotResult) else None
        seen = set()
        for row in result.observations:
            row_id = None
            try:
                # Frozen copies from adapters still cross the typed ingestion boundary.
                checked = type(row).model_validate(dict(row))
                row_id = _identity(result, checked)
                _check_precision(checked)
                observed = _observation_time(checked)
                if row_id in seen:
                    assessment.finding(
                        QualityRule.STRUCTURE,
                        QualityDimension.STRUCTURE,
                        QualityCode.DUPLICATE_RECORD,
                        _ERROR,
                        row_id=row_id,
                    )
                    invalid += 1
                    continue
                seen.add(row_id)
                if observed is not None and observed > response.received_at + tol:
                    assessment.finding(
                        QualityRule.TIME,
                        QualityDimension.TIME,
                        QualityCode.INVALID_TIME,
                        _ERROR,
                        row_id=row_id,
                        at=observed,
                    )
                    invalid += 1
                    continue
                valid_rows.append((row_id, checked))
            except StoragePrecisionError:
                assessment.finding(
                    QualityRule.PRECISION,
                    QualityDimension.STRUCTURE,
                    QualityCode.INVALID_PRECISION,
                    _ERROR,
                    row_id=row_id,
                )
                invalid += 1
            except ValidationError:
                assessment.finding(
                    QualityRule.STRUCTURE,
                    QualityDimension.STRUCTURE,
                    QualityCode.INVALID_STRUCTURE,
                    _ERROR,
                )
                invalid += 1
        invalid_delivery = response.received_at > now + tol or (
            snapshot is not None
            and snapshot.observed_at is not None
            and snapshot.observed_at > response.received_at + tol
        )
        if invalid_delivery:
            assessment.finding(
                QualityRule.TIME, QualityDimension.TIME, QualityCode.INVALID_TIME, _ERROR
            )
        if response.records_rejected:
            assessment.finding(
                QualityRule.STRUCTURE,
                QualityDimension.STRUCTURE,
                QualityCode.SOURCE_REJECTED_ROWS,
                _WARNING,
                count=response.records_rejected,
            )
        for severity, count in Counter(issue.severity for issue in result.quality_issues).items():
            assessment.finding(
                QualityRule.SOURCE,
                QualityDimension.STRUCTURE,
                QualityCode.SOURCE_QUALITY_ISSUES,
                severity,
                count=count,
            )
        rows = len(result.observations)
        if invalid or invalid_delivery:
            rejected = rows if invalid_delivery else invalid
            assessment.report = assessment.report.model_copy(
                update={
                    "decision": QualityDecision.REJECTED,
                    "evaluated": rows,
                    "accepted": 0,
                    "accepted_with_warnings": 0,
                    "rejected": rejected + (response.records_rejected or 0),
                    "not_assessed": rows - rejected,
                }
            )
            return

        self._order(assessment, result, valid_rows, cutoff)
        enabled = (
            self.settings.enabled_rules
            if assessment.report.data_type in self.settings.observation_types
            else ()
        )
        if isinstance(result, MarketBarResult) and any(
            row.price_semantics is None for _, row in valid_rows
        ):
            assessment.finding(
                QualityRule.STRUCTURE,
                QualityDimension.SEMANTICS,
                QualityCode.UNKNOWN_PRICE_SEMANTICS,
                _INFO,
            )
        if QualityRule.CONSISTENCY in enabled:
            self._consistency(assessment, valid_rows)
        if QualityRule.COVERAGE in enabled:
            self._coverage(assessment, result, request, valid_rows, now, history_limits)
        if QualityRule.FRESHNESS in enabled:
            self._freshness(assessment, result, request, source, now)
        if QualityRule.MOVEMENT in enabled:
            self._movement(assessment, result, valid_rows, now, evidence, cutoff, retained_inputs)
        warnings = len(assessment.warnings)
        decision = QualityDecision.ACCEPTED
        if any(severity != _INFO for severity in assessment.by_severity):
            decision = QualityDecision.ACCEPTED_WITH_WARNINGS
        assessment.report = assessment.report.model_copy(
            update={
                "evaluated": rows,
                "accepted": rows - warnings,
                "accepted_with_warnings": warnings,
                "rejected": response.records_rejected,
                "not_assessed": 0,
                "decision": decision,
            }
        )

    def assess_stored_bar(self, bar: MarketBar, now: datetime) -> QualityReport:
        """Assess an already received bar, including legacy rows with unknown semantics."""
        assessment = self.begin(
            _digest(bar.provenance.response_id, bar.open_time, bar.revision),
            bar.source_id,
            bar.market_segment_id,
            MarketDataType.MARKET_BAR,
            "READ",
            now,
            AssessmentMode.RETROSPECTIVE,
        )
        accessible = bar.available_at <= now and (bar.expires_at is None or bar.expires_at > now)
        if not accessible:
            assessment.report = assessment.report.model_copy(
                update={
                    "evaluated": 0,
                    "accepted": 0,
                    "accepted_with_warnings": 0,
                    "not_assessed": 1,
                    "as_of": now,
                }
            )
            return assessment.finish(now)
        key = _digest(bar.source_id, bar.instrument_id, bar.open_time, bar.series_dimensions)
        code = None
        try:
            MarketBar.model_validate(dict(bar))
            _check_precision(bar)
        except ValidationError:
            code = QualityCode.INVALID_STRUCTURE
        except StoragePrecisionError:
            code = QualityCode.INVALID_PRECISION
        if code is not None:
            assessment.finding(
                QualityRule.STRUCTURE,
                QualityDimension.STRUCTURE,
                code,
                _ERROR,
                row_id=key,
                revision=bar.revision,
                at=bar.open_time,
            )
        elif bar.price_semantics is None:
            assessment.finding(
                QualityRule.STRUCTURE,
                QualityDimension.SEMANTICS,
                QualityCode.UNKNOWN_PRICE_SEMANTICS,
                _INFO,
                row_id=key,
                revision=bar.revision,
                at=bar.open_time,
            )
        assessment.report = assessment.report.model_copy(
            update={
                "evaluated": 1,
                "accepted": int(code is None),
                "accepted_with_warnings": 0,
                "rejected": int(code is not None),
                "not_assessed": 0,
                "as_of": now,
                "completeness": bar.completeness,
                "decision": QualityDecision.REJECTED if code else QualityDecision.ACCEPTED,
            }
        )
        return assessment.finish(now)

    def _order(
        self,
        assessment: Assessment,
        result: MarketResult,
        rows: list[tuple[str, Observation]],
        cutoff: datetime,
    ) -> None:
        received = result.response.received_at
        if received > cutoff:
            return
        stream = (
            assessment.report.collection_mode,
            result.market.source_id,
            result.market.source_market_mapping_id,
            assessment.report.data_type,
        )
        if isinstance(result, SnapshotResult):
            if result.snapshot is None:
                return
            stream += (result.snapshot.stream_key,)
            latest_at = result.snapshot.observed_at
        elif rows:
            row = rows[0][1]
            if isinstance(row, MarketBar):
                stream += (row.instrument_id, row.timeframe, row.series_dimensions)
            elif isinstance(row, HistoricalPriceObservation):
                stream += (row.instrument.source_instrument_mapping_id, row.resolution)
            latest_at = max(
                (observed for _, item in rows if (observed := _observation_time(item)) is not None),
                default=None,
            )
        else:
            return
        if latest_at is None:
            return
        previous = self._latest_stream.get(stream)
        if (
            previous is not None
            and previous[1] <= cutoff
            and (latest_at < previous[0] or received < previous[1])
        ):
            assessment.finding(
                QualityRule.TIME, QualityDimension.TIME, QualityCode.OUT_OF_ORDER, _INFO
            )
        assessment.stream_stamp = stream, latest_at, received

    def _consistency(self, assessment: Assessment, rows: list[tuple[str, Observation]]) -> None:
        if not self.settings.compare_offer_minimum_and_median:
            return
        for row_id, row in rows:
            if (
                isinstance(row, MarketOfferSnapshot)
                and row.minimum_offer_price is not None
                and row.median_offer_price is not None
                and row.minimum_offer_price > row.median_offer_price
            ):
                assessment.finding(
                    QualityRule.CONSISTENCY,
                    QualityDimension.SEMANTICS,
                    QualityCode.PRICE_METRICS_INCONSISTENT,
                    _WARNING,
                    row_id=row_id,
                    at=row.observed_at,
                    revision=_revision(row),
                )

    def _closed(self, at: datetime) -> bool:
        return any(window.start <= at < window.end for window in self.settings.closed_sessions)

    def _coverage(
        self,
        assessment: Assessment,
        result: MarketResult,
        request: MarketRequest,
        rows: list[tuple[str, Observation]],
        now: datetime,
        limits: HistoryLimits | None,
    ) -> None:
        if isinstance(result, HistoryResult):
            completeness = result.completeness
        elif isinstance(result, SnapshotResult):
            completeness = result.snapshot.completeness if result.snapshot else Completeness.UNKNOWN
        else:
            states = {row.completeness for _, row in rows}
            completeness = (
                Completeness.PARTIAL
                if Completeness.PARTIAL in states
                else Completeness.COMPLETE
                if states == {Completeness.COMPLETE}
                else Completeness.UNKNOWN
            )
        if completeness == Completeness.PARTIAL:
            assessment.finding(
                QualityRule.COVERAGE,
                QualityDimension.COVERAGE,
                QualityCode.PARTIAL_COVERAGE,
                _WARNING,
            )
        elif completeness == Completeness.UNKNOWN:
            assessment.finding(
                QualityRule.COVERAGE, QualityDimension.COVERAGE, QualityCode.UNKNOWN_COVERAGE, _INFO
            )
        missing_rows = sum(
            isinstance(row, (MarketOfferSnapshot, HistoricalPriceObservation))
            and row.observation_state == ObservationState.MISSING
            for _, row in rows
        )
        if missing_rows:
            assessment.finding(
                QualityRule.COVERAGE,
                QualityDimension.COVERAGE,
                QualityCode.MISSING_OBSERVATION,
                _INFO,
                count=missing_rows,
            )
        if (
            isinstance(result, SnapshotResult)
            and result.snapshot
            and self.settings.required_instruments
        ):
            present = {row.instrument_id for _, row in rows if isinstance(row, MarketOfferSnapshot)}
            absent = len(self.settings.required_instruments - present)
            if absent:
                assessment.finding(
                    QualityRule.COVERAGE,
                    QualityDimension.COVERAGE,
                    QualityCode.MISSING_REQUIRED_INSTRUMENT,
                    _WARNING,
                    count=absent,
                )
        missing = expected = outside = None
        if isinstance(request, HistoryRequest):
            bounds = (request.period_start, request.period_end, BAR_PERIODS[request.resolution])
        elif isinstance(request, MarketBarRequest) and request.start and request.end:
            bounds = (request.start, request.end, BAR_PERIODS[request.timeframe])
        else:
            bounds = None
        if bounds and request.cursor is None and not result.next_cursor:
            start, end, step = bounds
            count = (end - start) // step
            if count <= self.settings.max_expected_slots:
                present = {
                    _observation_time(row)
                    for _, row in rows
                    if not isinstance(row, HistoricalPriceObservation)
                    or row.observation_state != ObservationState.MISSING
                }
                empty = [start + step * i for i in range(count) if start + step * i not in present]
                current_slot = now - (now - _UTC_GRID) % step
                first_slot = (
                    current_slot - (limits.recent_intervals - 1) * step
                    if limits and limits.recent_intervals is not None
                    else start
                )
                outside = sum(at < first_slot or at > current_slot for at in empty)
                in_window = [at for at in empty if first_slot <= at <= current_slot]
                expected = sum(
                    self._closed(at)
                    or (limits is not None and at.weekday() in limits.closed_weekdays)
                    for at in in_window
                )
                missing = len(in_window) - expected
                if outside:
                    assessment.finding(
                        QualityRule.COVERAGE,
                        QualityDimension.COVERAGE,
                        QualityCode.OUTSIDE_SOURCE_WINDOW,
                        _INFO,
                        count=outside,
                    )
                if missing:
                    assessment.finding(
                        QualityRule.COVERAGE,
                        QualityDimension.COVERAGE,
                        QualityCode.MISSING_INTERVAL,
                        _WARNING,
                        count=missing,
                    )
                if expected:
                    assessment.finding(
                        QualityRule.COVERAGE,
                        QualityDimension.COVERAGE,
                        QualityCode.EXPECTED_GAP,
                        _INFO,
                        count=expected,
                    )
            else:
                assessment.finding(
                    QualityRule.COVERAGE, QualityDimension.COVERAGE, QualityCode.DETAIL_LIMIT, _INFO
                )
        assessment.report = assessment.report.model_copy(
            update={
                "completeness": completeness,
                "missing_intervals": missing,
                "expected_gaps": expected,
                "outside_source_intervals": outside,
            }
        )

    def _freshness(
        self,
        assessment: Assessment,
        result: MarketResult,
        request: MarketRequest,
        source: DataSource,
        now: datetime,
    ) -> None:
        if isinstance(result, SnapshotResult):
            snapshot = result.snapshot
            observed = snapshot.observed_at if snapshot else None
            published = snapshot.published_at if snapshot else None
        elif isinstance(request, MarketBarRequest) and request.start is None:
            bars = result.observations
            observed = max((min(row.close_time, row.received_at) for row in bars), default=None)
            published = None
        else:
            observed = published = None
        state = classify_freshness(
            self.settings, now=now, observed=observed, cadence=source.update_frequency
        )
        stale = None
        if state != Freshness.UNKNOWN:
            stale = (
                (len(result.observations) if isinstance(result, SnapshotResult) else 1)
                if state == Freshness.STALE
                else 0
            )
            if state == Freshness.STALE:
                assessment.finding(
                    QualityRule.FRESHNESS, QualityDimension.FRESHNESS, QualityCode.STALE, _WARNING
                )
        if published is not None and observed is not None:
            for delta, threshold, code in (
                (
                    published - observed,
                    self.settings.max_publication_delay,
                    QualityCode.PUBLICATION_DELAY,
                ),
                (
                    result.response.received_at - published,
                    self.settings.max_delivery_delay,
                    QualityCode.DELIVERY_DELAY,
                ),
            ):
                if threshold is not None and delta > threshold:
                    assessment.finding(
                        QualityRule.FRESHNESS, QualityDimension.FRESHNESS, code, _WARNING
                    )
        assessment.report = assessment.report.model_copy(
            update={
                "freshness": state,
                "stale_observations": stale,
            }
        )

    def _movement(
        self,
        assessment: Assessment,
        result: MarketResult,
        rows: list[tuple[str, Observation]],
        now: datetime,
        evidence: tuple[ConditionEvidence, ...],
        cutoff: datetime,
        retained_inputs: Callable[[set[tuple[str, str]], datetime], set[tuple[str, str]]] | None,
    ) -> None:
        policy = result.usage_policy
        rules = (StoragePermission.STATISTICAL, StoragePermission.NORMALIZED)
        timing = {
            "received_at": result.response.received_at,
            "retention_started_at": result.provenance.retention_started_at,
            "now": now,
            "evidence": evidence,
        }
        try:
            expiry = authorize(policy, rules, **timing)
            annotation_allowed = True
            try:
                authorize(policy, (StoragePermission.DERIVED,), **timing)
            except StoragePolicyError:
                annotation_allowed = False
        except StoragePolicyError:
            return
        allowed = None
        if retained_inputs is not None:
            current_mode = assessment.report.collection_mode
            histories = [
                values for series, values in self._history.items() if series[0] == current_mode
            ]
            references = {
                (point.source, point.response)
                for history in histories
                for point in history.values()
            }
            allowed = retained_inputs(references, now) if references else set()
            for history in histories:
                for date, point in tuple(history.items()):
                    if (point.source, point.response) not in allowed:
                        del history[date]
        scratch: dict[tuple, dict[datetime, Sample]] = {}
        insufficient = 0
        for row_id, row in sorted(rows, key=lambda pair: _observation_time(pair[1]) or now):
            observed = _observation_time(row)
            if observed is None or observed > cutoff or result.response.received_at > cutoff:
                continue
            available = result.response.received_at
            row_expiry = expiry
            if isinstance(row, MarketBar):
                if not row.is_closed or row.price_semantics is None:
                    continue
                if row.inputs:
                    try:
                        row_expiry = earliest(
                            expiry, authorize_derivation((row,), policy, rules, **timing)
                        )
                    except StoragePolicyError:
                        continue
                signature = (
                    row.instrument_id,
                    row.timeframe,
                    row.series_dimensions,
                    row.aggregation_version,
                    "close",
                )
                value = row.close
                available = max(available, row.available_at)
            elif isinstance(row, HistoricalPriceObservation):
                if (
                    row.observation_state != ObservationState.OBSERVED
                    or row.period_status == PeriodStatus.OPEN
                ):
                    continue
                key = (
                    next(iter(row.price_metrics))
                    if row.data_type == MarketDataType.REFERENCE_HISTORY
                    else "minimum_offer_price"
                )
                signature = (
                    row.instrument.source_instrument_mapping_id,
                    row.resolution,
                    row.currency,
                    row.aggregation_method.get(key),
                    key,
                )
                value = row.price_metrics.get(key)
                available = max(available, row.available_at or available)
            else:
                if row.observation_state != ObservationState.OBSERVED:
                    continue
                signature = (
                    row.source_instrument_mapping_id,
                    row.currency,
                    row.price_basis,
                    "minimum_offer_price",
                )
                value = row.minimum_offer_price
            if value is None or value <= 0 or available > cutoff:
                continue
            series = (
                assessment.report.collection_mode,
                result.market.source_id,
                result.market.source_market_mapping_id,
                policy.usage_policy_id,
                policy.policy_version,
                *signature,
            )
            sample = Sample(
                series,
                row_id,
                observed,
                available,
                value,
                result.market.source_id,
                result.response.response_id,
                row_expiry,
                annotation_allowed,
            )
            if series not in scratch:
                if len(scratch) >= self.settings.max_series:
                    insufficient += 1
                    continue
                scratch[series] = self._history.get(series, {}).copy()
            history = scratch[series]
            usable = [
                point
                for date, point in sorted(history.items())
                if point.available <= cutoff
                and (point.expiry is None or point.expiry > now)
                and date != observed
                and (
                    allowed is None
                    or point.response == result.response.response_id
                    or (point.source, point.response) in allowed
                )
            ]
            prior = [point for point in usable if point.observed < observed]
            if len(prior) <= self.settings.minimum_returns:
                insufficient += 1
            else:
                returns = [abs(b.value / a.value - 1) for a, b in zip(prior, prior[1:])]
                middle = median(returns)
                mad = median(abs(move - middle) for move in returns)
                limit = max(
                    self.settings.warning_relative_change,
                    middle + self.settings.mad_multiplier * mad,
                )
                if abs(value / prior[-1].value - 1) > limit:
                    assessment.finding(
                        QualityRule.MOVEMENT,
                        QualityDimension.MARKET_BEHAVIOR,
                        QualityCode.STATISTICAL_DEVIATION,
                        _WARNING,
                        row_id=row_id,
                        at=observed,
                        revision=_revision(row),
                    )
                    assessment.dependencies.update(
                        (point.source, point.response) for point in prior
                    )
                    if any(not point.annotation_allowed for point in prior):
                        assessment.annotation_allowed = False
            history[observed] = sample
        assessment.samples = [
            point
            for history in scratch.values()
            for point in sorted(history.values(), key=lambda item: item.observed)[
                -self.settings.history_per_series :
            ]
            if point.response == result.response.response_id
        ]
        if insufficient:
            assessment.finding(
                QualityRule.MOVEMENT,
                QualityDimension.MARKET_BEHAVIOR,
                QualityCode.INSUFFICIENT_HISTORY,
                _INFO,
                count=insufficient,
            )

    def confirm(self, assessment: Assessment) -> None:
        if assessment.stream_stamp:
            stream, observed, received = assessment.stream_stamp
            previous = self._latest_stream.get(stream)
            if previous is None or observed >= previous[0] and received >= previous[1]:
                self._latest_stream[stream] = (observed, received)
                self._latest_stream.move_to_end(stream)
            while len(self._latest_stream) > self.settings.max_series:
                self._latest_stream.popitem(last=False)
        for sample in assessment.samples:
            if sample.expiry is not None:
                continue
            history = self._history.setdefault(sample.series, {})
            old = history.get(sample.observed)
            if old is None or old.available <= sample.available:
                history[sample.observed] = sample
            while len(history) > self.settings.history_per_series:
                del history[min(history)]
            self._history.move_to_end(sample.series)
            while len(self._history) > self.settings.max_series:
                self._history.popitem(last=False)
