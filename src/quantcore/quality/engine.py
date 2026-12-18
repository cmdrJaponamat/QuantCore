"""Shared assessment of normalized snapshots, historical offers and bars."""

from collections import Counter, OrderedDict
from collections.abc import Callable
from datetime import datetime, timedelta
from statistics import median

from pydantic import ValidationError

from quantcore.adapters.base import (
    HistoricalPriceObservation,
    HistoryLimits,
    MarketBarResult,
    SnapshotResult,
)
from quantcore.core.bars import MarketBar
from quantcore.core.enums import (
    MarketDataType,
    ObservationState,
    PeriodStatus,
    QualitySeverity,
)
from quantcore.core.models import DataSource, MarketOfferSnapshot
from quantcore.quality.assessment import (
    Assessment,
    MarketRequest,
    MarketResult,
    Observation,
    Sample,
    assessment_digest,
    observation_time,
)
from quantcore.quality.coverage import assess_coverage, assess_freshness
from quantcore.quality.models import (
    AssessmentMode,
    QualityCode,
    QualityDecision,
    QualityDimension,
    QualityReport,
    QualityRule,
    QualitySettings,
)
from quantcore.storage.base import StoragePolicyError, StoragePrecisionError
from quantcore.storage.policy import (
    ConditionEvidence,
    StoragePermission,
    authorize,
    authorize_derivation,
    earliest,
)
from quantcore.storage.schema import DECIMAL_COLUMNS, encode_decimal

_ERROR = QualitySeverity.ERROR
_WARNING = QualitySeverity.WARNING
_INFO = QualitySeverity.INFO
_PRICE_FIELDS = ("open", "high", "low", "close")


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
    return assessment_digest(
        result.market.source_id,
        result.market.source_market_mapping_id,
        observation_time(row),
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
        self.fingerprint = assessment_digest(profile)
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
                assessment_id=assessment_digest(run_id, source, started, self.fingerprint, mode),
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
                "assessment_id": assessment_digest(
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
                observed = observation_time(checked)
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
            assess_coverage(
                self.settings, assessment, result, request, valid_rows, now, history_limits
            )
        if QualityRule.FRESHNESS in enabled:
            assess_freshness(self.settings, assessment, result, request, source, now)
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
            assessment_digest(bar.provenance.response_id, bar.open_time, bar.revision),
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
        key = assessment_digest(
            bar.source_id, bar.instrument_id, bar.open_time, bar.series_dimensions
        )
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
                (observed for _, item in rows if (observed := observation_time(item)) is not None),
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
        for row_id, row in sorted(rows, key=lambda pair: observation_time(pair[1]) or now):
            observed = observation_time(row)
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
