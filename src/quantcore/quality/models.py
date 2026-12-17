"""Typed quality evidence. Reports contain metadata and counts, never prices."""

from datetime import timedelta
from decimal import Decimal
from enum import StrEnum
from typing import Self

from pydantic import Field, PositiveInt, model_validator

from quantcore.core.enums import Completeness, MarketDataType, QualitySeverity
from quantcore.core.models import Count, DomainModel, Id, Instant, Revision


class QualityDimension(StrEnum):
    STRUCTURE = "STRUCTURE"
    SEMANTICS = "SEMANTICS"
    TIME = "TIME"
    COVERAGE = "COVERAGE"
    FRESHNESS = "FRESHNESS"
    DELIVERY = "DELIVERY"
    MARKET_BEHAVIOR = "MARKET_BEHAVIOR"


class QualityRule(StrEnum):
    STRUCTURE = "STRUCTURE"
    PRECISION = "DECIMAL_PRECISION"
    TIME = "POINT_IN_TIME"
    COVERAGE = "COVERAGE"
    FRESHNESS = "FRESHNESS"
    CONSISTENCY = "OFFER_CONSISTENCY"
    DELIVERY = "DELIVERY"
    SOURCE = "SOURCE"
    MOVEMENT = "ROBUST_RETURN"


class QualityCode(StrEnum):
    INVALID_STRUCTURE = "INVALID_STRUCTURE"
    SCHEMA_MISMATCH = "SCHEMA_MISMATCH"
    INVALID_PRECISION = "INVALID_PRECISION"
    INVALID_TIME = "INVALID_TIME"
    SOURCE_REJECTED_ROWS = "SOURCE_REJECTED_ROWS"
    SOURCE_QUALITY_ISSUES = "SOURCE_QUALITY_ISSUES"
    MISSING_OBSERVATION = "MISSING_OBSERVATION"
    MISSING_REQUIRED_INSTRUMENT = "MISSING_REQUIRED_INSTRUMENT"
    PARTIAL_COVERAGE = "PARTIAL_COVERAGE"
    UNKNOWN_COVERAGE = "UNKNOWN_COVERAGE"
    MISSING_INTERVAL = "MISSING_INTERVAL"
    EXPECTED_GAP = "EXPECTED_GAP"
    OUTSIDE_SOURCE_WINDOW = "OUTSIDE_SOURCE_WINDOW"
    STALE = "STALE"
    DELIVERY_DELAY = "DELIVERY_DELAY"
    PUBLICATION_DELAY = "PUBLICATION_DELAY"
    PRICE_METRICS_INCONSISTENT = "PRICE_METRICS_INCONSISTENT"
    UNKNOWN_PRICE_SEMANTICS = "UNKNOWN_PRICE_SEMANTICS"
    DUPLICATE_DELIVERY = "DUPLICATE_DELIVERY"
    DUPLICATE_RECORD = "DUPLICATE_RECORD"
    VALID_REVISION = "VALID_REVISION"
    IDENTITY_CONFLICT = "IDENTITY_CONFLICT"
    OUT_OF_ORDER = "OUT_OF_ORDER"
    OUT_OF_ORDER_REVISION = "OUT_OF_ORDER_REVISION"
    INSUFFICIENT_HISTORY = "INSUFFICIENT_HISTORY"
    STATISTICAL_DEVIATION = "STATISTICAL_DEVIATION"
    DETAIL_LIMIT = "DETAIL_LIMIT"


class QualityDecision(StrEnum):
    ACCEPTED = "ACCEPTED"
    ACCEPTED_WITH_WARNINGS = "ACCEPTED_WITH_WARNINGS"
    REJECTED = "REJECTED"
    NOT_ASSESSED = "NOT_ASSESSED"


class Freshness(StrEnum):
    FRESH = "FRESH"
    STALE = "STALE"
    NO_UPDATE_EXPECTED = "NO_UPDATE_EXPECTED"
    UNKNOWN = "UNKNOWN"


class AssessmentMode(StrEnum):
    POINT_IN_TIME = "POINT_IN_TIME"
    RETROSPECTIVE = "RETROSPECTIVE"


class AnnotationStatus(StrEnum):
    TRANSIENT = "TRANSIENT"
    STORED = "STORED"
    POLICY_BLOCKED = "POLICY_BLOCKED"


class ClosedSession(DomainModel):
    start: Instant
    end: Instant

    @model_validator(mode="after")
    def check_range(self) -> Self:
        if self.end <= self.start:
            raise ValueError("закрытая сессия требует положительной длительности")
        return self


class QualitySettings(DomainModel):
    version: Id = "1"
    enabled_rules: frozenset[QualityRule] = frozenset(
        {
            QualityRule.COVERAGE,
            QualityRule.FRESHNESS,
            QualityRule.CONSISTENCY,
            QualityRule.MOVEMENT,
        }
    )
    observation_types: frozenset[MarketDataType] = frozenset(
        {
            MarketDataType.OFFER_SNAPSHOT,
            MarketDataType.OFFER_HISTORY,
            MarketDataType.REFERENCE_HISTORY,
            MarketDataType.MARKET_BAR,
        }
    )
    stale_after: timedelta | None = Field(default=None, gt=timedelta(0))
    expected_interval: timedelta | None = Field(default=None, gt=timedelta(0))
    timestamp_tolerance: timedelta = Field(default=timedelta(0), ge=timedelta(0))
    max_publication_delay: timedelta | None = Field(default=None, gt=timedelta(0))
    max_delivery_delay: timedelta | None = Field(default=None, gt=timedelta(0))
    minimum_returns: PositiveInt = 5
    warning_relative_change: Decimal = Field(default=Decimal("0.4"), gt=0, allow_inf_nan=False)
    mad_multiplier: Decimal = Field(default=Decimal("8"), gt=0, allow_inf_nan=False)
    history_per_series: PositiveInt = 32
    max_series: PositiveInt = 256
    max_findings: PositiveInt = 100
    max_expected_slots: PositiveInt = 2048
    required_instruments: frozenset[Id] = frozenset()
    compare_offer_minimum_and_median: bool = False
    closed_sessions: tuple[ClosedSession, ...] = ()
    persist_annotations: bool = True

    @model_validator(mode="after")
    def history_fits(self) -> Self:
        if self.minimum_returns + 1 > self.history_per_series:
            raise ValueError("выборка доходностей не помещается в лимит истории")
        return self


class QualityFinding(DomainModel):
    finding_id: Id
    rule: QualityRule
    rule_version: Id = "1"
    dimension: QualityDimension
    severity: QualitySeverity
    code: QualityCode
    observation_id: Id | None = None
    observation_revision: Revision | None = None
    observation_at: Instant | None = None
    count: Count | None = None


class QualityReport(DomainModel):
    assessment_id: Id
    source_id: Id
    market_segment_id: Id | None
    data_type: MarketDataType
    collection_mode: Id
    assessment_mode: AssessmentMode
    as_of: Instant | None = None
    configuration_version: Id
    configuration_fingerprint: Id
    started_at: Instant
    finished_at: Instant
    duration: timedelta
    decision: QualityDecision
    evaluated: Count | None = None
    accepted: Count | None = None
    accepted_with_warnings: Count | None = None
    rejected: Count | None = None
    not_assessed: Count | None = None
    freshness: Freshness = Freshness.UNKNOWN
    completeness: Completeness = Completeness.UNKNOWN
    missing_intervals: Count | None = None
    expected_gaps: Count | None = None
    outside_source_intervals: Count | None = None
    stale_observations: Count | None = None
    duplicate_deliveries: Count | None = None
    duplicate_records: Count | None = None
    valid_revisions: Count | None = None
    findings: tuple[QualityFinding, ...] = ()
    findings_by_severity: dict[QualitySeverity, Count] = Field(default_factory=dict)
    findings_by_rule: dict[QualityRule, Count] = Field(default_factory=dict)
    omitted_findings: Count = 0
    annotation_status: AnnotationStatus = AnnotationStatus.TRANSIENT
