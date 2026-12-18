"""Observation types, identity and bounded assessment details."""

from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
from hashlib import sha256
from json import dumps

from quantcore.adapters.base import (
    HistoricalPriceObservation,
    HistoryRequest,
    HistoryResult,
    MarketBarRequest,
    MarketBarResult,
    SnapshotRequest,
    SnapshotResult,
)
from quantcore.core.bars import MarketBar
from quantcore.core.enums import (
    QualitySeverity,
)
from quantcore.core.models import MarketOfferSnapshot
from quantcore.quality.models import (
    QualityCode,
    QualityDimension,
    QualityFinding,
    QualityReport,
    QualityRule,
)
from quantcore.storage.base import SaveResult

type MarketResult = SnapshotResult | HistoryResult | MarketBarResult
type MarketRequest = SnapshotRequest | HistoryRequest | MarketBarRequest
type Observation = MarketBar | MarketOfferSnapshot | HistoricalPriceObservation

_ERROR = QualitySeverity.ERROR
_WARNING = QualitySeverity.WARNING
_INFO = QualitySeverity.INFO


def assessment_digest(*parts: object) -> str:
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
                    finding_id=assessment_digest(self.report.assessment_id, rule, code, row_id, at),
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


def observation_time(row: Observation) -> datetime | None:
    if isinstance(row, MarketBar):
        return row.open_time
    if isinstance(row, HistoricalPriceObservation):
        return row.period_start
    return row.observed_at
