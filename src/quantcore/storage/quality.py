"""Persist annotations independently of immutable market observations."""

from datetime import datetime

from duckdb import DuckDBPyConnection

from quantcore.adapters.base import HistoryResult, MarketBarResult, SnapshotResult
from quantcore.quality.engine import Assessment
from quantcore.quality.models import AnnotationStatus, QualityReport
from quantcore.storage.base import SaveResult, StoragePolicyError
from quantcore.storage.policy import (
    ConditionEvidence,
    StoragePermission,
    authorize,
    authorize_derivation,
    earliest,
)
from quantcore.storage.schema import QUALITY_DDL


def install_quality(db: DuckDBPyConnection) -> None:
    db.execute(QUALITY_DDL)
    db.execute(
        "ALTER TABLE market_bars ADD COLUMN IF NOT EXISTS price_domain VARCHAR DEFAULT 'POSITIVE'"
    )


def save_annotation(
    db: DuckDBPyConnection,
    result: SnapshotResult | HistoryResult | MarketBarResult,
    assessment: Assessment,
    saved: SaveResult,
    now: datetime,
    evidence: tuple[ConditionEvidence, ...],
) -> None:
    source, response_id = result.market.source_id, result.response.response_id
    permissions = (
        StoragePermission.DERIVED,
        StoragePermission.NORMALIZED,
        StoragePermission.ARCHIVE,
    )
    try:
        if not assessment.annotation_allowed:
            raise StoragePolicyError("Нет права на производную оценку.")
        expiry = authorize(
            result.usage_policy,
            permissions,
            received_at=result.response.received_at,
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
                    received_at=result.response.received_at,
                    retention_started_at=result.provenance.retention_started_at,
                    now=now,
                    evidence=evidence,
                ),
            )
    except StoragePolicyError:
        assessment.report = assessment.report.model_copy(
            update={
                "annotation_status": AnnotationStatus.POLICY_BLOCKED,
            }
        )
        return

    if assessment.dependencies:
        keys = [["response", src, receipt] for src, receipt in assessment.dependencies]
        known_expiry = db.execute(
            """
            SELECT min(expires_at) FROM effective_retention_deadlines
            WHERE retention_key IN (
                SELECT retention_key(parts) FROM unnest(?::VARCHAR[][]) t(parts)
            )
        """,
            [keys],
        ).fetchone()[0]
        expiry = earliest(expiry, known_expiry)
        if expiry is not None and expiry <= now:
            assessment.report = assessment.report.model_copy(
                update={"annotation_status": AnnotationStatus.POLICY_BLOCKED}
            )
            return

    revisions = {}
    if isinstance(result, MarketBarResult):
        revisions = dict(
            db.execute(
                """
            SELECT b.open_time, b.revision FROM bar_deliveries d
            JOIN market_bars b USING (bar_id, revision)
            WHERE d.source_id = ? AND d.response_id = ?
        """,
                [source, response_id],
            ).fetchall()
        )
    elif isinstance(result, HistoryResult):
        revisions = dict(
            db.execute(
                """
            SELECT h.period_start, h.revision FROM history_deliveries d
            JOIN market_offer_history h USING (history_id, revision)
            WHERE d.source_id = ? AND d.response_id = ?
        """,
                [source, response_id],
            ).fetchall()
        )
    assessment.details = [
        item.model_copy(
            update={
                "observation_revision": (
                    saved.revision
                    if isinstance(result, SnapshotResult)
                    else revisions.get(item.observation_at, item.observation_revision)
                ),
            }
        )
        if item.observation_id is not None
        else item
        for item in assessment.details
    ]
    assessment.report = assessment.report.model_copy(
        update={"annotation_status": AnnotationStatus.STORED}
    )
    report = assessment.finish(now)
    dependencies = sorted(assessment.dependencies | {(source, response_id)})
    db.execute(
        """
        INSERT INTO quality_assessments
        SELECT ?, ?, ?, ?, ?, ?,
               (SELECT list(retention_key(parts)) FROM unnest(?::VARCHAR[][]) t(parts)), ?
        ON CONFLICT DO NOTHING
    """,
        [
            report.assessment_id,
            source,
            response_id,
            report.configuration_fingerprint,
            now,
            expiry,
            [["response", src, response] for src, response in dependencies],
            report.model_dump_json(),
        ],
    )


def read_annotations(
    db: DuckDBPyConnection,
    now: datetime,
    source_id: str | None,
    response_id: str | None,
    as_of: datetime | None,
) -> tuple[QualityReport, ...]:
    rows = db.execute(
        """
        SELECT report_json FROM quality_deadlines
        WHERE assessed_at <= ? AND (expires_at IS NULL OR expires_at > ?)
          AND (? IS NULL OR source_id = ?) AND (? IS NULL OR response_id = ?)
        ORDER BY assessed_at, assessment_id
    """,
        [min(as_of, now) if as_of else now, now, source_id, source_id, response_id, response_id],
    ).fetchall()
    return tuple(QualityReport.model_validate_json(payload) for (payload,) in rows)
