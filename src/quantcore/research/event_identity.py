"""Conservative identity of observed actions, separate from incident interpretation."""

from datetime import date, datetime
from typing import Literal

from pydantic import Field, model_validator

from quantcore.core.models import DomainModel, Id, Instant
from quantcore.research.event_classification import Digest

IDENTITY_VERSION = "gdelt-event-identity-v1"
IDENTITY_TABLES = {
    "event_revisions": "source_identity,available_at,record_version",
    "identity_observations": "record_version,feed,package,row_number",
    "identity_mentions": "record_version,mention_id",
    "identity_documents": "record_version,document_id,document_observation_id",
    "identity_decisions": "record_version,known_at",
}


class IdentityDecision(DomainModel):
    """Complete, version-bound adjudication, including a possible retraction."""

    record_version: Digest
    known_at: Instant
    evidence: Digest
    revision: int = Field(ge=1)
    incident: Id | None = None
    stage: Id | None = None
    relation: Literal["UNKNOWN", "NEW_INCIDENT", "SAME_STAGE", "DEVELOPMENT"] = "UNKNOWN"
    document_id: Digest | None = None
    publication: Literal["UNKNOWN", "REPUBLICATION", "INDEPENDENT"] = "UNKNOWN"
    actor1_id: Id | None = None
    actor2_id: Id | None = None
    reject_anchor: bool = Field(default=False, strict=True)

    @model_validator(mode="after")
    def consistent(self):
        if (
            (self.incident is None) != (self.stage is None)
            or (self.incident is None) != (self.relation == "UNKNOWN")
            or (self.document_id is None) != (self.publication == "UNKNOWN")
            or self.publication != "UNKNOWN"
            and self.incident is None
        ):
            raise ValueError("IDENTITY_INCOMPLETE_DECISION")
        return self


def select_revisions(db, cutoff: datetime, start: date, end: date):
    """Choose current versions before routing by day. Keep simultaneous conflicts apart."""
    db.execute(
        """
        CREATE TEMP TABLE event_revisions AS
        WITH versions AS (
            SELECT DISTINCT source_identity,source_fingerprint,source_package,policy_id,
                   event_day,received_at,available_at,
                   sha256(to_json(row('record-v1',source_identity,source_fingerprint)))
                       AS record_version
            FROM event_deliveries WHERE available_at<=?
        )
        SELECT *, count(*) OVER (PARTITION BY source_identity,available_at)>1 AS conflict,
            max(available_at) OVER (PARTITION BY source_identity)=available_at AS is_current
        FROM versions
    """,
        [cutoff],
    )
    db.execute(
        """
        CREATE TEMP TABLE current_records AS
        SELECT d.*,v.record_version,v.conflict
        FROM event_deliveries d JOIN event_revisions v
          USING(source_identity,source_fingerprint,available_at,received_at,source_package,event_day)
        WHERE v.is_current AND d.event_day BETWEEN ? AND ?
        QUALIFY row_number() OVER (PARTITION BY v.record_version)=1
    """,
        [start, end],
    )


def _review(db, decisions: tuple[IdentityDecision, ...], cutoff: datetime):
    db.execute("""
        CREATE TEMP TABLE identity_decisions(
            record_version VARCHAR,known_at TIMESTAMPTZ,evidence VARCHAR,revision INTEGER,
            incident VARCHAR,stage VARCHAR,relation VARCHAR,document_id VARCHAR,
            publication VARCHAR,actor1_id VARCHAR,actor2_id VARCHAR,reject_anchor BOOLEAN)
    """)
    rows = [tuple(d.model_dump().values()) for d in decisions if d.known_at <= cutoff]
    if rows:
        db.executemany("INSERT INTO identity_decisions VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", rows)
    if db.execute("""
        WITH seq AS (SELECT *, row_number() OVER
            (PARTITION BY record_version ORDER BY known_at) AS expected,
            lag(known_at) OVER (PARTITION BY record_version ORDER BY known_at) AS previous
            FROM identity_decisions)
        SELECT count(*) FROM seq LEFT JOIN event_revisions r USING(record_version)
        WHERE revision!=expected OR previous=known_at OR known_at<r.available_at
    """).fetchone()[0]:
        raise ValueError("IDENTITY_DECISION_SEQUENCE")
    db.execute("""
        DELETE FROM identity_decisions
        WHERE record_version NOT IN (SELECT record_version FROM event_revisions);
        CREATE TEMP VIEW review AS
        SELECT d.* FROM identity_decisions d JOIN current_records USING(record_version)
        QUALIFY row_number() OVER (PARTITION BY d.record_version ORDER BY revision DESC)=1
    """)


def _evidence(db):
    # A v2 ID alone is insufficient. Verify against the exact daily package first.
    db.execute("""
        CREATE TEMP VIEW originals AS
        SELECT r.record_version, r.available_at AS record_available_at, o.*
        FROM observations o JOIN current_records r
          ON o.package=r.source_fingerprint AND o.source_id=r.source_id::VARCHAR
          AND o.day=strftime(r.event_day,'%Y%m%d') AND o.code=r.event_code
        WHERE o.feed IN ('monthly','daily');

        CREATE TEMP TABLE identity_observations AS
        WITH linked AS (
            SELECT * FROM originals
            UNION ALL
            SELECT a.record_version,
                greatest(a.record_available_at,a.received_at::TIMESTAMPTZ), v.*
            FROM originals a JOIN observations v
            ON a.feed='daily' AND v.feed='events' AND v.source_id=a.source_id
              AND a.day=v.day AND a.code=v.code AND a.added=left(v.added,8)
              AND a.actor1_code IS NOT DISTINCT FROM v.actor1_code
              AND a.actor2_code IS NOT DISTINCT FROM v.actor2_code
              AND a.actor1_name IS NOT DISTINCT FROM v.actor1_name
              AND a.actor2_name IS NOT DISTINCT FROM v.actor2_name
        )
        SELECT * EXCLUDE(record_available_at),
            greatest(record_available_at,received_at::TIMESTAMPTZ) AS evidence_at,
            CASE WHEN actor1_name IS NOT NULL OR actor1_known_group IS NOT NULL
              THEN sha256(to_json(row('actor-candidate-v1',actor1_code,actor1_name,
                        actor1_country,actor1_known_group))) END AS actor1_candidate,
            CASE WHEN actor2_name IS NOT NULL OR actor2_known_group IS NOT NULL
              THEN sha256(to_json(row('actor-candidate-v1',actor2_code,actor2_name,
                        actor2_country,actor2_known_group))) END AS actor2_candidate,
            CASE WHEN actor1_name IS NOT NULL AND actor2_name IS NOT NULL
              THEN sha256(to_json(row('episode-candidate-v1',actor1_code,actor1_name,
                        actor2_code,actor2_name,action_geo_feature))) END AS episode_candidate,
            CASE WHEN document IS NOT NULL THEN sha256('document-v1:1:'||document) END document_id
        FROM linked;

        CREATE TEMP TABLE identity_mentions AS
        SELECT o.record_version,o.package AS event_package,p.*,
            sha256('document-v1:'||p.collection||':'||p.document) AS document_id,
            sha256(to_json(row('mention-v1',p.package,p.row_number))) AS mention_id,
            CASE WHEN p.sentence::INT>0 AND p.action_offset::INT>0
                THEN sha256(to_json(row('predicate-candidate-v1',p.collection,p.document,
                     p.mentioned_at,p.sentence,p.action_offset))) END AS predicate_candidate,
            greatest(o.evidence_at,p.received_at::TIMESTAMPTZ) AS evidence_at
        FROM positions p JOIN identity_observations o
          ON o.feed='events' AND o.source_id=p.source_id AND o.added=p.first_at
        QUALIFY count(*) OVER (PARTITION BY p.package,p.row_number)=1
    """)
    if db.execute("""
        SELECT count(*) FROM review r WHERE r.document_id IS NOT NULL
        AND NOT EXISTS (SELECT 1 FROM (
            SELECT record_version,document_id,evidence_at FROM identity_mentions
            UNION ALL SELECT record_version,document_id,evidence_at FROM identity_observations
        ) d WHERE d.record_version=r.record_version AND d.document_id=r.document_id
             AND d.evidence_at<=r.known_at)
    """).fetchone()[0]:
        raise ValueError("IDENTITY_DOCUMENT_UNVERIFIED")


def _anchors(db):
    """A two-sided, local predicate. No transitive closure over documents or actors."""
    db.execute("""
        CREATE TEMP TABLE anchors AS
        WITH sides AS (
            SELECT m.record_version,m.evidence_at,m.mention_id,
                o.day,o.code,m.document_id,m.mentioned_at,m.sentence,m.action_offset,
                o.action_geo_country,o.action_geo_feature,
                to_json(row(m.actor1_offset,o.actor1_code,o.actor1_name,o.actor1_country,
                    o.actor1_known_group,o.actor1_type1,o.actor1_type2,o.actor1_type3)) AS lhs,
                to_json(row(m.actor2_offset,o.actor2_code,o.actor2_name,o.actor2_country,
                    o.actor2_known_group,o.actor2_type1,o.actor2_type2,o.actor2_type3)) AS rhs,
                o.code IN ('040','046','057','060') AS is_symmetric
            FROM identity_mentions m JOIN identity_observations o
              ON m.record_version=o.record_version AND m.event_package=o.package
            JOIN current_records r ON r.record_version=m.record_version
            WHERE NOT r.conflict AND m.collection='1' AND m.confidence::INT>=60
              AND m.sentence::INT>0 AND m.action_offset::INT>0
              AND m.actor1_offset::INT>=0 AND m.actor2_offset::INT>=0
              AND m.actor1_offset<>m.actor2_offset
              AND o.actor1_name IS NOT NULL AND o.actor2_name IS NOT NULL
              AND o.action_geo_feature IS NOT NULL AND o.action_geo_country IS NOT NULL
              AND regexp_full_match(o.code,'[0-9]{3,4}')
        ), keyed AS (
            SELECT record_version,evidence_at,mention_id,
                sha256(to_json(row('action-v1',day,document_id,mentioned_at,sentence,
                    action_offset,action_geo_country,action_geo_feature,
                    CASE WHEN code='043' THEN '042' ELSE code END,
                    CASE WHEN is_symmetric THEN least(lhs,rhs)
                         WHEN code='043' THEN rhs ELSE lhs END,
                    CASE WHEN is_symmetric THEN greatest(lhs,rhs)
                         WHEN code='043' THEN lhs ELSE rhs END
                ))) AS anchor
            FROM sides
        ), pairs AS (
            SELECT *, max(evidence_at) OVER (PARTITION BY anchor) AS ready_at
            FROM keyed
            QUALIFY count(*) OVER (PARTITION BY anchor)=2
                AND count(DISTINCT record_version) OVER (PARTITION BY anchor)=2
        ), unique_pairs AS (
            SELECT *,count(*) OVER (PARTITION BY record_version) AS n FROM pairs
        )
        SELECT u.*, max(r.known_at) OVER (PARTITION BY anchor) AS reviewed_at,
            bool_or(coalesce(r.reject_anchor,false)) OVER (PARTITION BY anchor)
              OR count(DISTINCT row(r.incident,r.stage)) OVER (PARTITION BY anchor)>1 AS rejected
        FROM unique_pairs u LEFT JOIN review r USING(record_version)
        QUALIFY max(n) OVER (PARTITION BY anchor)=1
    """)


def identify(db, decisions: tuple[IdentityDecision, ...], cutoff: datetime):
    _review(db, decisions, cutoff)
    _evidence(db)
    _anchors(db)
    db.execute("""
        CREATE TEMP TABLE event_members AS
        WITH resolved AS (
            SELECT l.* EXCLUDE(actor1_id,actor2_id),
                d.actor1_id,d.actor2_id,d.revision AS decision_revision,
                d.evidence AS decision_evidence,
                d.incident,d.stage,coalesce(d.relation,'UNKNOWN') AS incident_relation,
                d.document_id AS reviewed_document_id,
                coalesce(d.publication,'UNKNOWN') AS publication_relation,
                a.mention_id AS anchor_mention_id,a.anchor AS candidate_action_id,
                coalesce(CASE WHEN NOT a.rejected THEN a.anchor END,
                         sha256('observation-v1:'||l.record_version)) AS event_id,
                greatest(l.available_at,a.ready_at,a.reviewed_at,d.known_at) AS membership_at,
                CASE WHEN l.conflict THEN 'CONFLICT' WHEN a.rejected THEN 'DISPUTED'
                     WHEN a.anchor IS NOT NULL
                     THEN 'SAME_PREDICATE' ELSE 'UNRESOLVED' END AS identity_state
            FROM legacy_members l LEFT JOIN anchors a USING(record_version)
            LEFT JOIN review d USING(record_version)
        )
        SELECT * EXCLUDE(incident,stage),
            sha256('actor-v1:1:'||record_version) AS actor1_observation_id,
            sha256('actor-v1:2:'||record_version) AS actor2_observation_id,
            sha256(coalesce('incident-v1:review:'||incident,
                            'incident-v1:provisional:'||event_id)) AS incident_id,
            sha256(CASE WHEN stage IS NULL THEN 'stage-v1:provisional:'||event_id
                        ELSE to_json(row('stage-v1',incident,stage))::VARCHAR END) AS stage_id,
            sha256(to_json(row('membership-v1',record_version,event_id,
                        decision_revision,decision_evidence,incident,stage,actor1_id,actor2_id,
                        publication_relation,reviewed_document_id,identity_state,
                        epoch_us(membership_at))))
                AS membership_version
        FROM resolved;

        CREATE TEMP TABLE identity_documents AS
        WITH docs AS (
            SELECT record_version,document_id,evidence_at,package,row_number,
              feed AS origin,NULL::VARCHAR AS mention_id FROM identity_observations
              WHERE document_id IS NOT NULL
            UNION ALL
            SELECT record_version,document_id,evidence_at,package,row_number,
              'mentions',mention_id FROM identity_mentions
        )
        SELECT d.*,sha256(to_json(row('document-observation-v1',d.package,d.row_number)))
                 AS document_observation_id,
              min(d.evidence_at) OVER (PARTITION BY d.record_version,d.document_id)
                < d.evidence_at AS previously_observed,
              CASE WHEN d.document_id=m.reviewed_document_id THEN m.publication_relation
                   ELSE 'UNKNOWN' END AS publication_relation,
              CASE WHEN d.document_id=m.reviewed_document_id
                   THEN greatest(d.evidence_at,m.membership_at) ELSE d.evidence_at END AS known_at
        FROM docs d JOIN event_members m USING(record_version)
    """)
