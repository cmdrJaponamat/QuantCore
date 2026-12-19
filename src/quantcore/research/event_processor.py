"""Deterministic processing of authorized, normalized event batches."""

from datetime import date, datetime
from pathlib import Path
from typing import Annotated, Literal

from pydantic import Field

from quantcore.core.artifacts import file_sha256
from quantcore.core.models import DataUsagePolicy, DomainModel, Id, Instant
from quantcore.research.event_identity import IdentityDecision, identify, select_revisions
from quantcore.storage.base import StoragePolicyError
from quantcore.storage.policy import StoragePermission, authorize

OPERATIONS = (
    StoragePermission.NORMALIZED,
    StoragePermission.ARCHIVE,
    StoragePermission.DERIVED,
    StoragePermission.EXPORT,
    StoragePermission.STATISTICAL,
)
PROFILE_VERSION = "deterministic-event-v2"
READABLE_PROFILE_VERSIONS = (PROFILE_VERSION, "deterministic-event-v1")


class InstrumentRule(DomainModel):
    instrument: Id
    countries: tuple[Id, ...] = ()
    currencies: tuple[Id, ...] = ()
    organizations: tuple[Id, ...] = ()
    sectors: tuple[Id, ...] = ()
    high_categories: tuple[Id, ...] = ()


class Rules(DomainModel):
    version: Id
    instruments: Annotated[tuple[InstrumentRule, ...], Field(min_length=1, max_length=64)]
    novelty_days: int = Field(ge=1, le=365)
    control_percent: int = Field(ge=1, le=100)


class Selection(DomainModel):
    instrument: Id
    cutoff: Instant
    available_after: Instant
    horizon_end: Instant
    event_from: date | None = None
    category: Id | None = None
    conflict_class: int | None = Field(default=None, ge=1, le=4)
    minimum_sources: int | None = Field(default=None, ge=0)
    level: Literal["HIGH", "POTENTIAL", "LOW", "UNKNOWN"] | None = None
    limit: int = Field(default=1000, ge=1, le=10000)


def check_policy(policy: DataUsagePolicy, received: datetime, now: datetime) -> None:
    if authorize(policy, OPERATIONS, received_at=received, now=now) is not None:
        raise StoragePolicyError("EVENT_PROCESSOR_REQUIRES_MANAGED_RETENTION")


def build_event_profiles(
    db,
    novelty_days: int,
    cutoff: datetime,
    policies: dict,
    now: datetime,
    *,
    window: tuple[date, date] | None = None,
    decisions: tuple[IdentityDecision, ...] = (),
) -> None:
    """Use versioned action identity for archive windows and preserve legacy replay."""
    if cutoff.utcoffset() is None or cutoff > now:
        raise ValueError("EVENT_INVALID_CUTOFF")
    for policy_id, latest in db.execute(
        "SELECT policy_id, max(received_at) FROM event_deliveries GROUP BY 1"
    ).fetchall():
        if policy_id not in policies or latest is None:
            raise StoragePolicyError("EVENT_UNTRUSTED_POLICY")
        check_policy(policies[policy_id], latest, now)
    if db.execute("""
        SELECT count(*) FROM event_deliveries WHERE source_identity IS NULL OR source_fingerprint
          IS NULL OR event_day IS NULL OR received_at IS NULL OR available_at IS NULL
          OR received_at > available_at OR published_at > available_at
          OR (pit_eligible AND published_at IS NULL)
    """).fetchone()[0]:
        raise ValueError("EVENT_INVALID_PROVENANCE")
    columns = {row[0] for row in db.execute("DESCRIBE event_deliveries").fetchall()}
    actor_direction = "actor_direction" if "actor_direction" in columns else "NULL::VARCHAR"
    if window:
        select_revisions(db, cutoff, *window)
    else:
        db.execute(
            """
            CREATE TEMP TABLE current_records AS
            SELECT * FROM event_deliveries WHERE available_at<=?
            QUALIFY row_number() OVER (PARTITION BY source_identity ORDER BY
                available_at DESC, received_at DESC, source_fingerprint DESC)=1
        """,
            [cutoff],
        )
    db.execute(
        f"""
        CREATE TEMP TABLE {"legacy_members" if window else "event_members"} AS
        SELECT *, sha256(to_json(struct_pack(
            day := event_day, feed := cohort, class := category,
            subcategory := subcategory, assertion := assertion,
            countries := countries, currencies := currencies, organizations := organizations,
            sectors := sectors, instruments := instruments,
            actor_direction := {actor_direction},
            fallback := CASE WHEN len(countries)+len(currencies)+len(organizations)
              +len(sectors)+len(instruments)=0 THEN source_identity END
        ))) AS {"legacy_event_id" if window else "event_id"} FROM current_records
    """
    )
    if window:
        identify(db, decisions, cutoff)
        db.execute("DROP TABLE legacy_members")
    db.execute("DROP TABLE current_records")
    db.execute(
        f"""
        CREATE TEMP TABLE grouped_profiles AS
            SELECT event_id, event_day, category,
              CASE WHEN count(DISTINCT subcategory)=1 THEN min(subcategory) END subcategory,
              assertion, countries, currencies,
              organizations, sectors, instruments, cohort,
              min(available_at) first_available_at,
              max({"membership_at" if window else "available_at"}) available_at,
              max(published_at) FILTER (WHERE published_at IS NOT NULL) latest_known_publication,
              bool_and(pit_eligible) pit_eligible, count(*) reports,
              avg(tone) tone, max(conflict_class) conflict_class,
              max(severity_proxy) severity_proxy, max(physical_scale) physical_scale,
              max(reported_sources) reported_sources_ceiling,
              max(mention_count) mentions_ceiling,
              CASE WHEN count(DISTINCT surprise)=1 THEN max(surprise) END surprise
            FROM event_members GROUP BY ALL
    """
    )
    if window:
        # A partial batch cannot establish novelty. Keep these legacy columns explicitly null.
        db.execute("""
            CREATE TEMP TABLE event_profiles AS
            SELECT *,NULL::BIGINT earlier_groups,NULL::BOOLEAN novel_within_batch
            FROM grouped_profiles
        """)
    else:
        db.execute(
            """
        CREATE TEMP TABLE event_profiles AS
        WITH history AS (
            SELECT *, count(*) OVER (
              PARTITION BY category, subcategory, assertion, countries, currencies,
              organizations, sectors, instruments, cohort
              ORDER BY available_at RANGE BETWEEN to_days(?) PRECEDING
                AND INTERVAL '1 microsecond' PRECEDING
            ) AS earlier_groups
            FROM grouped_profiles
        )
        SELECT *, CASE WHEN len(countries)+len(currencies)+len(organizations)
          +len(sectors)+len(instruments)>0 THEN earlier_groups=0 END AS novel_within_batch
        FROM history
        """,
            [novelty_days],
        )
    db.execute("DROP TABLE grouped_profiles")


def build_profiles(db, rules: Rules, cutoff: datetime, policies: dict, now: datetime) -> None:
    """Reproduce the legacy instrument-specific snapshot."""
    build_event_profiles(db, rules.novelty_days, cutoff, policies, now)
    db.execute("""
        CREATE TEMP TABLE rules(instrument VARCHAR PRIMARY KEY, countries VARCHAR[],
          currencies VARCHAR[], organizations VARCHAR[], sectors VARCHAR[],
          high_categories VARCHAR[])
    """)
    db.executemany(
        "INSERT INTO rules VALUES (?,?,?,?,?,?)",
        [
            (r.instrument, r.countries, r.currencies, r.organizations, r.sectors, r.high_categories)
            for r in rules.instruments
        ],
    )
    db.execute(
        """
        CREATE TEMP TABLE event_relevance AS
        WITH reasons AS (
            SELECT event_id, event_day, available_at, rule.instrument,
              CASE
                WHEN list_contains(p.instruments, rule.instrument) THEN 'EXPLICIT_INSTRUMENT'
                WHEN list_has_any(p.currencies, rule.currencies)
                  AND list_contains(rule.high_categories,p.category) THEN 'CURRENCY_CATEGORY'
                WHEN list_has_any(p.organizations,rule.organizations) THEN 'ORGANIZATION'
                WHEN list_has_any(p.countries,rule.countries) THEN 'COUNTRY'
                WHEN list_has_any(p.currencies,rule.currencies) THEN 'CURRENCY'
                WHEN list_has_any(p.sectors,rule.sectors) THEN 'SECTOR'
                WHEN len(p.countries)+len(p.currencies)+len(p.organizations)
                  +len(p.sectors)+len(p.instruments)=0 THEN 'MISSING_LINK_EVIDENCE'
                ELSE 'NO_RULE_MATCH'
              END AS reason FROM event_profiles p CROSS JOIN rules rule
        )
        SELECT *, CASE
              WHEN reason IN ('EXPLICIT_INSTRUMENT','CURRENCY_CATEGORY') THEN 'HIGH'
              WHEN reason IN ('ORGANIZATION','COUNTRY','CURRENCY','SECTOR') THEN 'POTENTIAL'
              WHEN reason='NO_RULE_MATCH' THEN 'LOW' ELSE 'UNKNOWN' END AS level,
              ('0x' || left(sha256(to_json(row(instrument,event_id,?))),8))::UBIGINT % 100 < ?
                AS control_draw, ?::VARCHAR AS rule_version
        FROM reasons
    """,
        [rules.version, rules.control_percent, rules.version],
    )


def query_research(
    db, directory: Path, manifest: dict, selection: Selection, policies, *, pit=True
):
    """Read selected evidence. Retrospective access must be explicitly requested."""
    from datetime import UTC

    if not selection.available_after < selection.cutoff < selection.horizon_end:
        raise ValueError("EVENT_INVALID_QUERY_WINDOW")
    if selection.cutoff != datetime.fromisoformat(manifest["snapshot_at"]):
        raise ValueError("EVENT_QUERY_REQUIRES_EARLIER_SNAPSHOT")
    files = ("event_profiles", "event_relevance")
    if manifest.get("version") not in READABLE_PROFILE_VERSIONS or not manifest.get("policies"):
        raise ValueError("EVENT_INVALID_MANIFEST")
    paths = [directory / f"{name}.parquet" for name in files]
    if any(file_sha256(p) != manifest["artifacts"][p.name] for p in paths):
        raise ValueError("EVENT_ARTIFACT_INTEGRITY")
    for key in manifest["policies"]:
        if key not in policies:
            raise StoragePolicyError("EVENT_UNTRUSTED_POLICY")
        now = datetime.now(UTC)
        check_policy(policies[key], now, now)
    return db.execute(
        """
        SELECT p.*, r.instrument, r.level, r.reason, r.rule_version, ?::TIMESTAMPTZ AS horizon_end
        FROM read_parquet(?) p JOIN read_parquet(?) r USING(event_id)
        WHERE r.instrument=? AND r.available_at > ? AND r.available_at <= ?
          AND r.event_day <= (?::TIMESTAMPTZ AT TIME ZONE 'UTC')::DATE
          AND (? IS NULL OR r.event_day >= ?)
          AND (NOT ? OR p.pit_eligible)
          AND (? IS NULL OR p.category=?)
          AND (? IS NULL OR p.conflict_class=?)
          AND (? IS NULL OR p.reported_sources_ceiling>=?)
          AND (? IS NULL OR r.level=?)
          AND (r.level IN ('HIGH','POTENTIAL') OR r.control_draw)
        ORDER BY r.available_at DESC, p.event_id LIMIT ?
    """,
        [
            selection.horizon_end,
            *map(str, paths),
            selection.instrument,
            selection.available_after,
            selection.cutoff,
            selection.horizon_end,
            selection.event_from,
            selection.event_from,
            pit,
            selection.category,
            selection.category,
            selection.conflict_class,
            selection.conflict_class,
            selection.minimum_sources,
            selection.minimum_sources,
            selection.level,
            selection.level,
            selection.limit,
        ],
    )
