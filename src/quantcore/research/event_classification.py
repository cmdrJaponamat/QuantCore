"""Hierarchical classification of structured claims on an existing event snapshot."""

from collections.abc import Iterable
from datetime import datetime
from typing import Annotated

from pydantic import Field, StringConstraints, model_validator

from quantcore.core.models import DomainModel, Id, Instant
from quantcore.research.entity_mapping import EntityCatalog

CLASSIFICATION_VERSION = "event-classification-v2"
PROFILE_CONTRACT = "gdelt-event-profile-v1"

type Cameo = Annotated[str, StringConstraints(pattern=r"^[0-9]{2,4}$")]
type Theme = Annotated[str, StringConstraints(pattern=r"^[A-Z0-9_]{1,160}$")]
type Category = Annotated[str, StringConstraints(pattern=r"^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)*$")]
type Digest = Annotated[str, StringConstraints(pattern=r"^[a-f0-9]{64}$")]


class ActorRule(DomainModel):
    id: Id
    code: Cameo
    actor1_kind: Id
    actor2_kind: Id
    distinct_countries: bool = False
    domains: tuple[Category, ...]


class Taxonomy(DomainModel):
    version: Id
    novelty_days: int = Field(default=28, ge=1, le=365)
    domains: tuple[Category, ...]
    cameo: dict[Cameo, tuple[Category, ...]]
    themes: dict[Theme, tuple[Category, ...]]
    actor_rules: tuple[ActorRule, ...] = ()

    @model_validator(mode="after")
    def check_domains(self):
        declared = set(self.domains)
        if len(declared) != len(self.domains) or any(
            "." in key and key.rsplit(".", 1)[0] not in declared for key in declared
        ):
            raise ValueError("EVENT_TAXONOMY_INVALID_HIERARCHY")
        if len({r.id for r in self.actor_rules}) != len(self.actor_rules):
            raise ValueError("EVENT_TAXONOMY_DUPLICATE_RULE")
        for labels in (
            *self.cameo.values(),
            *self.themes.values(),
            *(rule.domains for rule in self.actor_rules),
        ):
            if not labels or len(set(labels)) != len(labels) or not declared.issuperset(labels):
                raise ValueError("EVENT_TAXONOMY_UNKNOWN_DOMAIN")
        return self


class DocumentEvidence(DomainModel):
    """An already reconciled, version-bound Mentions observation and optional GKG record."""

    source_identity: str = Field(min_length=1, max_length=256)
    source_fingerprint: Digest
    document: Digest
    mention_package: Digest
    mention_policy: Id
    mentioned_at: Instant | None = None
    mention_slot_at: Instant | None = None
    mention_received_at: Instant
    confidence: int | None = Field(default=None, ge=0, le=100)
    gkg_package: Digest | None = None
    gkg_policy: Id | None = None
    gkg_received_at: Instant | None = None
    themes: tuple[Theme, ...] = Field(default=(), max_length=1000)

    @model_validator(mode="after")
    def check_times_and_lineage(self):
        gkg = (self.gkg_package, self.gkg_policy, self.gkg_received_at)
        if (
            not (self.mentioned_at or self.mention_slot_at)
            or any(
                t and t > self.mention_received_at
                for t in (self.mentioned_at, self.mention_slot_at)
            )
            or (any(gkg) and not all(gkg))
            or (self.themes and not all(gkg))
        ):
            raise ValueError("EVENT_DOCUMENT_INVALID_LINEAGE")
        return self


def _rows(rules: dict) -> list[tuple[str, str, str]]:
    return sorted(
        (code, leaf, ".".join(leaf.split(".")[:depth]))
        for code, labels in rules.items()
        for leaf in labels
        for depth in range(1, leaf.count(".") + 2)
    )


def build_classifications(
    db,
    taxonomy: Taxonomy,
    cutoff: datetime,
    *,
    catalog: EntityCatalog | None = None,
    documents: Iterable[DocumentEvidence] = (),
) -> None:
    """Materialize claims and one classification per profile, including unknowns."""
    db.execute("""
        CREATE TEMP TABLE domain_rules (
            channel VARCHAR, code VARCHAR, leaf VARCHAR, label VARCHAR
        );
        CREATE TEMP TABLE actor_rules (
            rule_id VARCHAR, code VARCHAR, leaf VARCHAR, label VARCHAR,
            actor1_kind VARCHAR, actor2_kind VARCHAR, distinct_countries BOOLEAN
        );
        CREATE TEMP TABLE currency_rules (
            edge VARCHAR, country VARCHAR, currency VARCHAR, strength VARCHAR,
            valid_from DATE, valid_until DATE, required_topics VARCHAR[]
        );
        CREATE TEMP TABLE document_inputs (
            source_identity VARCHAR, source_fingerprint VARCHAR, document VARCHAR,
            mention_package VARCHAR, mention_policy VARCHAR, mentioned_at TIMESTAMPTZ,
            mention_slot_at TIMESTAMPTZ, mention_received_at TIMESTAMPTZ, confidence INTEGER,
            gkg_package VARCHAR,
            gkg_policy VARCHAR, gkg_received_at TIMESTAMPTZ, themes VARCHAR[]
        );
    """)
    rules = [
        (channel, *row)
        for channel in ("cameo", "themes")
        for row in _rows(getattr(taxonomy, channel))
    ]
    if rules:
        db.executemany("INSERT INTO domain_rules VALUES (?, ?, ?, ?)", rules)
    actor_rules = [
        (rule.id, code, leaf, label, rule.actor1_kind, rule.actor2_kind, rule.distinct_countries)
        for rule in taxonomy.actor_rules
        for code, leaf, label in _rows({rule.code: rule.domains})
    ]
    if actor_rules:
        db.executemany("INSERT INTO actor_rules VALUES (?, ?, ?, ?, ?, ?, ?)", actor_rules)
    if catalog and catalog.released_at <= cutoff:
        edges = [
            (
                e.id,
                e.origin.key,
                e.target.key,
                e.strength,
                e.valid_from,
                e.valid_until,
                list(e.required_topics),
            )
            for e in catalog.edges
            if e.origin.kind == "country" and e.target.kind == "currency" and e.known_at <= cutoff
        ]
        if edges:
            db.executemany("INSERT INTO currency_rules VALUES (?, ?, ?, ?, ?, ?, ?)", edges)
    # The adapter verifies permissions before calling this method. A later GKG
    # version must not mask an already visible Mention.
    rows = [tuple(d.model_dump().values()) for d in documents if d.mention_received_at <= cutoff]
    if rows:
        db.executemany(
            "INSERT INTO document_inputs VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", rows
        )
    db.execute(
        """
        CREATE TEMP TABLE event_documents AS
        SELECT DISTINCT m.event_id, d.* EXCLUDE(gkg_package,gkg_policy,gkg_received_at,themes),
          CASE WHEN d.gkg_received_at <= $1 THEN d.gkg_package END gkg_package,
          CASE WHEN d.gkg_received_at <= $1 THEN d.gkg_policy END gkg_policy,
          CASE WHEN d.gkg_received_at <= $1 THEN d.gkg_received_at END gkg_received_at,
          CASE WHEN d.gkg_received_at <= $1 THEN list_sort(list_distinct(d.themes)) END themes
        FROM document_inputs d JOIN event_members m USING (source_identity,source_fingerprint)
    """,
        [cutoff],
    )
    db.execute("""
        CREATE TEMP TABLE event_classification_claims (
            event_id VARCHAR, source_identity VARCHAR, source_fingerprint VARCHAR,
            axis VARCHAR, label VARCHAR, role VARCHAR, basis VARCHAR, source_field VARCHAR,
            raw_value VARCHAR, rule_id VARCHAR, strength VARCHAR, document VARCHAR,
            leaf VARCHAR, gkg_package VARCHAR
        );
        CREATE TEMP VIEW event_actor_sides AS
        SELECT event_id, event_day, category, source_identity, source_fingerprint,
          side.role, side.country, side.kind, side.country_field, side.kind_field
        FROM event_members m, LATERAL (VALUES
            ('actor1', m.actor1_country, m.actor1_kind, 'country1', 'organization1_kind'),
            ('actor2', m.actor2_country, m.actor2_kind, 'country2', 'organization2_kind')
        ) side(role,country,kind,country_field,kind_field);

        INSERT INTO event_classification_claims
          (event_id,source_identity,source_fingerprint,axis,label,role,basis,source_field,raw_value)
        SELECT event_id, source_identity, source_fingerprint, 'country', country, role,
          'OBSERVED', country_field, country FROM event_actor_sides WHERE country IS NOT NULL;

        INSERT INTO event_classification_claims
          (event_id,source_identity,source_fingerprint,axis,label,role,basis,source_field,raw_value)
        SELECT event_id, source_identity, source_fingerprint, 'actor_kind', kind, role,
          'OBSERVED', kind_field, kind FROM event_actor_sides WHERE kind IS NOT NULL;

        INSERT INTO event_classification_claims
          (event_id,source_identity,source_fingerprint,axis,label,role,basis,source_field,raw_value)
        SELECT event_id, source_identity, source_fingerprint, 'action_location',
          action_country, 'location', 'OBSERVED', 'action_country_fips', action_country
        FROM event_members WHERE action_country IS NOT NULL;

        INSERT INTO event_classification_claims
          (event_id,source_identity,source_fingerprint,axis,label,basis,source_field,raw_value)
        SELECT event_id, source_identity, source_fingerprint, 'interaction',
          category, 'CODE_RULE', 'event_code', event_code
        FROM event_members WHERE category <> 'unknown';

        INSERT INTO event_classification_claims
          (event_id,source_identity,source_fingerprint,axis,label,basis,source_field,
           raw_value,rule_id,leaf)
        SELECT m.event_id, m.source_identity, m.source_fingerprint, 'domain',
          r.label, 'CODE_RULE', 'event_code', m.event_code, r.code, r.leaf
        FROM event_members m JOIN domain_rules r
          ON r.channel='cameo' AND starts_with(m.event_code,r.code);

        INSERT INTO event_classification_claims
          (event_id,source_identity,source_fingerprint,axis,label,basis,source_field,
           raw_value,rule_id,leaf)
        SELECT m.event_id, m.source_identity, m.source_fingerprint, 'domain',
          r.label, 'ACTOR_RULE',
          CASE WHEN r.distinct_countries
               THEN 'event_code,organization1_kind,organization2_kind,country1,country2'
               ELSE 'event_code,organization1_kind,organization2_kind' END,
          m.event_code, r.rule_id, r.leaf
        FROM event_members m JOIN actor_rules r
          ON m.event_code=r.code AND m.actor1_kind=r.actor1_kind AND m.actor2_kind=r.actor2_kind
          AND (NOT r.distinct_countries OR m.actor1_country<>m.actor2_country);

        INSERT INTO event_classification_claims
          (event_id,source_identity,source_fingerprint,axis,label,role,basis,source_field,
           raw_value,rule_id,strength)
        SELECT s.event_id, s.source_identity, s.source_fingerprint, 'associated_currency',
          r.currency, s.role, 'CATALOG', s.country_field, s.country, r.edge, r.strength
        FROM event_actor_sides s JOIN currency_rules r ON r.country=s.country
          AND r.valid_from<=s.event_day AND (r.valid_until IS NULL OR s.event_day<r.valid_until)
          AND (len(r.required_topics)=0 OR list_contains(r.required_topics,s.category));

        INSERT INTO event_classification_claims
          (event_id,source_identity,source_fingerprint,axis,label,basis,source_field,
           raw_value,rule_id,document,leaf,gkg_package)
        SELECT DISTINCT d.event_id, d.source_identity, d.source_fingerprint, 'context_domain',
          r.label, 'DOCUMENT_CONTEXT', 'V2Themes', r.code, r.code, d.document, r.leaf, d.gkg_package
        FROM event_documents d, unnest(d.themes) t(code)
        JOIN domain_rules r ON r.channel='themes' AND t.code=r.code;
    """)
    db.execute("""
        CREATE TEMP TABLE event_classifications AS
        WITH rollup AS (
            SELECT event_id,
              list_sort(list(DISTINCT label) FILTER (WHERE axis='domain')) domains,
              list_sort(list(DISTINCT label) FILTER (WHERE axis='context_domain')) context_domains,
              list_sort(list(DISTINCT label) FILTER (WHERE axis='associated_currency')) currencies,
              count(DISTINCT label) FILTER (WHERE axis='associated_currency' AND role='actor1') c1,
              count(DISTINCT label) FILTER (WHERE axis='associated_currency' AND role='actor2') c2,
              list_sort(list(DISTINCT leaf) FILTER (WHERE axis='context_domain')) context_leaves
            FROM event_classification_claims
            WHERE axis IN ('domain','context_domain','associated_currency') GROUP BY event_id
        ), coverage AS (
            SELECT event_id, count(DISTINCT document) documents,
              count(DISTINCT document) FILTER (WHERE gkg_package IS NOT NULL) enriched_documents
            FROM event_documents GROUP BY event_id
        )
        SELECT p.event_id, p.event_day, p.cohort, p.available_at AS profile_available_at,
          p.countries, p.organizations AS actor_kinds,
          CASE WHEN len(p.countries)=0 THEN 'UNKNOWN' ELSE 'OBSERVED' END AS country_state,
          CASE WHEN len(p.organizations)=0 THEN 'UNKNOWN' ELSE 'OBSERVED' END AS actor_kind_state,
          coalesce(r.domains, []) AS domains, coalesce(r.context_domains, []) AS context_domains,
          coalesce(r.currencies, []) AS associated_currencies,
          CASE WHEN p.category='unknown' THEN [] ELSE [p.category] END AS interaction_types,
          CASE WHEN r.domains IS NULL THEN 'UNKNOWN' ELSE 'CLASSIFIED' END AS domain_state,
          CASE WHEN r.context_leaves IS NULL THEN 'UNKNOWN'
               WHEN list_count(list_filter(r.context_leaves, lambda leaf: NOT list_contains(
                 list_transform(r.context_leaves, lambda other: starts_with(other,leaf||'.')), true
               ))) > 1 THEN 'AMBIGUOUS'
               ELSE 'CONTEXT_ONLY' END AS context_state,
          CASE WHEN r.currencies IS NULL THEN 'UNKNOWN'
               WHEN r.c1>1 OR r.c2>1 THEN 'AMBIGUOUS'
               ELSE 'ASSOCIATED' END AS currency_state,
          CASE WHEN p.category='unknown' THEN 'UNKNOWN'
               ELSE 'CLASSIFIED' END AS interaction_state,
          coalesce(c.documents,0) AS observed_documents,
          coalesce(c.enriched_documents,0) AS enriched_documents
        FROM event_profiles p LEFT JOIN rollup r USING(event_id)
        LEFT JOIN coverage c USING(event_id)
    """)
