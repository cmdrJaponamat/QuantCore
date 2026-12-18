"""Apply the entity catalog to normalized profiles at their snapshot cutoff."""

import json
from datetime import datetime

import duckdb
from duckdb.sqltypes import DATE, VARCHAR

from quantcore.research.entity_mapping import Entity, EntityMapper, Level


def apply_mapping(db, mapper: EntityMapper, cutoff: datetime) -> None:
    def assess(instrument, countries, currencies, organizations, sectors, category, day, base):
        evidence = tuple(
            Entity(kind=kind, key=value)
            for kind, values in (
                ("country", countries),
                ("currency", currencies),
                ("sector", sectors),
                ("category", [category]),
            )
            for value in values
        ) + mapper.organizations(organizations)
        baseline: Level = base
        result = mapper.assess(
            instrument=instrument,
            evidence=evidence,
            observed_on=day,
            cutoff=cutoff,
            baseline=baseline,
            topics=frozenset({category}),
        )
        return json.dumps(
            {
                "level": result.level,
                "reason": result.reason,
                "paths": result.edge_ids,
                "version": result.version,
            }
        )

    if mapper.catalog.released_at > cutoff:
        return
    db.create_function(
        "profile_entity_mapping",
        assess,
        [VARCHAR, *[duckdb.list_type(VARCHAR)] * 4, VARCHAR, DATE, VARCHAR],
        VARCHAR,
    )
    try:
        # Distinct profile contexts keep large report groups off the Python evaluation path.
        db.execute("""
            CREATE TEMP TABLE mapped_contexts AS
            WITH contexts AS (
                SELECT DISTINCT r.instrument, p.countries, p.currencies,
                  p.organizations, p.sectors, p.category, p.event_day, r.level
                FROM event_relevance r JOIN event_profiles p USING(event_id)
            )
            SELECT *, profile_entity_mapping(instrument,countries,currencies,
                organizations,sectors,category,event_day,level)::JSON AS mapping
            FROM contexts
        """)
        db.execute("""
            CREATE OR REPLACE TEMP TABLE event_relevance AS
            SELECT r.* EXCLUDE(level,reason),
              coalesce(m.mapping->>'level', r.level) AS level,
              CASE WHEN m.mapping->>'reason'='LEGACY_RULE' THEN r.reason
                   ELSE coalesce(m.mapping->>'reason',r.reason) END AS reason,
              (m.mapping->'paths')::VARCHAR[] AS mapping_edge_ids,
              m.mapping->>'version' AS mapping_version
            FROM event_relevance r JOIN event_profiles p USING(event_id)
            LEFT JOIN mapped_contexts m ON r.instrument=m.instrument AND r.level=m.level
              AND p.countries=m.countries AND p.currencies=m.currencies
              AND p.organizations=m.organizations AND p.sectors=m.sectors
              AND p.category=m.category AND p.event_day=m.event_day
        """)
        db.execute("DROP TABLE mapped_contexts")
    finally:
        db.remove_function("profile_entity_mapping")
