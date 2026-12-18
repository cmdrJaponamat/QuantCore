"""Versioned, evidence-gated event-to-instrument relationships."""

from collections import defaultdict
from datetime import date, datetime
from typing import Annotated, Literal

from pydantic import Field, HttpUrl, model_validator

from quantcore.core.models import DomainModel, Id, Instant

type EntityKind = Literal[
    "country",
    "currency",
    "central_bank",
    "organization",
    "sector",
    "category",
    "market_class",
    "commodity",
    "instrument",
]
type Level = Literal["HIGH", "POTENTIAL", "LOW", "UNKNOWN"]
EDGE_KINDS = {
    "country": {"currency"},
    "central_bank": {"currency", "instrument"},
    "organization": {"sector", "instrument"},
    "category": {"market_class"},
    "commodity": {"country", "currency", "organization"},
    "currency": {"instrument"},
    "sector": {"instrument"},
    "market_class": {"instrument"},
}
LEVEL_PRIORITY = {"LOW": 0, "UNKNOWN": 1, "POTENTIAL": 2, "HIGH": 3}


class Entity(DomainModel, frozen=True):
    kind: EntityKind
    key: Id


class Edge(DomainModel):
    id: Id
    origin: Entity
    target: Entity
    strength: Literal["DIRECT", "INDIRECT", "UNCERTAIN"]
    valid_from: date
    valid_until: date | None = None
    known_at: Instant
    evidence: Annotated[tuple[HttpUrl, ...], Field(min_length=1)]
    required_topics: tuple[Id, ...] = ()

    @model_validator(mode="after")
    def check_edge(self):
        if self.target.kind not in EDGE_KINDS.get(self.origin.kind, set()):
            raise ValueError("ENTITY_RELATION_KIND")
        if self.valid_until is not None and self.valid_until <= self.valid_from:
            raise ValueError("ENTITY_RELATION_INTERVAL")
        return self


class EntityAlias(DomainModel):
    channel: Literal["gkg-country", "gkg-institution"]
    value: str = Field(min_length=1, max_length=160)
    entity: Entity


class EntityCatalog(DomainModel):
    version: Id
    released_at: Instant
    edges: Annotated[tuple[Edge, ...], Field(min_length=1, max_length=10000)]
    high_topics: tuple[Id, ...] = ()
    aliases: tuple[EntityAlias, ...] = ()
    enrichment_themes: tuple[Id, ...] = ()

    @model_validator(mode="after")
    def check_catalog(self):
        histories = defaultdict(list)
        if len({(a.channel, a.value) for a in self.aliases}) != len(self.aliases):
            raise ValueError("ENTITY_AMBIGUOUS_ALIAS")
        if len({edge.id for edge in self.edges}) != len(self.edges):
            raise ValueError("ENTITY_DUPLICATE_RELATION_ID")
        for edge in self.edges:
            if edge.known_at > self.released_at:
                raise ValueError("ENTITY_RELATION_AFTER_RELEASE")
            histories[(edge.origin, edge.target)].append(edge)
        for history in histories.values():
            intervals = sorted(history, key=lambda edge: edge.valid_from)
            for previous, following in zip(intervals, intervals[1:], strict=False):
                if previous.valid_until is None or previous.valid_until > following.valid_from:
                    raise ValueError("ENTITY_OVERLAPPING_RELATION_VERSIONS")
        return self


class MappingResult(DomainModel):
    level: Level
    reason: Id
    edge_ids: tuple[Id, ...] = ()
    version: Id


class EntityMapper:
    def __init__(self, catalog: EntityCatalog):
        self.catalog = catalog
        self.outgoing = defaultdict(list)
        self.aliases = {(a.channel, a.value): a.entity for a in catalog.aliases}
        for edge in sorted(catalog.edges, key=lambda edge: edge.id):
            self.outgoing[edge.origin].append(edge)

    def organizations(self, ids: list[str]) -> tuple[Entity, ...]:
        """Resolve canonical actor IDs, never role labels or free-text names."""
        result = []
        for key in ids:
            if key.startswith("org:"):
                bank = Entity(kind="central_bank", key=key)
                result.append(
                    bank if bank in self.outgoing else Entity(kind="organization", key=key)
                )
        return tuple(result)

    def document_entities(self, countries, institutions, themes) -> tuple[Entity, ...]:
        """Structured document context cannot certify the primary actor."""
        if not set(themes).intersection(self.catalog.enrichment_themes):
            return ()
        return tuple(
            self.aliases[(channel, value)]
            for channel, values in (("gkg-country", countries), ("gkg-institution", institutions))
            for value in values
            if (channel, value) in self.aliases
        )

    def assess(
        self,
        *,
        instrument: str,
        evidence: tuple[Entity, ...],
        verified_actors: frozenset[Entity] = frozenset(),
        topics: frozenset[str] = frozenset(),
        observed_on: date,
        cutoff: datetime,
        baseline: Level,
        retrospective: bool = False,
    ) -> MappingResult:
        """Use an explicit analysis clock, with no release backdating in PIT mode."""
        if cutoff.utcoffset() is None:
            raise ValueError("ENTITY_CUTOFF_REQUIRES_TIMEZONE")
        result = MappingResult(level=baseline, reason="LEGACY_RULE", version=self.catalog.version)
        if not retrospective and self.catalog.released_at > cutoff:
            return result
        target = Entity(kind="instrument", key=instrument)
        pending = [(node, ()) for node in evidence]
        while pending:
            node, path = pending.pop()
            for edge in self.outgoing[node]:
                if (
                    not edge.valid_from <= observed_on
                    or (edge.valid_until is not None and observed_on >= edge.valid_until)
                    or (not retrospective and edge.known_at > cutoff)
                    or (edge.required_topics and not topics.intersection(edge.required_topics))
                ):
                    continue
                route = (*path, edge)
                if edge.target != target:
                    if len(route) < 4:
                        pending.append((edge.target, route))
                    continue
                if any(step.strength == "UNCERTAIN" for step in route):
                    level, reason = "UNKNOWN", "UNCERTAIN_RELATION"
                elif (
                    route[0].origin in verified_actors
                    and route[0].origin.kind in {"organization", "central_bank"}
                    and topics.intersection(self.catalog.high_topics)
                    and all(step.strength == "DIRECT" for step in route)
                ):
                    level, reason = "HIGH", "VERIFIED_ACTOR_AND_TOPIC"
                else:
                    level, reason = "POTENTIAL", "STRUCTURED_RELATION"
                ids = tuple(step.id for step in route)
                if LEVEL_PRIORITY[level] > LEVEL_PRIORITY[result.level] or (
                    level == result.level and result.edge_ids and ids < result.edge_ids
                ):
                    result = MappingResult(
                        level=level, reason=reason, edge_ids=ids, version=self.catalog.version
                    )
        return result
