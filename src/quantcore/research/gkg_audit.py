"""Structured, exact-identifier enrichment for the retrospective GKG audit."""

import re
from collections import Counter
from dataclasses import dataclass
from datetime import UTC, datetime
from hashlib import sha256
from urllib.parse import parse_qsl, urlencode, urlsplit

from quantcore.adapters.gdelt_pilot import POLICY
from quantcore.core.enums import DataPermission

AUDIT_POLICY = POLICY.model_copy(
    update={
        "usage_policy_id": "gdelt-audit-structured-v1",
        "dataset_scope": "gdelt-v2-events-mentions-gkg-structured-audit",
        "derived_data_allowed": DataPermission.ALLOWED,
        "export_allowed": DataPermission.ALLOWED,
    }
)


@dataclass(frozen=True)
class Document:
    fingerprint: str
    slot: datetime
    themes: frozenset[str]
    countries: frozenset[str]
    institutions: frozenset[str]


def web_fingerprint(collection: str, identifier: str) -> str | None:
    if collection != "1" or any(0xD800 <= ord(char) <= 0xDFFF for char in identifier):
        return None
    try:
        url = urlsplit(identifier)
        if url.scheme not in {"https", "http"} or not url.hostname or url.username:
            return None
    except ValueError:
        return None
    return sha256(identifier.encode()).hexdigest()


def reference_url_key(identifier: str) -> str | None:
    """Conservative audit-only equivalence, preserving semantic query parameters."""
    if web_fingerprint("1", identifier) is None:
        return None
    parts = urlsplit(identifier)
    query = [
        (k, v)
        for k, v in parse_qsl(parts.query, keep_blank_values=True)
        if not k.startswith("utm_")
    ]
    return sha256(
        f"{parts.netloc.lower()}{parts.path.rstrip('/')}?{urlencode(query)}".encode()
    ).hexdigest()


def project_gkg(row: list[str], slot: str, allowed_institutions: set[str]) -> Document | None:
    if len(row) != 27 or row[1] != slot:
        raise ValueError("GKG_SCHEMA_OR_SLOT")
    key = web_fingerprint(row[2], row[4])
    if key is None:
        return None
    themes = frozenset(
        tag
        for block in row[8].split(";")
        if (tag := block.split(",", 1)[0]) and re.fullmatch(r"[A-Z0-9_]{1,160}", tag)
    )
    countries = frozenset(
        parts[2]
        for block in row[10].split(";")
        if len(parts := block.split("#")) >= 3 and re.fullmatch(r"[A-Z0-9]{2}", parts[2])
    )
    organizations = frozenset(
        name
        for block in row[14].split(";")
        if (name := " ".join(block.rsplit(",", 1)[0].casefold().split())) in allowed_institutions
    )
    return Document(
        key,
        datetime.strptime(slot, "%Y%m%d%H%M%S").replace(tzinfo=UTC),
        themes,
        countries,
        organizations,
    )


def assess(
    base: str,
    confidence: int | None,
    document: Document | None,
    mentioned_at: datetime,
    cutoff: datetime,
    *,
    min_confidence: int,
    accepted_themes: set[str],
    institutions: set[str],
    geography: set[str],
) -> tuple[str, str, str]:
    """B keeps the geographic rule. Confidence gates only document-derived promotion."""
    level = base
    if (
        document is not None
        and mentioned_at <= cutoff
        and document.slot <= cutoff
        and confidence is not None
        and confidence >= min_confidence
        and document.themes & accepted_themes
    ):
        if document.institutions & institutions:
            level = "HIGH"
        elif base in {"LOW", "UNKNOWN"} and document.countries & geography:
            level = "POTENTIAL"
    return base, base, level


def metrics(rows: list[tuple[bool | None, str]]) -> dict:
    counts = Counter(
        "unknown"
        if actual is None
        else "tp"
        if actual and level in {"HIGH", "POTENTIAL"}
        else "fn"
        if actual
        else "fp"
        if level in {"HIGH", "POTENTIAL"}
        else "tn"
        for actual, level in rows
    )
    tp, fp, fn = (counts[k] for k in ("tp", "fp", "fn"))
    return dict(counts) | {
        "n": len(rows),
        "precision": tp / (tp + fp) if tp + fp else None,
        "recall": tp / (tp + fn) if tp + fn else None,
        "f1": 2 * tp / (2 * tp + fp + fn) if 2 * tp + fp + fn else None,
        "unresolved": counts["unknown"] / len(rows) if rows else None,
    }
