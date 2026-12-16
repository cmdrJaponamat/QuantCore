"""Fail-closed checks for explicitly scoped market-data permissions."""

from collections.abc import Iterable
from datetime import datetime
from enum import StrEnum

from quantcore.core.bars import MarketBar
from quantcore.core.enums import DataPermission
from quantcore.core.models import DataUsagePolicy, DomainModel, Id, Instant, Label
from quantcore.storage.base import StoragePolicyError


class StoragePermission(StrEnum):
    RAW = "raw_storage_allowed"
    DERIVED = "derived_data_allowed"
    NORMALIZED = "normalized_storage_allowed"
    ARCHIVE = "historical_archive_allowed"
    EXPORT = "export_allowed"


class ConditionEvidence(DomainModel):
    """Evidence from a trusted caller that named policy conditions were met."""

    source_id: Id
    usage_policy_id: Id
    policy_version: Id
    dataset_scope: Id
    permission: StoragePermission
    evidence_reference: Label
    verified_at: Instant
    expires_at: Instant | None = None


def earliest(*dates: datetime | None) -> datetime | None:
    return min((date for date in dates if date is not None), default=None)


def authorize(
    policy: DataUsagePolicy,
    permissions: Iterable[StoragePermission],
    *,
    received_at: datetime,
    now: datetime,
    evidence: tuple[ConditionEvidence, ...] = (),
    existing_expiry: datetime | None = None,
) -> datetime | None:
    if now < policy.valid_from or received_at > now:
        raise StoragePolicyError("Политика ещё не действует или время получения в будущем.")
    expiry = earliest(
        existing_expiry,
        policy.valid_to,
        received_at + policy.allowed_retention_period if policy.allowed_retention_period else None,
    )
    for permission in permissions:
        state = getattr(policy, permission.value)
        if state == DataPermission.ALLOWED:
            continue
        if state == DataPermission.CONDITIONAL:
            proof = next(
                (
                    item
                    for item in evidence
                    if item.source_id == policy.source_id
                    and item.usage_policy_id == policy.usage_policy_id
                    and item.policy_version == policy.policy_version
                    and item.dataset_scope == policy.dataset_scope
                    and item.permission == permission
                    and policy.valid_from <= item.verified_at <= now
                    and (item.expires_at is None or now < item.expires_at)
                ),
                None,
            )
            if proof is not None:
                expiry = earliest(expiry, proof.expires_at)
                continue
        raise StoragePolicyError(f"Действующее разрешение отсутствует для {permission.value}.")
    if expiry is not None and now >= expiry:
        raise StoragePolicyError("Истёк разрешённый срок хранения данных.")
    return expiry


def authorize_derivation(
    bars: tuple[MarketBar, ...],
    policy: DataUsagePolicy,
    permissions: tuple[StoragePermission, ...],
    *,
    received_at: datetime,
    now: datetime,
    evidence: tuple[ConditionEvidence, ...],
) -> datetime | None:
    inputs = [item for bar in bars for item in bar.inputs]
    if not inputs:
        return None
    required = (StoragePermission.DERIVED, *permissions)
    deadlines = [authorize(policy, required, received_at=received_at, now=now, evidence=evidence)]
    for item in inputs:
        deadlines.append(
            authorize(
                item.usage_policy,
                required,
                received_at=item.provenance.received_at,
                now=now,
                evidence=evidence,
            )
        )
    return earliest(*deadlines)
