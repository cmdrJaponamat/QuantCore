"""Fail-closed checks for explicitly scoped market-data permissions."""

from collections.abc import Iterable
from datetime import datetime
from enum import StrEnum

from quantcore.core.bars import MarketBar
from quantcore.core.enums import DataPermission
from quantcore.core.models import DataUsagePolicy, DomainModel, Id, Instant, Label, RetentionStart
from quantcore.storage.base import StoragePolicyError


class StoragePermission(StrEnum):
    RAW = "raw_storage_allowed"
    DERIVED = "derived_data_allowed"
    STATISTICAL = "statistical_analysis_allowed"
    NORMALIZED = "normalized_storage_allowed"
    ARCHIVE = "historical_archive_allowed"
    EXPORT = "export_allowed"
    REDISTRIBUTE = "redistribution_allowed"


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
    retention_started_at: datetime | None = None,
) -> datetime | None:
    if now < policy.valid_from or received_at > now:
        raise StoragePolicyError("Политика ещё не действует или время получения в будущем.")
    deadline = None
    if policy.allowed_retention_period is not None:
        start = received_at
        if policy.retention_start == RetentionStart.SOURCE_EVENT:
            if retention_started_at is None or retention_started_at > received_at:
                raise StoragePolicyError("Не подтверждено исходное событие для срока хранения.")
            start = retention_started_at
        deadline = start + policy.allowed_retention_period
    expiry = earliest(existing_expiry, policy.valid_to, deadline)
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
    retention_started_at: datetime | None = None,
) -> datetime | None:
    inputs = [item for bar in bars for item in bar.inputs]
    if any(bar.origin is not None and bar.origin != bar.calculation_origin for bar in bars):
        raise StoragePolicyError("Происхождение агрегации не подтверждено входами.")
    if not any(bar.requires_derived_permission for bar in bars):
        return None
    required = (StoragePermission.DERIVED, *permissions)
    deadlines = [
        authorize(
            policy,
            required,
            received_at=received_at,
            now=now,
            evidence=evidence,
            retention_started_at=retention_started_at,
        )
    ]
    for item in inputs:
        deadlines.append(
            authorize(
                item.usage_policy,
                required,
                received_at=item.provenance.received_at,
                retention_started_at=item.provenance.retention_started_at,
                existing_expiry=item.expires_at,
                now=now,
                evidence=evidence,
            )
        )
    return earliest(*deadlines)
