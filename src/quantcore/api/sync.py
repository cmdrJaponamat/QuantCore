"""Authenticated personal sync routes with a fail-closed synthetic admission gate."""

from collections.abc import Callable
from datetime import timedelta
from hashlib import sha256
from json import dumps
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Query

from quantcore.api.auth import Session
from quantcore.api.transport import APIError
from quantcore.central_contract import Scope
from quantcore.personal.repository import (
    AccessDenied,
    IdempotencyConflict,
    PersonalConstraintError,
    PersonalRepository,
    PersonalStorage,
    RevisionConflict,
    SyncBootstrapLimit,
    SyncCursorExpired,
)
from quantcore.personal.sync_contract import (
    MAX_PAGE,
    BatchReceipt,
    MutationBatch,
    MutationResult,
    SyncMutation,
    SyncPage,
)


def _digest(value: object) -> bytes:
    return sha256(dumps(value, ensure_ascii=False, sort_keys=True).encode()).digest()


class SyntheticSyncAdmission:
    """Injected by the trusted fixture runner. No public registration or production switch."""

    def __init__(self) -> None:
        self._allowed: dict[UUID, frozenset[bytes]] = {}

    @staticmethod
    def _value(item: SyncMutation) -> bytes:
        return _digest((item.resource, item.mutation.value.model_dump(mode="json")))

    def enroll(self, tenant_id: UUID, items: tuple[SyncMutation, ...] = ()) -> None:
        self._allowed[tenant_id] = frozenset(self._value(item) for item in items)

    def enrolled(self, tenant_id: UUID) -> bool:
        return tenant_id in self._allowed

    def allows(self, tenant_id: UUID, items: tuple[SyncMutation, ...]) -> bool:
        allowed = self._allowed.get(tenant_id, frozenset())
        return all(self._value(item) in allowed for item in items)


def _commit(repo: PersonalRepository, batch: MutationBatch) -> BatchReceipt:
    fingerprint = _digest(batch.model_dump(mode="json"))
    replay = repo.sync_batch_receipt(batch.batch_id, fingerprint)
    if replay is not None:
        results = tuple(
            MutationResult(
                mutation_id=item.mutation_id,
                status="DUPLICATE",
                receipt=item.receipt.model_copy(update={"replayed": True}),
            )
            if item.receipt is not None
            else item
            for item in replay.items
        )
        return BatchReceipt(batch_id=batch.batch_id, items=results)
    results = []
    for item in batch.items:
        mutation = item.mutation
        try:
            receipt = repo.put(
                mutation.value,
                base_revision=mutation.base_revision,
                mutation_id=mutation.mutation_id,
            )
            result = MutationResult(
                mutation_id=mutation.mutation_id,
                status="DUPLICATE" if receipt.replayed else "ACCEPTED",
                receipt=receipt,
            )
        except RevisionConflict as error:
            current = repo.get(item.resource.model, mutation.value.id)
            result = MutationResult(
                mutation_id=mutation.mutation_id,
                status="CONFLICT",
                current_revision=current.revision if current is not None else None,
                code=error.code,
            )
        except (IdempotencyConflict, PersonalConstraintError, AccessDenied) as error:
            result = MutationResult(
                mutation_id=mutation.mutation_id, status="REJECTED", code=error.code
            )
        results.append(result)
    response = BatchReceipt(batch_id=batch.batch_id, items=tuple(results))
    repo.remember_sync_batch(response, fingerprint)
    return response


def sync_router(
    storage: PersonalStorage,
    require: Callable[[Scope], Callable],
    admission: SyntheticSyncAdmission,
    *,
    cursor_ttl: timedelta,
) -> APIRouter:
    router = APIRouter(prefix="/personal", tags=["personal sync"])
    Sync = Annotated[Session, Depends(require(Scope.SYNC))]

    def _authorize(repo: PersonalRepository, session: Session, scope: Scope) -> int:
        if scope not in session.scopes:
            raise APIError(403, "ACCESS_DENIED")
        if repo.get_user().issuer != "synthetic" or not admission.enrolled(session.actor.tenant_id):
            raise APIError(403, "SYNC_NOT_ADMITTED")
        revision = repo.sync_consent()
        if revision is None:
            raise APIError(403, "SYNC_CONSENT_REQUIRED")
        return revision

    @router.get("/bootstrap")
    def bootstrap(session: Sync) -> SyncPage:
        with storage.transaction(session.actor) as repo:
            revision = _authorize(repo, session, Scope.READ)
            try:
                return repo.sync_page(
                    None, limit=MAX_PAGE, consent_revision=revision, ttl=cursor_ttl
                )
            except SyncBootstrapLimit:
                raise APIError(413, "SYNC_BOOTSTRAP_LIMIT") from None

    @router.get("/changes")
    def changes(
        session: Sync, cursor: UUID, limit: Annotated[int, Query(ge=1, le=MAX_PAGE)] = 50
    ) -> SyncPage:
        with storage.transaction(session.actor) as repo:
            revision = _authorize(repo, session, Scope.READ)
            try:
                return repo.sync_page(
                    cursor, limit=limit, consent_revision=revision, ttl=cursor_ttl
                )
            except SyncCursorExpired:
                raise APIError(410, "SYNC_CURSOR_EXPIRED") from None

    @router.post("/mutations")
    def mutations(session: Sync, batch: MutationBatch) -> BatchReceipt:
        with storage.transaction(session.actor) as repo:
            _authorize(repo, session, Scope.WRITE)
            if not admission.allows(session.actor.tenant_id, batch.items):
                raise APIError(403, "SYNC_NOT_ADMITTED")
            return _commit(repo, batch)

    return router
