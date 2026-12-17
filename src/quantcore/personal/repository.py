"""Typed interfaces consumed by trusted personal-domain services."""

from contextlib import AbstractContextManager
from datetime import timedelta
from typing import Protocol
from uuid import UUID

from quantcore.personal.models import (
    ChangePage,
    PersonalEntity,
    Record,
    TrustedTenantContext,
    User,
    WriteReceipt,
)
from quantcore.personal.sync_contract import BatchReceipt, SyncPage


class PersonalStorageError(RuntimeError):
    code = "PERSONAL_STORAGE_ERROR"

    def __init__(self) -> None:
        super().__init__(self.code)


class AccessDenied(PersonalStorageError):
    code = "PERSONAL_ACCESS_DENIED"


class RevisionConflict(PersonalStorageError):
    code = "PERSONAL_REVISION_CONFLICT"


class IdempotencyConflict(PersonalStorageError):
    code = "PERSONAL_IDEMPOTENCY_CONFLICT"


class PersonalConstraintError(PersonalStorageError):
    code = "PERSONAL_CONSTRAINT_VIOLATION"


class SyncCursorExpired(PersonalStorageError):
    code = "SYNC_CURSOR_EXPIRED"


class SyncBootstrapLimit(PersonalStorageError):
    code = "SYNC_BOOTSTRAP_LIMIT"


class PersonalRepository(Protocol):
    def get_user(self) -> User: ...
    def get[T: PersonalEntity](self, model: type[T], entity_id: UUID) -> Record[T] | None: ...
    def list[T: PersonalEntity](
        self, model: type[T], *, after_id: UUID | None = None, limit: int = 100
    ) -> tuple[Record[T], ...]: ...
    def put(
        self, value: PersonalEntity, *, base_revision: int, mutation_id: UUID
    ) -> WriteReceipt: ...
    def delete(
        self, model: type[PersonalEntity], entity_id: UUID, *, base_revision: int, mutation_id: UUID
    ) -> WriteReceipt: ...
    def revoke_installation(
        self, installation_id: UUID, *, base_revision: int, mutation_id: UUID
    ) -> WriteReceipt: ...
    def changes(
        self, *, after: int = 0, through: int | None = None, limit: int = 100
    ) -> ChangePage: ...
    def sync_consent(self) -> int | None: ...
    def sync_page(
        self, cursor: UUID | None, *, limit: int, consent_revision: int, ttl: timedelta
    ) -> SyncPage: ...
    def sync_batch_receipt(self, batch_id: UUID, fingerprint: bytes) -> BatchReceipt | None: ...
    def remember_sync_batch(self, receipt: BatchReceipt, fingerprint: bytes) -> None: ...
    def purge_user(self) -> None: ...


class PersonalStorage(Protocol):
    def transaction(
        self, actor: TrustedTenantContext
    ) -> AbstractContextManager[PersonalRepository]: ...
