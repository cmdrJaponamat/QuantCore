"""Portable, bounded contracts for the personal sync v1 subset."""

from typing import Annotated, Literal, Self
from uuid import UUID

from pydantic import Field, model_validator

from quantcore.central_contract import Mutation, Resource
from quantcore.core.models import DomainModel, Instant, Revision
from quantcore.personal.models import (
    Balance,
    Character,
    GameProfile,
    InventoryPosition,
    Wallet,
    WriteReceipt,
)

SYNC_RESOURCES = (
    Resource.GAME_PROFILES,
    Resource.CHARACTERS,
    Resource.WALLETS,
    Resource.BALANCES,
    Resource.INVENTORY,
)
CONSENT_VERSION = "personal-sync-test-v1"
MAX_BATCH = 32
MAX_BOOTSTRAP = 500
MAX_PAGE = 100

type SyncValue = GameProfile | Character | Wallet | Balance | InventoryPosition


class SyncMutation(DomainModel):
    resource: Resource
    mutation: Mutation[SyncValue]

    @model_validator(mode="after")
    def check_resource(self) -> Self:
        if (
            self.resource not in SYNC_RESOURCES
            or type(self.mutation.value) is not self.resource.model
        ):
            raise ValueError("INVALID_SYNC_RESOURCE")
        return self


class MutationBatch(DomainModel):
    schema_version: Literal[1] = 1
    batch_id: UUID
    items: Annotated[tuple[SyncMutation, ...], Field(min_length=1, max_length=MAX_BATCH)]

    @model_validator(mode="after")
    def check_keys(self) -> Self:
        if len({item.mutation.mutation_id for item in self.items}) != len(self.items):
            raise ValueError("DUPLICATE_MUTATION_KEY")
        return self


class MutationResult(DomainModel):
    mutation_id: UUID
    status: Literal["ACCEPTED", "DUPLICATE", "CONFLICT", "REJECTED"]
    receipt: WriteReceipt | None = None
    current_revision: Revision | None = None
    code: str | None = None

    @model_validator(mode="after")
    def check_receipt(self) -> Self:
        if (self.status in ("ACCEPTED", "DUPLICATE")) != (self.receipt is not None):
            raise ValueError("INVALID_SYNC_RECEIPT")
        if self.receipt and self.receipt.replayed != (self.status == "DUPLICATE"):
            raise ValueError("INVALID_SYNC_RECEIPT")
        return self


class BatchReceipt(DomainModel):
    schema_version: Literal[1] = 1
    batch_id: UUID
    items: Annotated[tuple[MutationResult, ...], Field(min_length=1, max_length=MAX_BATCH)]


class SyncRow(DomainModel):
    resource: Resource
    entity_id: UUID
    revision: Revision
    updated_at: Instant
    value: SyncValue | None

    @model_validator(mode="after")
    def check_row(self) -> Self:
        if self.resource not in SYNC_RESOURCES or (
            self.value is not None
            and (self.entity_id != self.value.id or type(self.value) is not self.resource.model)
        ):
            raise ValueError("INVALID_SYNC_ROW")
        return self


class SyncPage(DomainModel):
    schema_version: Literal[1] = 1
    mode: Literal["BOOTSTRAP", "DELTA"]
    items: Annotated[tuple[SyncRow, ...], Field(max_length=MAX_BOOTSTRAP)]
    next_cursor: UUID
    has_more: bool
    as_of: Instant

    @model_validator(mode="after")
    def check_bootstrap(self) -> Self:
        if self.mode == "BOOTSTRAP" and (
            self.has_more or any(row.value is None for row in self.items)
        ):
            raise ValueError("INVALID_SYNC_BOOTSTRAP")
        return self
