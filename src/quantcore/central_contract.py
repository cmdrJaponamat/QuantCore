"""Portable Central API v1 wire models shared by the client and the server."""

from enum import StrEnum
from typing import Annotated, Literal
from uuid import UUID

from pydantic import Field, StrictBool

from quantcore.core.models import DomainModel, Id, Instant, MarketOfferSnapshot
from quantcore.personal.models import (
    Balance,
    Character,
    ClientInstallation,
    GameProfile,
    InventoryPosition,
    Label,
    PersonalEntity,
    PersonalTransaction,
    Portfolio,
    PortfolioPosition,
    Record,
    Wallet,
)

API_V1 = "/api/v1"


class Scope(StrEnum):
    READ = "personal:read"
    WRITE = "personal:write"
    DEVICES = "devices:manage"
    MARKET = "market:read"
    SYNC = "personal:sync"


class Resource(StrEnum):
    GAME_PROFILES = "game-profiles"
    CHARACTERS = "characters"
    PORTFOLIOS = "portfolios"
    POSITIONS = "positions"
    WALLETS = "wallets"
    BALANCES = "balances"
    INVENTORY = "inventory"
    TRANSACTIONS = "transactions"
    DEVICES = "devices"

    @property
    def path(self) -> str:
        return "/devices" if self == Resource.DEVICES else f"/personal/{self.value}"

    @property
    def model(self) -> type[PersonalEntity]:
        return _MODELS[self]


_MODELS = {
    Resource.GAME_PROFILES: GameProfile,
    Resource.CHARACTERS: Character,
    Resource.PORTFOLIOS: Portfolio,
    Resource.POSITIONS: PortfolioPosition,
    Resource.WALLETS: Wallet,
    Resource.BALANCES: Balance,
    Resource.INVENTORY: InventoryPosition,
    Resource.TRANSACTIONS: PersonalTransaction,
    Resource.DEVICES: ClientInstallation,
}


class UserProfile(DomainModel):
    account_id: UUID
    installation_id: UUID
    scopes: tuple[Scope, ...]


class Page[T: PersonalEntity](DomainModel):
    items: tuple[Record[T], ...]
    next_after_id: UUID | None


class MutationKey(DomainModel):
    mutation_id: UUID
    base_revision: Annotated[int, Field(strict=True, ge=0)]


class Mutation[T: PersonalEntity](MutationKey):
    value: T


class InstallationMutation(MutationKey):
    id: UUID
    display_name: Label


class MarketPage(DomainModel):
    schema_version: Literal[1] = 1
    synthetic: Literal[True] = True
    local_cache_allowed: StrictBool = False
    generation: UUID
    as_of: Instant
    available_at: Instant
    expires_at: Instant
    policy_version: Id
    items: tuple[MarketOfferSnapshot, ...]
    next_offset: int | None
