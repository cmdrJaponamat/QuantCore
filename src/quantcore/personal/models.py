"""Platform-independent personal domain values and repository results."""

from typing import Annotated, Literal, Self
from uuid import UUID

from pydantic import Field, StrictBool, model_validator

from quantcore.core.models import Amount, Count, DomainModel, Instant, Revision
from quantcore.core.models import Id as CoreId
from quantcore.core.models import Label as CoreLabel
from quantcore.core.models import SignedAmount as CoreSignedAmount

type Id = Annotated[CoreId, Field(max_length=128)]
type Label = Annotated[CoreLabel, Field(max_length=255)]
type ExactAmount = Annotated[Amount, Field(max_digits=38, decimal_places=18)]
type SignedAmount = Annotated[CoreSignedAmount, Field(max_digits=38, decimal_places=18)]
type PositiveAmount = Annotated[ExactAmount, Field(gt=0)]


class TrustedTenantContext(DomainModel):
    """Server-authenticated actor; never a model for parsing client-supplied identity."""

    tenant_id: UUID
    account_id: UUID
    installation_id: UUID


class User(DomainModel):
    tenant_id: UUID
    account_id: UUID
    issuer: Annotated[CoreLabel, Field(max_length=512)]
    subject: Label


class AssetRef(DomainModel):
    namespace: Id
    asset_id: Id
    variant_id: Id | None = None


class PersonalEntity(DomainModel):
    id: UUID


class GameProfile(PersonalEntity):
    game_namespace: Id
    display_name: Label


class Character(PersonalEntity):
    profile_id: UUID
    display_name: Label
    region: Id
    ruleset: Id | None = None
    realm_key: Id | None = None
    faction: Id | None = None
    external_ref: Id | None = None


class ClientInstallation(PersonalEntity):
    display_name: Label
    revoked_at: Instant | None = None


class Portfolio(PersonalEntity):
    display_name: Label
    quote_currency: AssetRef


class PortfolioPosition(PersonalEntity):
    portfolio_id: UUID
    asset: AssetRef
    quantity: SignedAmount


class Wallet(PersonalEntity):
    display_name: Label
    character_id: UUID | None = None
    portfolio_id: UUID | None = None

    @model_validator(mode="after")
    def check_scope(self) -> Self:
        if self.character_id is not None and self.portfolio_id is not None:
            raise ValueError("кошелёк принадлежит одному контексту")
        return self


class Balance(PersonalEntity):
    wallet_id: UUID
    currency: AssetRef
    amount: SignedAmount
    observed_at: Instant | None = None


class InventoryPosition(PersonalEntity):
    character_id: UUID
    asset: AssetRef
    location_key: Id
    quantity: ExactAmount
    observed_at: Instant | None = None


class PersonalTransaction(PersonalEntity):
    character_id: UUID | None = None
    portfolio_id: UUID | None = None
    kind: Literal["PURCHASE", "SALE", "TRANSFER", "ADJUSTMENT", "CORRECTION"]
    asset: AssetRef
    quantity: PositiveAmount
    currency: AssetRef | None = None
    unit_price: ExactAmount | None = None
    total_value: ExactAmount | None = None
    fees: ExactAmount | None = None
    occurred_at: Instant | None = None
    evidence_kind: Literal["GAME_INVOICE", "PROVIDER_RECORD", "MANUAL", "UNKNOWN"]
    source_event_ref: Id | None = None
    correction_of: UUID | None = None

    @model_validator(mode="after")
    def check_event(self) -> Self:
        if self.character_id is None and self.portfolio_id is None:
            raise ValueError("требуется персонаж или портфель")
        if self.currency is None and any(
            value is not None for value in (self.unit_price, self.total_value, self.fees)
        ):
            raise ValueError("сумма требует валюту")
        if (self.kind == "CORRECTION") != (self.correction_of is not None) or (
            self.correction_of == self.id
        ):
            raise ValueError("недопустимая ссылка на исправляемое событие")
        return self


class PersonalListing(PersonalEntity):
    character_id: UUID
    asset: AssetRef
    quantity: PositiveAmount
    currency: AssetRef | None = None
    unit_price: ExactAmount | None = None
    total_price: ExactAmount | None = None
    status: Literal["ACTIVE", "SOLD", "CANCELLED", "EXPIRED", "UNKNOWN"] = "UNKNOWN"
    observed_at: Instant | None = None
    source_listing_ref: Id | None = None

    @model_validator(mode="after")
    def check_currency(self) -> Self:
        if self.currency is None and (self.unit_price is not None or self.total_price is not None):
            raise ValueError("сумма требует валюту")
        return self


class UserPreferences(PersonalEntity):
    profile_id: UUID | None = None
    locale: Annotated[str, Field(pattern=r"^[A-Za-z]{2,8}([-_][A-Za-z0-9]{2,8})*$")]
    quote_currency: AssetRef | None = None


class PersonalConsent(PersonalEntity):
    purpose: Literal["PERSONAL_SYNC", "MARKET_CONTRIBUTION"]
    policy_version: Id
    granted: StrictBool


class Record[T: PersonalEntity](DomainModel):
    value: T
    revision: Revision
    updated_at: Instant


class WriteReceipt(DomainModel):
    entity_id: UUID
    revision: Revision
    sequence: Revision
    replayed: bool = False


class Change(DomainModel):
    sequence: Revision
    entity_kind: Id
    entity_id: UUID
    revision: Revision
    deleted: bool
    changed_at: Instant


class ChangePage(DomainModel):
    changes: tuple[Change, ...]
    high_watermark: Count
