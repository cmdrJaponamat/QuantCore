"""Local contracts. Credentials belong to the OS vault, outside SQLite."""

from enum import StrEnum
from typing import Annotated, Literal, Self
from uuid import UUID

from pydantic import Field, JsonValue, SecretStr, SerializeAsAny, field_validator, model_validator

from quantcore.central_contract import Mutation, Resource
from quantcore.core.models import DomainModel, Id, Instant, Revision, SignedAmount
from quantcore.personal.models import AssetRef, PersonalEntity


class ClientCode(StrEnum):
    OFFLINE = "OFFLINE"
    RATE_LIMITED = "RATE_LIMITED"
    SESSION_REQUIRED = "SESSION_REQUIRED"
    ACCESS_DENIED = "ACCESS_DENIED"
    DEVICE_REVOKED = "DEVICE_REVOKED"
    PROFILE_CHANGED = "PROFILE_CHANGED"
    CACHE_UNAVAILABLE = "CACHE_UNAVAILABLE"
    CONFLICT = "CONFLICT"
    NOT_FOUND = "NOT_FOUND"
    REJECTED = "REJECTED"
    INVALID_RESPONSE = "INVALID_RESPONSE"
    VAULT_UNAVAILABLE = "VAULT_UNAVAILABLE"
    LOCAL_STORAGE = "LOCAL_STORAGE"
    QUEUE_FULL = "QUEUE_FULL"


class ClientError(Exception):
    def __init__(self, code: ClientCode, *, retry_after: float | None = None) -> None:
        super().__init__(code.value)
        self.code = code
        self.retry_after = retry_after


class TestCredential(DomainModel):
    __test__ = False

    token: SecretStr = Field(repr=False, exclude=True)
    expires_at: Instant

    @field_validator("token")
    @classmethod
    def opaque_token(cls, value: SecretStr) -> SecretStr:
        import re

        if not re.fullmatch(r"[A-Za-z0-9_-]{43}", value.get_secret_value()):
            raise ValueError("Invalid Central API test credential")
        return value


class LocalBinding(DomainModel):
    origin: str
    account_id: UUID
    installation_id: UUID
    slot: UUID

    @property
    def identity(self) -> tuple[str, UUID, UUID]:
        return self.origin, self.account_id, self.installation_id


class OutboxState(StrEnum):
    PENDING = "PENDING"
    HELD = "HELD"
    CONFLICT = "CONFLICT"
    REJECTED = "REJECTED"


class OutboxEntry(DomainModel):
    resource: Resource
    mutation: SerializeAsAny[Mutation]
    state: OutboxState
    created_at: Instant


class LocalPersonal[T: PersonalEntity](DomainModel):
    value: T
    revision: Revision | None
    cached_at: Instant
    server_updated_at: Instant | None = None
    outbox_state: OutboxState | None = None


class FlushReport(DomainModel):
    acknowledged: Annotated[int, Field(ge=0)]
    remaining: Annotated[int, Field(ge=0)]
    stopped_on: ClientCode | None = None


class LocalImport(DomainModel):
    """Generic descriptor for an explicitly local observation batch."""

    scope: UUID
    capture_id: Id
    sequence: Annotated[int, Field(strict=True, gt=0)]
    observed_at: Instant
    fingerprint: Annotated[str, Field(pattern=r"^[a-f0-9]{64}$")]
    metadata: dict[str, JsonValue] = Field(default_factory=dict)


class ImportState(StrEnum):
    IMPORTED = "IMPORTED"
    DUPLICATE = "DUPLICATE"
    STALE = "STALE"


class SyncReport(DomainModel):
    acknowledged: Annotated[int, Field(ge=0)]
    conflicts: Annotated[int, Field(ge=0)]
    rejected: Annotated[int, Field(ge=0)]


class BridgeCapture(DomainModel):
    """Metadata at the future normalized import boundary. Contains no Lua or path."""

    schema_version: Literal[1] = 1
    synthetic: Literal[True]
    capture_id: Id
    capture_seq: Annotated[int, Field(strict=True, ge=0)]
    game_product: Id
    game_build: Id
    addon_version: Id
    captured_at: Instant
    time_basis: Literal["synthetic"]
    capture_kind: Literal["personal_snapshot", "market_observation"]
    coverage: Id


class SharedPredictionRef(DomainModel):
    """Reserved read contract. The client has no predictions transport or inference yet."""

    schema_version: Literal[1] = 1
    prediction_id: Id
    market_segment_id: Id
    instrument_id: Id
    revision: Revision
    method_version: Id
    provenance_id: Id
    as_of: Instant
    available_at: Instant
    expires_at: Instant
    horizon_seconds: Annotated[int, Field(strict=True, gt=0)]
    quote_currency: AssetRef
    value: SignedAmount
    synthetic: Literal[True]

    @model_validator(mode="after")
    def check_time_order(self) -> Self:
        if not self.as_of <= self.available_at < self.expires_at:
            raise ValueError("Invalid prediction time order")
        return self
