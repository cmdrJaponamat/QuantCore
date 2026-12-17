"""Version 1 of the WoW Forever personal snapshot wire contract."""

from datetime import UTC, datetime
from enum import StrEnum
from typing import Annotated, Literal, Self
from uuid import UUID

from pydantic import Field, StrictBool, StringConstraints, model_validator

from quantcore.core.models import DomainModel, Id, Instant

ADDON_NAME = "QuantCoreForever"
SAVED_VARIABLE = "QuantCoreExportV1"
SAVED_FILE = f"{ADDON_NAME}.lua"
BAG_COUNT = 5
MAX_SLOTS_PER_BAG = 100

type ShortId = Annotated[Id, Field(max_length=128)]
type SafeText = Annotated[
    str,
    StringConstraints(strict=True, min_length=1, max_length=128, pattern=r"^[^\x00-\x1f\x7f]+$"),
]
type ItemCount = Annotated[int, Field(strict=True, ge=1, le=2147483647)]


class BridgeCode(StrEnum):
    INVALID_PATH = "INVALID_PATH"
    SOURCE_UNAVAILABLE = "SOURCE_UNAVAILABLE"
    RETRY_SNAPSHOT = "RETRY_SNAPSHOT"
    LIMIT_EXCEEDED = "LIMIT_EXCEEDED"
    INVALID_FORMAT = "INVALID_FORMAT"
    UNSUPPORTED_VERSION = "UNSUPPORTED_VERSION"
    CONFIRM_CHARACTER = "CONFIRM_CHARACTER"
    INVALID_CAPTURE_TIME = "INVALID_CAPTURE_TIME"


class BridgeError(Exception):
    def __init__(self, code: BridgeCode) -> None:
        super().__init__(code.value)
        self.code = code


class CharacterRef(DomainModel):
    character_ref_local: ShortId
    name: SafeText
    realm: SafeText
    faction: Literal["Alliance", "Horde", "Neutral"] | None = None


class Slot(DomainModel):
    slot: Annotated[int, Field(strict=True, ge=1, le=MAX_SLOTS_PER_BAG)]
    state: Literal["item", "empty", "unknown"]
    item_id: ItemCount | None = None
    quantity: ItemCount | None = None

    @model_validator(mode="after")
    def check_fields(self) -> Self:
        if self.state == "item":
            if self.item_id is None or self.quantity is None:
                raise ValueError("Missing item fields")
        elif self.item_id is not None or self.quantity is not None:
            raise ValueError("Unexpected item fields")
        return self


class Bag(DomainModel):
    bag_id: Annotated[int, Field(strict=True, ge=0, lt=BAG_COUNT)]
    slot_count: Annotated[int, Field(strict=True, ge=1, le=MAX_SLOTS_PER_BAG)]
    slots: Annotated[tuple[Slot, ...], Field(max_length=MAX_SLOTS_PER_BAG)]

    @model_validator(mode="after")
    def check_slots(self) -> Self:
        if {slot.slot for slot in self.slots} != set(range(1, self.slot_count + 1)) or (
            len(self.slots) != self.slot_count
        ):
            raise ValueError("Slots must cover the declared range once")
        return self


class Capture(DomainModel):
    schema_version: Literal[1]
    synthetic: StrictBool
    game_product: Literal["wowf"]
    game_version: ShortId
    game_build: ShortId
    game_interface: Annotated[int, Field(strict=True, gt=0, le=999999)]
    addon_version: ShortId
    capture_kind: Literal["personal_snapshot"]
    time_basis: Literal["synthetic", "server"]
    capture_id: ShortId
    capture_seq: ItemCount
    captured_at: Annotated[int, Field(strict=True, ge=1, le=4102444800)]
    character: CharacterRef
    coverage: Literal["observed_bags", "partial_bags"]
    wallet_copper: Annotated[str, Field(strict=True, pattern=r"^(0|[1-9][0-9]{0,15})$")] | None = (
        None
    )
    bags: Annotated[tuple[Bag, ...], Field(max_length=BAG_COUNT)]
    complete_record: Literal[True]

    @model_validator(mode="after")
    def validate_capture(self) -> Self:
        unique = {bag.bag_id for bag in self.bags}
        if len(unique) != len(self.bags) or self.synthetic != (self.time_basis == "synthetic"):
            raise ValueError("Inconsistent capture")
        if self.coverage == "observed_bags" and (
            len(unique) != BAG_COUNT
            or any(slot.state == "unknown" for bag in self.bags for slot in bag.slots)
        ):
            raise ValueError("Coverage exceeds observations")
        return self

    @property
    def observed_at(self) -> datetime:
        return datetime.fromtimestamp(self.captured_at, UTC)


class CapturePreview(DomainModel):
    character: CharacterRef
    observed_at: Instant
    read_at: Instant
    coverage: Literal["observed_bags", "partial_bags"]
    wallet_known: bool
    item_slots: int
    synthetic: bool
    fingerprint: str


class CharacterConfirmation(DomainModel):
    game_profile_id: UUID
    character_ref_local: ShortId
    region: Literal["EU", "US"]


class ImportReport(DomainModel):
    status: Literal["IMPORTED", "DUPLICATE", "STALE"]
    character_id: UUID
    observed_at: Instant
    read_at: Instant
    coverage: Literal["observed_bags", "partial_bags"]
    observations: int
