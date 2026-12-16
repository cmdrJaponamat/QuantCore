"""Decode the documented Umbral compact table without interpreting unrelated fields."""

from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from hashlib import sha256
from json import dumps
from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, StrictStr, ValidationError, field_validator

from quantcore.adapters.umbral.config import SOURCE_ID, UmbralSettings
from quantcore.core.enums import Completeness, Operation
from quantcore.core.errors import ConfigurationError, InvalidResponseError, SchemaMismatchError
from quantcore.core.models import Amount, Count, Id, Label

type PositiveInt = Annotated[int, Field(strict=True, gt=0)]
_REQUIRED_FIELDS = {"id", "minp", "qty", "n"}


class _PayloadModel(BaseModel):
    model_config = ConfigDict(extra="ignore", hide_input_in_errors=True)


class _ItemTable(_PayloadModel):
    region: Id
    house: PositiveInt
    set: Id
    faction: Id
    ts: PositiveInt
    scanned: PositiveInt | None = None
    fields: list[Id]
    rows: list[object]

    @field_validator("fields")
    @classmethod
    def validate_fields(cls, fields: list[str]) -> list[str]:
        names = set(fields)
        if len(names) != len(fields) or not _REQUIRED_FIELDS <= names:
            raise ValueError("fields должен содержать обязательные имена без дублей")
        return fields


class ItemRow(_PayloadModel):
    id: PositiveInt
    bkey: StrictStr | None = None
    sfx: StrictStr | None = None
    name: Label | None = None
    minp: Amount | None
    mkt: Amount | None = None
    med: Amount | None = None
    qty: Count | None
    n: Count | None

    @field_validator("minp", "mkt", "med", mode="before")
    @classmethod
    def validate_wire_price(cls, value: object) -> object:
        if value is not None and (isinstance(value, bool) or not isinstance(value, (int, Decimal))):
            raise ValueError("цена в JSON должна быть числом или null")
        return value

    @field_validator("bkey")
    @classmethod
    def validate_bonus_key(cls, key: str | None) -> str | None:
        if key and (not key.strip() or not key.isprintable()):
            raise ValueError("некорректный ключ варианта")
        return key

    @property
    def key(self) -> tuple[int, str | None]:
        return self.id, self.bkey


@dataclass(frozen=True)
class ParsedItems:
    fields: tuple[str, ...]
    rows: tuple[ItemRow, ...]
    observed_at: datetime
    scanned_at: datetime | None
    received: int
    rejected: int

    def fingerprint(self, completeness: Completeness) -> str:
        # Fixed model keys and sorting remove the wire order from the version identity.
        values = sorted(dumps(row.model_dump(), default=_decimal_key) for row in self.rows)
        digest = sha256(f"{completeness}:{self.received}:{self.rejected}\n".encode())
        for row in values:
            digest.update(row.encode())
            digest.update(b"\n")
        return digest.hexdigest()


def _decimal_key(value: Decimal) -> str:
    # Remove insignificant zeros without using the decimal context's precision.
    sign, digits, exponent = value.as_tuple()
    coefficient = "".join(map(str, digits))
    significant = coefficient.rstrip("0")
    if not significant:
        return "0"
    return f"{sign}:{significant}:{int(exponent) + len(coefficient) - len(significant)}"


class _HouseSet(_PayloadModel):
    set: Id
    ruleset: Id | None = None
    houses: dict[Id, PositiveInt]


class _HouseIndex(_PayloadModel):
    region: Id
    sets: list[_HouseSet]


def verify_houses(payload: object, config: UmbralSettings) -> None:
    operation = Operation.HEALTH_CHECK
    try:
        result = _HouseIndex.model_validate(payload)
    except ValidationError:
        raise SchemaMismatchError(
            source_id=SOURCE_ID, operation=operation, http_status=200
        ) from None
    matches = [
        group
        for group in result.sets
        if group.set == config.source_set
        and group.ruleset == config.ruleset
        and group.houses.get(config.faction) == config.house_id
    ]
    if result.region != config.region or len(matches) != 1:
        raise ConfigurationError(source_id=SOURCE_ID, operation=operation, http_status=200)


def parse_items(
    payload: object, config: UmbralSettings, operation: Operation, status: int | None
) -> ParsedItems:
    try:
        table = _ItemTable.model_validate(payload)
        observed_at = datetime.fromtimestamp(table.ts, UTC)
        scanned_at = datetime.fromtimestamp(table.scanned, UTC) if table.scanned else None
    except (ValidationError, ValueError, OverflowError, OSError):
        raise SchemaMismatchError(
            source_id=SOURCE_ID, operation=operation, http_status=status
        ) from None

    if (table.region, table.house, table.set, table.faction) != (
        config.region,
        config.house_id,
        config.source_set,
        config.faction,
    ):
        raise ConfigurationError(source_id=SOURCE_ID, operation=operation, http_status=status)

    by_key: dict[tuple[int, str | None], ItemRow] = {}
    bad_widths = 0
    conflicts: set[tuple[int, str | None]] = set()
    for values in table.rows:
        if not isinstance(values, list) or len(values) != len(table.fields):
            bad_widths += 1
            continue
        try:
            row = ItemRow.model_validate(dict(zip(table.fields, values, strict=True)))
        except ValidationError:
            continue
        if row.key in conflicts:
            continue
        previous = by_key.get(row.key)
        if previous is None:
            by_key[row.key] = row
        elif previous != row:
            del by_key[row.key]
            conflicts.add(row.key)

    rejected = len(table.rows) - len(by_key)
    if table.rows and not by_key:
        error = SchemaMismatchError if bad_widths == len(table.rows) else InvalidResponseError
        raise error(source_id=SOURCE_ID, operation=operation, http_status=status)
    return ParsedItems(
        tuple(table.fields),
        tuple(by_key.values()),
        observed_at,
        scanned_at,
        len(table.rows),
        rejected,
    )
