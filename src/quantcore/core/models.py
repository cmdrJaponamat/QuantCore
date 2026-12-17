"""The TASK-002 domain subset used by the first offer collector."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from enum import StrEnum
from typing import Annotated, Literal, Self

from pydantic import (
    AfterValidator,
    AwareDatetime,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    JsonValue,
    StrictBool,
    StrictBytes,
    StrictStr,
    StringConstraints,
    model_validator,
)

from quantcore.core.enums import (
    Completeness,
    CoverageScope,
    DataPermission,
    DataQualityStatus,
    InstrumentType,
    MappingStatus,
    MarketDataType,
    MarketType,
    ObservationState,
    ObservationTimeBasis,
    PriceBasis,
    PriceDomain,
    QualitySeverity,
    Resolution,
    SourceStatus,
    SourceType,
    VariantScope,
    VerificationStatus,
)

type Id = Annotated[str, StringConstraints(strict=True, pattern=r"^[^\s\x00-\x1f\x7f]+$")]
type Label = Annotated[str, StringConstraints(strict=True, strip_whitespace=True, min_length=1)]
type Count = Annotated[int, Field(strict=True, ge=0)]
type Revision = Annotated[int, Field(strict=True, ge=1)]
type HttpStatus = Annotated[int, Field(strict=True, ge=100, le=599)]


def _decimal_input(value: object) -> object:
    if isinstance(value, bool) or not isinstance(value, (Decimal, int, str)):
        raise ValueError("передайте Decimal, целое число или точную десятичную строку")
    return value


type SignedAmount = Annotated[Decimal, BeforeValidator(_decimal_input), Field(allow_inf_nan=False)]


type Amount = Annotated[Decimal, BeforeValidator(_decimal_input), Field(ge=0, allow_inf_nan=False)]


def _parse_instant(value: object) -> datetime:
    if isinstance(value, str):
        return datetime.fromisoformat(value)
    if isinstance(value, datetime):
        return value
    raise ValueError("ожидается datetime или строка ISO 8601 со смещением")


def _to_utc(value: datetime) -> datetime:
    return value.astimezone(UTC)


type Instant = Annotated[AwareDatetime, BeforeValidator(_parse_instant), AfterValidator(_to_utc)]


class DomainModel(BaseModel):
    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
        hide_input_in_errors=True,
        ser_json_bytes="base64",
        val_json_bytes="base64",
    )


class Market(DomainModel):
    market_id: Id
    market_type: MarketType
    name: Label
    platform: Id
    environment: Id
    metadata: dict[str, JsonValue] = Field(default_factory=dict)


class AuctionSegmentAttributes(DomainModel):
    game_version: Id
    region: Id
    ruleset: Id
    faction: Id
    auction_house: Id


class SpotSegmentAttributes(DomainModel):
    venue: Id


class MarketSegment(DomainModel):
    market_segment_id: Id
    market_id: Id
    segment_key: Id
    name: Label | None = None
    attributes: AuctionSegmentAttributes | SpotSegmentAttributes | None = None


class AdapterCapabilities(DomainModel):
    data_types: frozenset[MarketDataType]
    supports_snapshot: StrictBool
    supports_catalog: StrictBool
    requires_authentication: StrictBool
    history_resolutions: frozenset[Resolution] = frozenset()
    bar_resolutions: frozenset[Resolution] = frozenset()

    @property
    def supports_history(self) -> bool:
        return bool(self.history_resolutions)

    @property
    def supports_listings(self) -> bool:
        return MarketDataType.AUCTION_LISTING in self.data_types

    @property
    def supports_offer_depth(self) -> bool:
        return MarketDataType.OFFER_DEPTH in self.data_types

    @model_validator(mode="after")
    def check_capabilities(self) -> Self:
        if (
            bool(self.data_types & {MarketDataType.OFFER_HISTORY, MarketDataType.REFERENCE_HISTORY})
            != self.supports_history
        ):
            raise ValueError("история предложения требует указания доступных разрешений")
        if (MarketDataType.MARKET_BAR in self.data_types) != bool(self.bar_resolutions):
            raise ValueError("рыночные свечи требуют указания доступных разрешений")
        if (MarketDataType.OFFER_SNAPSHOT in self.data_types) != self.supports_snapshot:
            raise ValueError("признак снимков должен соответствовать наличию OFFER_SNAPSHOT")
        return self


class DataSource(DomainModel):
    source_id: Id
    source_key: Id
    name: Label
    source_type: SourceType
    capabilities: AdapterCapabilities
    status: SourceStatus
    base_url: Label | None = None
    documentation_url: Label | None = None
    terms_url: Label | None = None
    attribution: Label | None = None
    update_frequency: Annotated[timedelta, Field(gt=timedelta(0))] | None = None
    upstream_source_ids: tuple[Id, ...] = ()
    schema_version: Id | None = None


class _SourceMapping(DomainModel):
    source_id: Id
    mapping_status: MappingStatus
    valid_from: Instant
    valid_to: Instant | None = None
    verification_method: Label | None = None
    verified_at: Instant | None = None
    evidence_reference: Label | None = None

    @model_validator(mode="after")
    def check_evidence(self) -> Self:
        if self.valid_to is not None and self.valid_to <= self.valid_from:
            raise ValueError("valid_to должен быть позднее valid_from")
        if self.mapping_status == MappingStatus.VERIFIED and not all(
            (self.verification_method, self.verified_at, self.evidence_reference)
        ):
            raise ValueError("подтверждённое соответствие требует метода, времени и доказательства")
        return self


class SourceMarketMapping(_SourceMapping):
    source_market_mapping_id: Id
    source_market_namespace: Id
    source_market_id: Id
    market_segment_id: Id | None = None
    source_region: Id | None = None
    source_market_attributes: dict[str, JsonValue] = Field(default_factory=dict)

    @model_validator(mode="after")
    def check_target(self) -> Self:
        if self.mapping_status == MappingStatus.VERIFIED and self.market_segment_id is None:
            raise ValueError("подтверждённому соответствию требуется market_segment_id")
        return self


class Instrument(DomainModel):
    instrument_id: Id
    instrument_type: InstrumentType
    namespace: Id
    instrument_key: Id
    unit_of_measure: Id
    symbol: Label | None = None
    name: Label | None = None
    base_asset: Id | None = None
    quote_asset: Id | None = None
    price_domain: PriceDomain = Field(
        default=PriceDomain.POSITIVE, exclude_if=lambda value: value == PriceDomain.POSITIVE
    )
    metadata: dict[str, JsonValue] = Field(default_factory=dict)

    @model_validator(mode="after")
    def check_pair(self) -> Self:
        if self.instrument_type == InstrumentType.SPOT_PAIR and not (
            self.base_asset and self.quote_asset
        ):
            raise ValueError("у спотовой пары обязательны base_asset и quote_asset")
        return self


class InstrumentVariant(DomainModel):
    instrument_variant_id: Id
    instrument_id: Id
    variant_namespace: Id
    variant_key: Id
    base_item_id: Id | None = None
    bonus_key: StrictStr | None = None
    suffix: StrictStr | None = None


class SourceInstrumentMapping(_SourceMapping):
    source_instrument_mapping_id: Id
    source_instrument_namespace: Id
    source_instrument_id: Id
    source_variant_scope: VariantScope
    source_bonus_key: StrictStr | None = None
    source_market_mapping_id: Id | None = None
    instrument_id: Id | None = None
    instrument_variant_id: Id | None = None

    @model_validator(mode="after")
    def check_variant(self) -> Self:
        if self.source_variant_scope == VariantScope.PLAIN:
            if self.source_bonus_key != "":
                raise ValueError("обычный вариант требует пустой строки bonus key")
        elif self.source_variant_scope == VariantScope.SPECIFIC:
            if not self.source_bonus_key or not self.source_bonus_key.strip():
                raise ValueError("конкретный вариант требует непустого bonus key")
        elif self.source_bonus_key is not None or self.instrument_variant_id is not None:
            raise ValueError("в этом scope ключ и ID варианта отсутствуют")
        if self.instrument_variant_id is not None and self.instrument_id is None:
            raise ValueError("ID варианта требует ID базового инструмента")
        if self.mapping_status == MappingStatus.VERIFIED:
            if self.instrument_id is None:
                raise ValueError("подтверждённому соответствию требуется instrument_id")
            if (
                self.source_variant_scope in (VariantScope.PLAIN, VariantScope.SPECIFIC)
                and self.instrument_variant_id is None
            ):
                raise ValueError("подтверждённому варианту требуется instrument_variant_id")
        return self


class RetentionStart(StrEnum):
    RECEIVED_AT = "RECEIVED_AT"
    SOURCE_EVENT = "SOURCE_EVENT"


class DataUsagePolicy(DomainModel):
    usage_policy_id: Id
    source_id: Id
    dataset_scope: Id
    policy_version: Id
    valid_from: Instant
    valid_to: Instant | None = None
    terms_url: Label | None = None
    verified_at: Instant | None = None
    verification_status: VerificationStatus = VerificationStatus.UNVERIFIED
    evidence_reference: tuple[Label, ...] = ()
    restrictions: tuple[Label, ...] = ()
    allowed_retention_period: Annotated[timedelta, Field(gt=timedelta(0))] | None = None
    retention_start: RetentionStart = Field(
        default=RetentionStart.RECEIVED_AT,
        exclude_if=lambda value: value == RetentionStart.RECEIVED_AT,
    )
    retention_scope: Id | None = Field(default=None, exclude_if=lambda value: value is None)
    raw_storage_allowed: DataPermission = DataPermission.UNKNOWN
    normalized_storage_allowed: DataPermission = DataPermission.UNKNOWN
    historical_archive_allowed: DataPermission = DataPermission.UNKNOWN
    derived_data_allowed: DataPermission = DataPermission.UNKNOWN
    statistical_analysis_allowed: DataPermission = DataPermission.UNKNOWN
    ml_training_allowed: DataPermission = DataPermission.UNKNOWN
    commercial_use_allowed: DataPermission = DataPermission.UNKNOWN
    redistribution_allowed: DataPermission = DataPermission.UNKNOWN
    export_allowed: DataPermission = DataPermission.UNKNOWN
    attribution_required: StrictBool | None = None

    @model_validator(mode="after")
    def check_policy(self) -> Self:
        if self.valid_to is not None and self.valid_to <= self.valid_from:
            raise ValueError("valid_to должен быть позднее valid_from")
        if self.verification_status == VerificationStatus.VERIFIED and not (
            self.verified_at and self.evidence_reference
        ):
            raise ValueError("подтверждённой политике нужны время проверки и доказательства")
        return self


class SourceResponse(DomainModel):
    response_id: Id
    endpoint: Label
    requested_at: Instant
    received_at: Instant
    http_status: HttpStatus | None = None
    api_version: Id | None = None
    etag: Label | None = None
    source_fields: tuple[Id, ...] = ()
    source_snapshot_at: Instant | None = None
    request_duration: Annotated[timedelta, Field(ge=timedelta(0))] | None = None
    records_received: Count | None = None
    records_rejected: Count | None = None
    raw_checksum: Label | None = None
    raw_reference: Label | None = Field(default=None, repr=False)
    bronze_archive_id: (
        Annotated[str, StringConstraints(strict=True, pattern=r"^[a-f0-9]{64}$")] | None
    ) = None
    raw_body: StrictBytes | None = Field(default=None, repr=False)

    @model_validator(mode="after")
    def check_response(self) -> Self:
        if self.received_at < self.requested_at:
            raise ValueError("получение ответа предшествует запросу")
        if self.records_rejected is not None and (
            self.records_received is None or self.records_rejected > self.records_received
        ):
            raise ValueError("число отклонённых записей требует общего числа полученных записей")
        if self.raw_body is not None and self.raw_reference is not None:
            raise ValueError("передаётся тело ответа либо ссылка на него")
        if self.http_status == 304 and (self.raw_body is not None or self.raw_reference):
            raise ValueError("ответ 304 не содержит нового исходного тела")
        return self


class DataProvenance(DomainModel):
    provenance_id: Id
    source_id: Id
    source_type: SourceType
    source_market_namespace: Id
    source_market_id: Id
    source_region: Id | None = None
    source_market_mapping_id: Id
    response_id: Id
    run_id: Id | None = None
    endpoint: Label
    requested_at: Instant
    received_at: Instant
    usage_policy_id: Id
    normalizer_version: Id
    domain_schema_version: Id
    api_version: Id | None = None
    source_schema_version: Id | None = None
    upstream_source_ids: tuple[Id, ...] = ()
    raw_checksum: Label | None = None
    provider_processed_at: Instant | None = None
    retention_started_at: Instant | None = Field(
        default=None, exclude_if=lambda value: value is None
    )


class Price(DomainModel):
    amount: Amount
    currency: Id
    basis: PriceBasis


class SnapshotIdentity(DomainModel):
    snapshot_id: Id
    revision: Revision
    content_fingerprint: Id | None = None


class MarketSnapshot(SnapshotIdentity):
    source_id: Id
    source_market_mapping_id: Id
    market_segment_id: Id | None = None
    stream_key: Id
    coverage_scope: CoverageScope
    completeness: Completeness
    completeness_reason: Label | None = None
    external_snapshot_id: Id | None = None
    observed_at: Instant | None = None
    observation_time_basis: ObservationTimeBasis | None = None
    anchor_basis: Literal["SOURCE", "RESPONSE"] = "SOURCE"
    published_at: Instant | None = None
    provenance_id: Id

    @model_validator(mode="after")
    def check_anchor(self) -> Self:
        source_anchor = self.external_snapshot_id is not None or self.observed_at is not None
        if source_anchor != (self.anchor_basis == "SOURCE"):
            raise ValueError("основание снимка должно соответствовать наличию исходного якоря")
        if (self.observed_at is None) != (self.observation_time_basis is None):
            raise ValueError("время наблюдения и его основание задаются вместе")
        return self


class MarketOfferSnapshot(DomainModel):
    source_id: Id
    source_market_mapping_id: Id
    market_segment_id: Id | None = None
    snapshot_id: Id
    snapshot_revision: Revision
    source_instrument_mapping_id: Id
    instrument_id: Id | None = None
    instrument_variant_id: Id | None = None
    variant_scope: VariantScope
    observed_at: Instant | None = None
    received_at: Instant
    currency: Id
    price_basis: Literal[PriceBasis.PER_UNIT] = PriceBasis.PER_UNIT
    minimum_offer_price: Amount | None = None
    median_offer_price: Amount | None = None
    average_offer_price: Amount | None = None
    provider_market_price: Amount | None = None
    provider_market_price_definition: Id | None = None
    listed_quantity: Amount | None = None
    active_listings_count: Count | None = None
    observation_state: ObservationState
    data_quality_status: DataQualityStatus = DataQualityStatus.UNKNOWN
    provenance_id: Id

    @model_validator(mode="after")
    def check_offer(self) -> Self:
        if self.instrument_variant_id is not None and (
            self.instrument_id is None
            or self.variant_scope not in (VariantScope.PLAIN, VariantScope.SPECIFIC)
        ):
            raise ValueError("вариант требует базового инструмента и известного scope")
        if self.provider_market_price is not None and self.provider_market_price_definition is None:
            raise ValueError("поставщицкая цена требует определения метрики")
        prices = (
            self.minimum_offer_price,
            self.median_offer_price,
            self.average_offer_price,
            self.provider_market_price,
        )
        counts = (self.listed_quantity, self.active_listings_count)
        if self.observation_state == ObservationState.MISSING and any(
            value is not None for value in (*prices, *counts)
        ):
            raise ValueError("пропуск наблюдения не содержит цен и количества")
        if self.observation_state == ObservationState.NO_ACTIVE_OFFERS and (
            any(value is not None for value in prices)
            or any(value not in (None, 0) for value in counts)
        ):
            raise ValueError("при отсутствии предложения цены пусты, а счётчики не положительны")
        return self


class DataQualityIssue(DomainModel):
    issue_type: Id
    severity: QualitySeverity
    detected_at: Instant
    source_instrument_mapping_id: Id | None = None
