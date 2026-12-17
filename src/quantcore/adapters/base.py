"""Synchronous interfaces and response contracts for market adapters."""

from abc import ABC, abstractmethod
from datetime import timedelta
from typing import Annotated, Literal, Self

from pydantic import Field, StrictBool, model_validator

from quantcore.core.bars import BAR_PERIODS, MarketBar, aligned
from quantcore.core.enums import (
    AvailabilityBasis,
    Completeness,
    DataPermission,
    MarketDataType,
    ObservationState,
    Operation,
    PeriodStatus,
    Resolution,
    SnapshotStatus,
    SourceType,
)
from quantcore.core.errors import UnsupportedOperationError
from quantcore.core.models import (
    AdapterCapabilities,
    Amount,
    Count,
    DataProvenance,
    DataQualityIssue,
    DataSource,
    DataUsagePolicy,
    DomainModel,
    Id,
    Instant,
    Instrument,
    InstrumentVariant,
    MarketOfferSnapshot,
    MarketSnapshot,
    Revision,
    SignedAmount,
    SnapshotIdentity,
    SourceInstrumentMapping,
    SourceMarketMapping,
    SourceResponse,
)


class MarketRequest(DomainModel):
    market: SourceMarketMapping
    run_id: Id | None = None


class InstrumentCatalog(DomainModel):
    market: SourceMarketMapping
    source_type: SourceType
    instruments: tuple[Instrument, ...]
    variants: tuple[InstrumentVariant, ...] = ()
    mappings: tuple[SourceInstrumentMapping, ...]
    completeness: Completeness

    @model_validator(mode="after")
    def check_references(self) -> Self:
        instruments = {item.instrument_id for item in self.instruments}
        variants = {item.instrument_variant_id: item.instrument_id for item in self.variants}
        if len(instruments) != len(self.instruments) or len(variants) != len(self.variants):
            raise ValueError("ID инструментов и вариантов должны быть уникальны в каталоге")
        if not set(variants.values()) <= instruments:
            raise ValueError("каталог варианта должен содержать базовый инструмент")
        mappings = {item.source_instrument_mapping_id for item in self.mappings}
        if len(mappings) != len(self.mappings):
            raise ValueError("ID исходных соответствий должны быть уникальны в каталоге")
        for mapping in self.mappings:
            if (
                mapping.source_id != self.market.source_id
                or mapping.source_market_mapping_id
                not in (None, self.market.source_market_mapping_id)
                or mapping.instrument_id not in instruments | {None}
                or (
                    mapping.instrument_variant_id is not None
                    and (
                        mapping.instrument_variant_id not in variants
                        or variants[mapping.instrument_variant_id] != mapping.instrument_id
                    )
                )
            ):
                raise ValueError("соответствие каталога относится к другому рынку или инструменту")
        return self


class SnapshotRequest(MarketRequest):
    known_snapshot: SnapshotIdentity | None = None


class HistoryLimits(DomainModel):
    max_records: Count = Field(ge=1)
    recent_intervals: Count | None = Field(default=None, ge=1)
    server_time_range: StrictBool
    cursor_pagination: StrictBool = False
    min_request_interval: timedelta | None = Field(default=None, ge=timedelta(0))
    revisits_intervals: StrictBool = False
    closed_weekdays: frozenset[Annotated[int, Field(ge=0, le=6)]] = frozenset()


class HistoryRequest(MarketRequest):
    data_type: Literal[MarketDataType.OFFER_HISTORY, MarketDataType.REFERENCE_HISTORY] = Field(
        default=MarketDataType.OFFER_HISTORY,
        exclude_if=lambda value: value == MarketDataType.OFFER_HISTORY,
    )
    instrument: SourceInstrumentMapping
    period_start: Instant
    period_end: Instant
    resolution: Resolution
    limit: Count | None = Field(default=None, ge=1)
    cursor: Id | None = Field(default=None, max_length=512)

    @model_validator(mode="after")
    def check_scope(self) -> Self:
        if self.period_end <= self.period_start:
            raise ValueError("период запроса должен иметь положительную длину")
        if (
            self.instrument.source_id != self.market.source_id
            or self.instrument.source_market_mapping_id
            not in (None, self.market.source_market_mapping_id)
        ):
            raise ValueError("история запрошена для инструмента другого рынка или источника")
        return self


class MarketBarRequest(MarketRequest):
    symbol: Id
    timeframe: Resolution
    limit: Count = Field(ge=1)
    start: Instant | None = None
    end: Instant | None = None
    include_open: StrictBool = False
    cursor: Id | None = Field(default=None, max_length=512)

    @model_validator(mode="after")
    def check_range(self) -> Self:
        if (self.start is None) != (self.end is None) or (
            self.start is not None
            and self.end is not None
            and (
                self.start >= self.end
                or not aligned(self.start, self.timeframe)
                or not aligned(self.end, self.timeframe)
            )
        ):
            raise ValueError("задайте обе границы периода UTC по таймфрейму")
        return self


class HistoricalPriceObservation(DomainModel):
    """Historical metrics with explicit offer or reference semantics."""

    data_type: Literal[MarketDataType.OFFER_HISTORY, MarketDataType.REFERENCE_HISTORY] = Field(
        default=MarketDataType.OFFER_HISTORY,
        exclude_if=lambda value: value == MarketDataType.OFFER_HISTORY,
    )

    instrument: SourceInstrumentMapping
    period_start: Instant
    period_end: Instant
    resolution: Resolution
    currency: Id
    price_metrics: dict[Id, SignedAmount | None] = Field(default_factory=dict)
    quantity_metrics: dict[Id, Amount | None] = Field(default_factory=dict)
    aggregation_method: dict[Id, Id] = Field(default_factory=dict)
    observation_state: ObservationState
    period_status: PeriodStatus
    is_final: StrictBool | None = None
    revision: Revision
    observed_at: Instant | None = None
    published_at: Instant | None = None
    available_at: Instant | None = None
    availability_basis: AvailabilityBasis = AvailabilityBasis.UNKNOWN
    version_evidence: Id | None = Field(default=None, exclude_if=lambda value: value is None)
    version_sha256: Id | None = Field(default=None, exclude_if=lambda value: value is None)

    @model_validator(mode="after")
    def check_period(self) -> Self:
        if self.period_end <= self.period_start:
            raise ValueError("период наблюдения должен иметь положительную длину")
        if self.period_status == PeriodStatus.OPEN and self.is_final is not False:
            raise ValueError("открытый период требует is_final=false")
        if (self.available_at is None) != (self.availability_basis == AvailabilityBasis.UNKNOWN):
            raise ValueError("время доступности требует явного основания")
        if self.availability_basis == AvailabilityBasis.SOURCE_VERSION_PUBLISHED and (
            self.published_at is None or self.available_at != self.published_at
        ):
            raise ValueError("доступность по версии источника требует времени её публикации")
        if (
            self.period_status == PeriodStatus.CLOSED
            and self.available_at is not None
            and self.available_at < self.period_end
        ):
            raise ValueError("закрытый агрегат не доступен до конца периода")
        if self.price_metrics.keys() & self.quantity_metrics.keys():
            raise ValueError("цена и количество не могут использовать одно имя метрики")
        reference = self.data_type == MarketDataType.REFERENCE_HISTORY
        if not reference and any(
            value is not None and value < 0 for value in self.price_metrics.values()
        ):
            raise ValueError("цена предложения не может быть отрицательной")
        if reference and (
            self.quantity_metrics
            or len(self.price_metrics) != 1
            or self.price_metrics.keys() != self.aggregation_method.keys()
            or self.period_status != PeriodStatus.CLOSED
            or self.is_final is not True
            or self.observed_at is None
            or self.available_at is None
            or self.version_evidence is None
            or self.version_sha256 is None
            or self.observation_state == ObservationState.NO_ACTIVE_OFFERS
            or (next(iter(self.price_metrics.values())) is None)
            != (self.observation_state == ObservationState.MISSING)
            or self.availability_basis
            not in (
                AvailabilityBasis.SOURCE_VERSION_PUBLISHED,
                AvailabilityBasis.SOURCE_VERSION_DATE_BOUND,
            )
        ):
            raise ValueError(
                "справочный курс требует отдельной семантики и подтверждённого выпуска"
            )
        if (
            self.availability_basis == AvailabilityBasis.SOURCE_VERSION_DATE_BOUND
            and self.published_at is not None
        ):
            raise ValueError("граница даты не является точным временем публикации")
        metrics = self.price_metrics | self.quantity_metrics
        if any(
            value is not None and key not in self.aggregation_method
            for key, value in metrics.items()
        ):
            raise ValueError("историческая метрика требует определения агрегации")
        if self.observation_state == ObservationState.MISSING and any(
            value is not None for value in metrics.values()
        ):
            raise ValueError("пропуск истории не содержит значений")
        if self.observation_state == ObservationState.NO_ACTIVE_OFFERS and (
            any(value is not None for value in self.price_metrics.values())
            or any(value not in (None, 0) for value in self.quantity_metrics.values())
        ):
            raise ValueError(
                "отсутствие предложения несовместимо с ценами или положительным объёмом"
            )
        return self


class AdapterResult(DomainModel):
    market: SourceMarketMapping
    source_type: SourceType
    response: SourceResponse
    usage_policy: DataUsagePolicy
    provenance: DataProvenance
    quality_issues: tuple[DataQualityIssue, ...] = ()

    @model_validator(mode="after")
    def check_origin(self) -> Self:
        provenance = self.provenance
        market = self.market
        response = self.response
        if (
            self.usage_policy.source_id != market.source_id
            or provenance.source_id != market.source_id
            or provenance.source_type != self.source_type
            or provenance.source_market_namespace != market.source_market_namespace
            or provenance.source_market_id != market.source_market_id
            or provenance.source_region != market.source_region
            or provenance.source_market_mapping_id != market.source_market_mapping_id
            or provenance.response_id != response.response_id
            or provenance.endpoint != response.endpoint
            or provenance.requested_at != response.requested_at
            or provenance.received_at != response.received_at
            or provenance.api_version != response.api_version
            or provenance.raw_checksum != response.raw_checksum
            or provenance.usage_policy_id != self.usage_policy.usage_policy_id
        ):
            raise ValueError("происхождение, рынок, политика и метаданные ответа должны совпадать")
        if response.raw_body is not None or response.raw_reference is not None:
            policy = self.usage_policy
            if (
                policy.raw_storage_allowed != DataPermission.ALLOWED
                or response.received_at < policy.valid_from
                or (policy.valid_to is not None and response.received_at >= policy.valid_to)
            ):
                raise ValueError("передача исходного ответа требует действующего явного разрешения")
        return self


class SnapshotResult(AdapterResult):
    status: SnapshotStatus
    snapshot: MarketSnapshot | None = None
    observations: tuple[MarketOfferSnapshot, ...] = ()
    previous_snapshot: SnapshotIdentity | None = None
    catalog: InstrumentCatalog | None = None

    @model_validator(mode="after")
    def check_snapshot(self) -> Self:
        if self.status == SnapshotStatus.NO_UPDATE:
            if (
                self.snapshot is not None
                or self.observations
                or self.catalog is not None
                or self.previous_snapshot is None
            ):
                raise ValueError("NO_UPDATE содержит ссылку на известную версию без нового снимка")
            return self

        snapshot = self.snapshot
        if snapshot is None or self.previous_snapshot is not None:
            raise ValueError("результату требуется собственный снимок")
        if self.response.http_status == 304:
            raise ValueError("ответ 304 допустим только для NO_UPDATE")
        if (
            snapshot.anchor_basis == "RESPONSE"
            and snapshot.snapshot_id != self.response.response_id
        ):
            raise ValueError("при отсутствии исходного якоря ID снимка равен ID ответа")
        if (
            snapshot.source_id != self.market.source_id
            or snapshot.source_market_mapping_id != self.market.source_market_mapping_id
            or snapshot.market_segment_id != self.market.market_segment_id
            or snapshot.provenance_id != self.provenance.provenance_id
        ):
            raise ValueError("снимок относится к другому рынку или происхождению")

        if self.status == SnapshotStatus.PARTIAL:
            if snapshot.completeness == Completeness.COMPLETE:
                raise ValueError("частичный результат не может быть полным")
        else:
            if snapshot.completeness != Completeness.COMPLETE:
                raise ValueError("NEW и EMPTY требуют полного снимка в запрошенном охвате")
            if (self.status == SnapshotStatus.EMPTY) != (not self.observations):
                raise ValueError("EMPTY соответствует полному снимку без наблюдений")

        mappings = None
        if self.catalog is not None:
            if self.catalog.market != self.market or self.catalog.source_type != self.source_type:
                raise ValueError("каталог относится к другому рынку или источнику")
            mappings = {item.source_instrument_mapping_id: item for item in self.catalog.mappings}
        for offer in self.observations:
            if (
                offer.source_id != snapshot.source_id
                or offer.source_market_mapping_id != snapshot.source_market_mapping_id
                or offer.market_segment_id != snapshot.market_segment_id
                or offer.snapshot_id != snapshot.snapshot_id
                or offer.snapshot_revision != snapshot.revision
                or offer.observed_at != snapshot.observed_at
                or offer.received_at != self.response.received_at
                or offer.provenance_id != self.provenance.provenance_id
            ):
                raise ValueError("наблюдение относится к другой версии снимка")
            if mappings is not None:
                mapping = mappings.get(offer.source_instrument_mapping_id)
                if mapping is None or (
                    offer.instrument_id,
                    offer.instrument_variant_id,
                    offer.variant_scope,
                ) != (
                    mapping.instrument_id,
                    mapping.instrument_variant_id,
                    mapping.source_variant_scope,
                ):
                    raise ValueError("наблюдение не согласовано с каталогом")
        return self


class HistoryResult(AdapterResult):
    request: HistoryRequest
    observations: tuple[HistoricalPriceObservation, ...]
    completeness: Completeness
    next_cursor: Id | None = Field(
        default=None, max_length=512, exclude_if=lambda value: value is None
    )

    @property
    def status(self) -> SnapshotStatus:
        if not self.observations and not self.response.records_rejected:
            return SnapshotStatus.EMPTY
        return (
            SnapshotStatus.NEW
            if self.completeness == Completeness.COMPLETE
            else SnapshotStatus.PARTIAL
        )

    @model_validator(mode="after")
    def check_history(self) -> Self:
        if self.request.market != self.market:
            raise ValueError("история относится к другому рынку")
        if self.request.run_id != self.provenance.run_id:
            raise ValueError("история относится к другому запуску")
        rows = self.observations
        if len({row.period_start for row in rows}) != len(rows) or (
            self.request.limit is not None and len(rows) > self.request.limit
        ):
            raise ValueError("историческая страница превышает лимит или содержит повтор интервала")
        if any(
            row.instrument != self.request.instrument
            or row.data_type != self.request.data_type
            or (
                row.data_type == MarketDataType.REFERENCE_HISTORY
                and row.available_at > self.response.received_at
            )
            or row.resolution != self.request.resolution
            or row.period_start < self.request.period_start
            or row.period_end > self.request.period_end
            or not aligned(row.period_start, row.resolution)
            or row.period_end - row.period_start != BAR_PERIODS[row.resolution]
            or (
                row.observed_at is not None
                and not row.period_start <= row.observed_at < row.period_end
            )
            or (
                row.available_at is not None
                and row.availability_basis
                in (AvailabilityBasis.LIVE_READY, AvailabilityBasis.CONSERVATIVE_RECEIPT)
                and row.available_at < self.response.received_at
            )
            for row in self.observations
        ):
            raise ValueError("наблюдение не соответствует запрошенному интервалу или инструменту")
        return self


class MarketBarResult(AdapterResult):
    status: SnapshotStatus
    symbol: Id
    timeframe: Resolution
    observations: tuple[MarketBar, ...]
    catalog: InstrumentCatalog
    next_cursor: Id | None = Field(
        default=None, max_length=512, exclude_if=lambda value: value is None
    )

    @model_validator(mode="after")
    def check_bars(self) -> Self:
        status = self.status
        rows = self.observations
        if (
            status == SnapshotStatus.NO_UPDATE
            or (status == SnapshotStatus.EMPTY and rows)
            or (status == SnapshotStatus.NEW and not rows)
            or self.catalog.market != self.market
            or self.catalog.source_type != self.source_type
            or self.market.market_segment_id is None
            or len(self.catalog.instruments) != 1
        ):
            raise ValueError("несогласованный результат получения свечей")
        item = self.catalog.instruments[0]
        variants = {variant.instrument_variant_id for variant in self.catalog.variants}
        if (
            item.symbol != self.symbol
            or len({bar.open_time for bar in rows}) != len(rows)
            or len({bar.series_dimensions for bar in rows}) > 1
            or (
                (self.response.raw_body is not None or self.response.raw_reference is not None)
                and any(bar.inputs for bar in rows)
            )
            or any(
                bar.provenance != self.provenance
                or bar.market_segment_id != self.market.market_segment_id
                or bar.timeframe != self.timeframe
                or bar.instrument_id != item.instrument_id
                or bar.quote_currency != item.quote_asset
                or bar.price_domain != item.price_domain
                or bar.volume_unit not in (None, item.unit_of_measure)
                or bar.instrument_variant_id not in variants | {None}
                or bar.price_semantics is None
                or bar.revision is not None
                or bar.expires_at is not None
                for bar in rows
            )
        ):
            raise ValueError("свечи должны соответствовать инструменту и запросу")
        return self


class HealthCheckResult(DomainModel):
    source_id: Id
    source_type: SourceType
    checked_at: Instant
    available: StrictBool


class MarketDataAdapter(ABC):
    """Require source metadata. Optional operations have consistent failure defaults."""

    guards_transport_requests = False
    history_identity: str | None = None

    @property
    @abstractmethod
    def source(self) -> DataSource: ...

    def get_capabilities(self) -> AdapterCapabilities:
        return self.source.capabilities

    def history_limits(
        self, data_type: MarketDataType, resolution: Resolution
    ) -> HistoryLimits | None:
        return None

    def get_instruments(self, request: MarketRequest) -> InstrumentCatalog:
        raise UnsupportedOperationError(
            source_id=self.source.source_id, operation=Operation.GET_INSTRUMENTS
        )

    def fetch_snapshot(self, request: SnapshotRequest) -> SnapshotResult:
        raise UnsupportedOperationError(
            source_id=self.source.source_id, operation=Operation.FETCH_SNAPSHOT
        )

    def fetch_history(self, request: HistoryRequest) -> HistoryResult:
        raise UnsupportedOperationError(
            source_id=self.source.source_id, operation=Operation.FETCH_HISTORY
        )

    def fetch_bars(self, request: MarketBarRequest) -> MarketBarResult:
        raise UnsupportedOperationError(
            source_id=self.source.source_id, operation=Operation.FETCH_BARS
        )

    def health_check(self) -> HealthCheckResult:
        raise UnsupportedOperationError(
            source_id=self.source.source_id, operation=Operation.HEALTH_CHECK
        )
