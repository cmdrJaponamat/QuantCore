"""A deterministic auction-shaped source with explicitly synthetic provenance."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from enum import StrEnum

from pydantic import TypeAdapter

from quantcore.adapters.base import (
    HealthCheckResult,
    HistoricalPriceObservation,
    HistoryLimits,
    HistoryRequest,
    HistoryResult,
    InstrumentCatalog,
    MarketDataAdapter,
    MarketRequest,
    SnapshotRequest,
    SnapshotResult,
)
from quantcore.core.bars import BAR_PERIODS, aligned
from quantcore.core.enums import (
    AvailabilityBasis,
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
    Operation,
    PeriodStatus,
    QualitySeverity,
    Resolution,
    SnapshotStatus,
    SourceStatus,
    SourceType,
    VariantScope,
    VerificationStatus,
)
from quantcore.core.errors import AuthenticationError, ConfigurationError, SourceUnavailableError
from quantcore.core.models import (
    AdapterCapabilities,
    AuctionSegmentAttributes,
    DataProvenance,
    DataQualityIssue,
    DataSource,
    DataUsagePolicy,
    Instant,
    Instrument,
    InstrumentVariant,
    Market,
    MarketOfferSnapshot,
    MarketSegment,
    MarketSnapshot,
    SnapshotIdentity,
    SourceInstrumentMapping,
    SourceMarketMapping,
    SourceResponse,
)

_DEFAULT_TIME = datetime(2026, 12, 16, 12, tzinfo=UTC)
_FIXTURE_EPOCH = datetime(2020, 1, 1, tzinfo=UTC)
_SOURCE_ID = "synthetic-auction"
_SYNTHETIC = SourceType.SYNTHETIC
_HISTORY_PAGE_SIZE = 256
_INSTANT = TypeAdapter(Instant)


class SyntheticScenario(StrEnum):
    FULL = "FULL"
    EMPTY = "EMPTY"
    PARTIAL = "PARTIAL"
    TEMPORARY_ERROR = "TEMPORARY_ERROR"
    PERMANENT_ERROR = "PERMANENT_ERROR"


class SyntheticAdapter(MarketDataAdapter):
    """Keep simulated values fixed while allowing scenarios and clocks to change."""

    def __init__(
        self,
        *,
        scenario: SyntheticScenario = SyntheticScenario.FULL,
        observed_at: datetime = _DEFAULT_TIME,
        requested_at: datetime | None = None,
        received_at: datetime | None = None,
        share_offers: bool = False,
    ) -> None:
        self._scenario = scenario
        self._observed_at = _INSTANT.validate_python(observed_at)
        self._requested_at = (
            _INSTANT.validate_python(requested_at)
            if requested_at is not None
            else self._observed_at
        )
        self._received_at = (
            _INSTANT.validate_python(received_at)
            if received_at is not None
            else self._requested_at + timedelta(seconds=1)
        )
        self._deliveries = 0

        self.market = Market(
            market_id=_SOURCE_ID,
            market_type=MarketType.GAME_AUCTION,
            name="Synthetic Auction",
            platform="synthetic",
            environment="test",
        )
        self.segment = MarketSegment(
            market_segment_id="synthetic-01",
            market_id=self.market.market_id,
            segment_key="synthetic-01",
            attributes=AuctionSegmentAttributes(
                game_version="synthetic-v1",
                region="demo",
                ruleset="test",
                faction="demo",
                auction_house="01",
            ),
        )
        self.market_mapping = SourceMarketMapping(
            source_market_mapping_id="synthetic-market-01",
            source_id=_SOURCE_ID,
            source_market_namespace="synthetic-v1",
            source_market_id="01",
            source_region="demo",
            market_segment_id=self.segment.market_segment_id,
            mapping_status=MappingStatus.VERIFIED,
            verification_method="synthetic-fixture",
            verified_at=_FIXTURE_EPOCH,
            valid_from=_FIXTURE_EPOCH,
            evidence_reference="SYNTHETIC",
        )
        self.usage_policy = DataUsagePolicy(
            usage_policy_id="synthetic-policy-share-1" if share_offers else "synthetic-policy-1",
            source_id=_SOURCE_ID,
            dataset_scope="demo-auction",
            policy_version="1",
            valid_from=_FIXTURE_EPOCH,
            verified_at=_FIXTURE_EPOCH,
            verification_status=VerificationStatus.VERIFIED,
            evidence_reference=("SYNTHETIC",),
            raw_storage_allowed=DataPermission.ALLOWED,
            normalized_storage_allowed=DataPermission.ALLOWED,
            historical_archive_allowed=DataPermission.ALLOWED,
            derived_data_allowed=DataPermission.ALLOWED,
            statistical_analysis_allowed=DataPermission.ALLOWED,
            ml_training_allowed=DataPermission.ALLOWED,
            export_allowed=DataPermission.ALLOWED,
            redistribution_allowed=DataPermission.ALLOWED
            if share_offers
            else DataPermission.UNKNOWN,
            attribution_required=False,
        )

    @property
    def source(self) -> DataSource:
        return DataSource(
            source_id=_SOURCE_ID,
            source_key=_SOURCE_ID,
            name="Synthetic Auction",
            source_type=_SYNTHETIC,
            status=SourceStatus.ACTIVE,
            schema_version="1",
            capabilities=AdapterCapabilities(
                data_types=frozenset({MarketDataType.OFFER_SNAPSHOT}),
                supports_snapshot=True,
                supports_catalog=True,
                requires_authentication=False,
            ),
        )

    def _check_market(self, request: MarketRequest, operation: Operation) -> None:
        if request.market != self.market_mapping:
            raise ConfigurationError(source_id=_SOURCE_ID, operation=operation)

    def get_instruments(self, request: MarketRequest) -> InstrumentCatalog:
        self._check_market(request, Operation.GET_INSTRUMENTS)
        instruments = (
            Instrument(
                instrument_id="synthetic-item-1",
                instrument_type=InstrumentType.GAME_ITEM,
                namespace="synthetic-v1",
                instrument_key="1",
                name="Synthetic Cloth",
                unit_of_measure="ITEM",
            ),
            Instrument(
                instrument_id="synthetic-item-2",
                instrument_type=InstrumentType.GAME_ITEM,
                namespace="synthetic-v1",
                instrument_key="2",
                name="Synthetic Ring",
                unit_of_measure="ITEM",
            ),
        )
        cloth, ring = instruments
        variants = (
            InstrumentVariant(
                instrument_variant_id="synthetic-ring-plain",
                instrument_id=ring.instrument_id,
                base_item_id=ring.instrument_key,
                variant_namespace="synthetic-v1",
                variant_key="plain",
                bonus_key="",
            ),
            InstrumentVariant(
                instrument_variant_id="synthetic-ring-blue",
                instrument_id=ring.instrument_id,
                base_item_id=ring.instrument_key,
                variant_namespace="synthetic-v1",
                variant_key="blue",
                bonus_key="blue",
                suffix="Blue",
            ),
        )
        return InstrumentCatalog(
            market=request.market,
            source_type=_SYNTHETIC,
            instruments=instruments,
            variants=variants,
            completeness=Completeness.COMPLETE,
            mappings=(
                self._instrument_mapping(cloth, VariantScope.UNKNOWN),
                self._instrument_mapping(ring, VariantScope.PLAIN, variants[0]),
                self._instrument_mapping(ring, VariantScope.SPECIFIC, variants[1]),
            ),
        )

    def _instrument_mapping(
        self, instrument: Instrument, scope: VariantScope, variant: InstrumentVariant | None = None
    ) -> SourceInstrumentMapping:
        suffix = variant.variant_key if variant is not None else scope.value.lower()
        return SourceInstrumentMapping(
            source_instrument_mapping_id=f"synthetic-mapping-{instrument.instrument_key}-{suffix}",
            source_id=_SOURCE_ID,
            source_instrument_namespace="synthetic-v1",
            source_instrument_id=instrument.instrument_key,
            source_variant_scope=scope,
            source_bonus_key=variant.bonus_key if variant else None,
            source_market_mapping_id=self.market_mapping.source_market_mapping_id,
            instrument_id=instrument.instrument_id,
            instrument_variant_id=variant.instrument_variant_id if variant else None,
            mapping_status=MappingStatus.VERIFIED,
            verification_method="synthetic-fixture",
            verified_at=_FIXTURE_EPOCH,
            valid_from=_FIXTURE_EPOCH,
            evidence_reference="SYNTHETIC",
        )

    def health_check(self) -> HealthCheckResult:
        return HealthCheckResult(
            source_id=_SOURCE_ID,
            source_type=_SYNTHETIC,
            checked_at=self._received_at,
            available=self._scenario
            not in (
                SyntheticScenario.TEMPORARY_ERROR,
                SyntheticScenario.PERMANENT_ERROR,
            ),
        )

    def fetch_snapshot(self, request: SnapshotRequest) -> SnapshotResult:
        operation = Operation.FETCH_SNAPSHOT
        self._check_market(request, operation)
        if self._scenario == SyntheticScenario.TEMPORARY_ERROR:
            raise SourceUnavailableError(source_id=_SOURCE_ID, operation=operation)
        if self._scenario == SyntheticScenario.PERMANENT_ERROR:
            raise AuthenticationError(source_id=_SOURCE_ID, operation=operation)

        response, provenance = self._response(request)
        identity = SnapshotIdentity(
            snapshot_id=f"{_SOURCE_ID}:{self._observed_at.isoformat()}", revision=1
        )
        if request.known_snapshot == identity:
            return SnapshotResult(
                market=request.market,
                source_type=_SYNTHETIC,
                status=SnapshotStatus.NO_UPDATE,
                previous_snapshot=identity,
                response=response.model_copy(update={"records_received": 0, "records_rejected": 0}),
                provenance=provenance,
                usage_policy=self.usage_policy,
            )

        partial = self._scenario == SyntheticScenario.PARTIAL
        empty = self._scenario == SyntheticScenario.EMPTY
        snapshot = MarketSnapshot(
            snapshot_id=identity.snapshot_id,
            revision=identity.revision,
            source_id=_SOURCE_ID,
            source_market_mapping_id=request.market.source_market_mapping_id,
            market_segment_id=request.market.market_segment_id,
            stream_key="synthetic-offers",
            coverage_scope=CoverageScope.FULL_MARKET,
            completeness=Completeness.PARTIAL if partial else Completeness.COMPLETE,
            completeness_reason="пропущены две синтетические строки" if partial else None,
            external_snapshot_id=identity.snapshot_id,
            observed_at=self._observed_at,
            observation_time_basis=ObservationTimeBasis.SOURCE_TIMESTAMP,
            provenance_id=provenance.provenance_id,
        )
        catalog = self.get_instruments(request)
        observations = () if empty else self._offers(snapshot, response, catalog)
        issues = (
            (
                DataQualityIssue(
                    issue_type="PARTIAL_PAYLOAD",
                    severity=QualitySeverity.WARNING,
                    detected_at=response.received_at,
                ),
            )
            if partial
            else ()
        )
        status = (
            SnapshotStatus.PARTIAL
            if partial
            else SnapshotStatus.EMPTY
            if empty
            else SnapshotStatus.NEW
        )
        return SnapshotResult(
            market=request.market,
            source_type=_SYNTHETIC,
            status=status,
            snapshot=snapshot,
            response=response.model_copy(
                update={"records_received": len(observations), "records_rejected": 0}
            ),
            provenance=provenance,
            usage_policy=self.usage_policy,
            observations=observations,
            quality_issues=issues,
            catalog=catalog,
        )

    def _response(self, request: MarketRequest) -> tuple[SourceResponse, DataProvenance]:
        self._deliveries += 1
        delivery_scope = request.run_id or _SOURCE_ID
        response = SourceResponse(
            response_id=f"{delivery_scope}:{self._requested_at.isoformat()}:{self._deliveries}",
            endpoint="synthetic/snapshot",
            requested_at=self._requested_at,
            received_at=self._received_at,
        )
        provenance = DataProvenance(
            provenance_id=f"{response.response_id}:origin",
            source_id=_SOURCE_ID,
            source_type=_SYNTHETIC,
            source_market_namespace=request.market.source_market_namespace,
            source_market_id=request.market.source_market_id,
            source_region=request.market.source_region,
            source_market_mapping_id=request.market.source_market_mapping_id,
            response_id=response.response_id,
            run_id=request.run_id,
            endpoint=response.endpoint,
            requested_at=response.requested_at,
            received_at=response.received_at,
            source_schema_version="1",
            normalizer_version="1",
            domain_schema_version="1.0-draft",
            usage_policy_id=self.usage_policy.usage_policy_id,
        )
        return response, provenance

    def _offers(
        self, snapshot: MarketSnapshot, response: SourceResponse, catalog: InstrumentCatalog
    ) -> tuple[MarketOfferSnapshot, ...]:
        rows = (
            (Decimal("12"), Decimal("48"), None),
            (Decimal("104"), Decimal("6"), 3),
            (Decimal("125"), Decimal("2"), 2),
        )
        mappings = catalog.mappings
        if self._scenario == SyntheticScenario.PARTIAL:
            rows = rows[:1]
            mappings = mappings[:1]
        return tuple(
            MarketOfferSnapshot(
                source_id=snapshot.source_id,
                source_market_mapping_id=snapshot.source_market_mapping_id,
                market_segment_id=snapshot.market_segment_id,
                snapshot_id=snapshot.snapshot_id,
                snapshot_revision=snapshot.revision,
                source_instrument_mapping_id=mapping.source_instrument_mapping_id,
                instrument_id=mapping.instrument_id,
                instrument_variant_id=mapping.instrument_variant_id,
                variant_scope=mapping.source_variant_scope,
                observed_at=snapshot.observed_at,
                received_at=response.received_at,
                currency="synthetic:COPPER",
                minimum_offer_price=price,
                listed_quantity=quantity,
                active_listings_count=count,
                observation_state=ObservationState.OBSERVED,
                data_quality_status=DataQualityStatus.VALID,
                provenance_id=snapshot.provenance_id,
            )
            for mapping, (price, quantity, count) in zip(mappings, rows, strict=True)
        )


class SyntheticHistoryAdapter(SyntheticAdapter):
    """Deterministic historical fixture, opt-in independently of snapshot scenarios."""

    @property
    def source(self) -> DataSource:
        source = super().source
        caps = source.capabilities.model_copy(
            update={
                "history_resolutions": frozenset(BAR_PERIODS),
                "data_types": source.capabilities.data_types | {MarketDataType.OFFER_HISTORY},
            }
        )
        return source.model_copy(update={"capabilities": caps})

    def history_limits(
        self, data_type: MarketDataType, resolution: Resolution
    ) -> HistoryLimits | None:
        if data_type != MarketDataType.OFFER_HISTORY:
            return None
        return HistoryLimits(max_records=_HISTORY_PAGE_SIZE, server_time_range=True)

    def fetch_history(self, request: HistoryRequest) -> HistoryResult:
        operation = Operation.FETCH_HISTORY
        self._check_market(request, operation)
        if self._scenario == SyntheticScenario.TEMPORARY_ERROR:
            raise SourceUnavailableError(source_id=_SOURCE_ID, operation=operation)
        if self._scenario == SyntheticScenario.PERMANENT_ERROR:
            raise AuthenticationError(source_id=_SOURCE_ID, operation=operation)
        step = BAR_PERIODS[request.resolution]
        count = (request.period_end - request.period_start) // step
        if (
            request.instrument not in self.get_instruments(request).mappings
            or not aligned(request.period_start, request.resolution)
            or not aligned(request.period_end, request.resolution)
            or count > min(request.limit or _HISTORY_PAGE_SIZE, _HISTORY_PAGE_SIZE)
            or request.cursor is not None
        ):
            raise ConfigurationError(source_id=_SOURCE_ID, operation=operation)
        response, provenance = self._response(request)
        response = response.model_copy(update={"endpoint": "/synthetic/history"})
        provenance = provenance.model_copy(update={"endpoint": response.endpoint})
        rows = []
        for index in range(count):
            start = request.period_start + step * index
            if (
                start > response.received_at
                or self._scenario == SyntheticScenario.EMPTY
                or (index % 2 and self._scenario == SyntheticScenario.PARTIAL)
            ):
                continue
            end = start + step
            opened = end > response.received_at
            rows.append(
                HistoricalPriceObservation(
                    instrument=request.instrument,
                    period_start=start,
                    period_end=end,
                    resolution=request.resolution,
                    currency="COPPER",
                    price_metrics={
                        "minimum_offer_price": Decimal(1000 + (start - _FIXTURE_EPOCH) // step % 97)
                    },
                    quantity_metrics={"listed_quantity": Decimal(10)},
                    aggregation_method={
                        "minimum_offer_price": "synthetic-period-minimum",
                        "listed_quantity": "synthetic-period-listed",
                    },
                    observation_state=ObservationState.OBSERVED,
                    period_status=PeriodStatus.OPEN if opened else PeriodStatus.CLOSED,
                    is_final=not opened,
                    revision=1,
                    available_at=response.received_at,
                    availability_basis=AvailabilityBasis.CONSERVATIVE_RECEIPT,
                )
            )
        return HistoryResult(
            market=request.market,
            source_type=_SYNTHETIC,
            request=request,
            response=response.model_copy(
                update={"records_received": len(rows), "records_rejected": 0}
            ),
            usage_policy=self.usage_policy,
            provenance=provenance,
            observations=tuple(rows),
            completeness=Completeness.COMPLETE if len(rows) == count else Completeness.PARTIAL,
        )
