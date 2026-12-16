"""Normalize current Umbral offers without writing source data."""

from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from hashlib import sha256
from typing import Self

import httpx

from quantcore.adapters.base import (
    HealthCheckResult,
    InstrumentCatalog,
    MarketDataAdapter,
    MarketRequest,
    SnapshotRequest,
    SnapshotResult,
)
from quantcore.adapters.umbral.client import UmbralClient
from quantcore.adapters.umbral.config import (
    ATTRIBUTION,
    ATTRIBUTION_URL,
    DOCUMENTATION,
    SOURCE_ID,
    UmbralSettings,
)
from quantcore.adapters.umbral.parser import ItemRow, ParsedItems, parse_items, verify_houses
from quantcore.core.enums import (
    Completeness,
    CoverageScope,
    DataPermission,
    DataQualityStatus,
    InstrumentType,
    MappingStatus,
    MarketDataType,
    ObservationState,
    ObservationTimeBasis,
    Operation,
    QualitySeverity,
    SnapshotStatus,
    SourceStatus,
    SourceType,
    VariantScope,
    VerificationStatus,
)
from quantcore.core.errors import ConfigurationError, InvalidResponseError
from quantcore.core.models import (
    AdapterCapabilities,
    DataProvenance,
    DataQualityIssue,
    DataSource,
    DataUsagePolicy,
    Instrument,
    InstrumentVariant,
    MarketOfferSnapshot,
    MarketSnapshot,
    SnapshotIdentity,
    SourceInstrumentMapping,
    SourceMarketMapping,
    SourceResponse,
)

_NAMESPACE = "wow-forever"
_SOURCE_TYPE = SourceType.INTERMEDIARY
_TERMS = f"{DOCUMENTATION}#terms"
# TASK-001 first verified the /items shape and documented source mapping on this date.
_REFERENCE_TIME = datetime(2026, 12, 15, 14, 13, 2, 629000, tzinfo=UTC)
_MARKET_PRICE_METHOD = "umbral-mkt-cheapest-15pct-units"


class UmbralMarketAdapter(MarketDataAdapter):
    def __init__(
        self,
        config: UmbralSettings | None = None,
        *,
        transport: httpx.BaseTransport | None = None,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self.config = config if config is not None else UmbralSettings()
        self._client = UmbralClient(self.config, transport=transport, clock=clock)
        self._source = DataSource(
            source_id=SOURCE_ID,
            source_key=SOURCE_ID,
            name="Umbral Market",
            source_type=_SOURCE_TYPE,
            status=SourceStatus.ACTIVE,
            base_url=str(self.config.base_url),
            documentation_url=DOCUMENTATION,
            terms_url=_TERMS,
            attribution=ATTRIBUTION,
            capabilities=AdapterCapabilities(
                data_types=frozenset({MarketDataType.OFFER_SNAPSHOT}),
                supports_snapshot=True,
                supports_catalog=True,
                requires_authentication=False,
            ),
            update_frequency=timedelta(hours=1),
            upstream_source_ids=("blizzard",),
        )
        self.market_mapping = SourceMarketMapping(
            source_id=SOURCE_ID,
            source_market_namespace=_NAMESPACE,
            source_market_id=str(self.config.house_id),
            source_region=self.config.region,
            source_market_mapping_id=f"umbral:{self.config.region}:{self.config.house_id}",
            market_segment_id=f"wow-forever:{self.config.region}:house:{self.config.house_id}",
            source_market_attributes={
                "set": self.config.source_set,
                "faction": self.config.faction,
                "ruleset": self.config.ruleset,
            },
            mapping_status=MappingStatus.UNVERIFIED,
            valid_from=_REFERENCE_TIME,
            evidence_reference=DOCUMENTATION,
        )
        self.usage_policy = DataUsagePolicy(
            usage_policy_id="umbral-current-offers:1",
            source_id=SOURCE_ID,
            dataset_scope="current-offers",
            policy_version="1",
            valid_from=_REFERENCE_TIME,
            terms_url=_TERMS,
            verification_status=VerificationStatus.PARTIAL,
            evidence_reference=(_TERMS,),
            normalized_storage_allowed=DataPermission.CONDITIONAL,
            statistical_analysis_allowed=DataPermission.CONDITIONAL,
            commercial_use_allowed=DataPermission.CONDITIONAL,
            attribution_required=True,
            restrictions=(
                f"{ATTRIBUTION} — {ATTRIBUTION_URL}",
                "Указывать ссылку на страницу предмета при публикации его цены.",
                "Перепродажа и публикация данных как собственного фида запрещены.",
                "Право на долгосрочный архив и обучение остаётся неизвестным.",
            ),
        )

    @property
    def source(self) -> DataSource:
        return self._source

    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def health_check(self) -> HealthCheckResult:
        payload, response = self._client.get(
            "houses",
            {"region": self.config.region},
            Operation.HEALTH_CHECK,
        )
        if response.http_status != 200:
            raise InvalidResponseError(
                source_id=SOURCE_ID,
                operation=Operation.HEALTH_CHECK,
                http_status=response.http_status,
            )
        verify_houses(payload, self.config)
        return HealthCheckResult(
            source_id=SOURCE_ID,
            source_type=_SOURCE_TYPE,
            checked_at=response.received_at,
            available=True,
        )

    def _read_items(
        self, request: MarketRequest, operation: Operation
    ) -> tuple[ParsedItems, SourceResponse]:
        if (
            request.market.source_id,
            request.market.source_market_namespace,
            request.market.source_region,
            request.market.source_market_id,
        ) != (SOURCE_ID, _NAMESPACE, self.config.region, str(self.config.house_id)):
            raise ConfigurationError(source_id=SOURCE_ID, operation=operation)
        payload, response = self._client.get(
            "items",
            {
                "region": self.config.region,
                "set": self.config.source_set,
                "faction": self.config.faction,
            },
            operation,
        )
        table = parse_items(payload, self.config, operation, response.http_status)
        return table, response.model_copy(
            update={
                "source_fields": table.fields,
                "source_snapshot_at": table.observed_at,
                "records_received": table.received,
                "records_rejected": table.rejected,
            }
        )

    def get_instruments(self, request: MarketRequest) -> InstrumentCatalog:
        table, response = self._read_items(request, Operation.GET_INSTRUMENTS)
        return _build_catalog(table, request.market, response)

    def fetch_snapshot(self, request: SnapshotRequest) -> SnapshotResult:
        table, response = self._read_items(request, Operation.FETCH_SNAPSHOT)
        market = request.market
        origin = DataProvenance(
            provenance_id=f"{response.response_id}:origin",
            source_id=SOURCE_ID,
            source_type=_SOURCE_TYPE,
            source_market_namespace=market.source_market_namespace,
            source_market_id=market.source_market_id,
            source_region=market.source_region,
            source_market_mapping_id=market.source_market_mapping_id,
            response_id=response.response_id,
            run_id=request.run_id,
            endpoint=response.endpoint,
            requested_at=response.requested_at,
            received_at=response.received_at,
            usage_policy_id=self.usage_policy.usage_policy_id,
            normalizer_version="umbral-items-1",
            domain_schema_version="1.0-draft",
            api_version=response.api_version,
            upstream_source_ids=("blizzard",),
            provider_processed_at=table.scanned_at,
        )
        completeness = _completeness(table, response)
        snapshot_id = (
            f"umbral:{self.config.region}:{self.config.house_id}:{table.observed_at.isoformat()}"
        )
        fingerprint = table.fingerprint(completeness)
        known = request.known_snapshot
        revision = 1
        if known is not None and known.snapshot_id == snapshot_id:
            if completeness == Completeness.COMPLETE and known.content_fingerprint == fingerprint:
                return SnapshotResult(
                    market=market,
                    source_type=_SOURCE_TYPE,
                    response=response,
                    usage_policy=self.usage_policy,
                    provenance=origin,
                    status=SnapshotStatus.NO_UPDATE,
                    previous_snapshot=SnapshotIdentity(
                        snapshot_id=known.snapshot_id,
                        revision=known.revision,
                        content_fingerprint=known.content_fingerprint,
                    ),
                )
            revision = known.revision + (known.content_fingerprint != fingerprint)

        partial = completeness == Completeness.PARTIAL
        snapshot = MarketSnapshot(
            snapshot_id=snapshot_id,
            revision=revision,
            content_fingerprint=fingerprint,
            source_id=SOURCE_ID,
            source_market_mapping_id=market.source_market_mapping_id,
            market_segment_id=market.market_segment_id,
            stream_key="umbral-items",
            coverage_scope=CoverageScope.FULL_MARKET,
            completeness=completeness,
            completeness_reason=(
                "Некорректные строки или частичный HTTP-ответ" if partial else None
            ),
            observed_at=table.observed_at,
            observation_time_basis=ObservationTimeBasis.SOURCE_BUCKET,
            provenance_id=origin.provenance_id,
        )
        catalog = _build_catalog(table, market, response)
        observations = tuple(
            _offer(row, mapping, snapshot, response)
            for row, mapping in zip(table.rows, catalog.mappings, strict=True)
        )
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
            else SnapshotStatus.NEW
            if observations
            else SnapshotStatus.EMPTY
        )
        return SnapshotResult(
            market=market,
            source_type=_SOURCE_TYPE,
            response=response,
            usage_policy=self.usage_policy,
            provenance=origin,
            status=status,
            snapshot=snapshot,
            catalog=catalog,
            observations=observations,
            quality_issues=issues,
        )


def _completeness(table: ParsedItems, response: SourceResponse) -> Completeness:
    if table.rejected or response.http_status == 206:
        return Completeness.PARTIAL
    return Completeness.COMPLETE


def _build_catalog(
    table: ParsedItems, market: SourceMarketMapping, response: SourceResponse
) -> InstrumentCatalog:
    instruments: dict[int, Instrument] = {}
    variants: list[InstrumentVariant] = []
    mappings: list[SourceInstrumentMapping] = []
    for row in table.rows:
        native_id = str(row.id)
        instrument_id = f"{_NAMESPACE}:item:{native_id}"
        existing = instruments.get(row.id)
        if existing is None or (row.bkey == "" and row.name is not None):
            instruments[row.id] = Instrument(
                instrument_id=instrument_id,
                instrument_type=InstrumentType.GAME_ITEM,
                namespace=_NAMESPACE,
                instrument_key=native_id,
                name=row.name,
                unit_of_measure="ITEM",
            )
        variant_id = None
        scope = VariantScope.UNKNOWN
        suffix = "unknown"
        if row.bkey is not None:
            scope = VariantScope.SPECIFIC if row.bkey else VariantScope.PLAIN
            suffix = sha256(row.bkey.encode()).hexdigest() if row.bkey else "plain"
            variant_id = f"{instrument_id}:umbral:{suffix}"
            variants.append(
                InstrumentVariant(
                    instrument_variant_id=variant_id,
                    instrument_id=instrument_id,
                    base_item_id=native_id,
                    variant_namespace=SOURCE_ID,
                    variant_key=suffix,
                    bonus_key=row.bkey,
                    suffix=row.sfx,
                )
            )
        mappings.append(
            SourceInstrumentMapping(
                source_instrument_mapping_id=f"umbral:{_NAMESPACE}:item:{native_id}:{suffix}",
                source_id=SOURCE_ID,
                source_instrument_namespace=_NAMESPACE,
                source_instrument_id=native_id,
                source_variant_scope=scope,
                source_bonus_key=row.bkey,
                instrument_id=instrument_id,
                instrument_variant_id=variant_id,
                mapping_status=MappingStatus.VERIFIED,
                valid_from=_REFERENCE_TIME,
                verified_at=response.received_at,
                verification_method="umbral-items-contract",
                evidence_reference=DOCUMENTATION,
            )
        )
    return InstrumentCatalog(
        market=market,
        source_type=_SOURCE_TYPE,
        instruments=tuple(instruments.values()),
        variants=tuple(variants),
        mappings=tuple(mappings),
        completeness=_completeness(table, response),
    )


def _offer(
    row: ItemRow,
    mapping: SourceInstrumentMapping,
    snapshot: MarketSnapshot,
    response: SourceResponse,
) -> MarketOfferSnapshot:
    state = ObservationState.OBSERVED
    if row.minp is None and row.mkt is None and row.med is None:
        if row.qty == 0 and row.n == 0:
            state = ObservationState.NO_ACTIVE_OFFERS
        elif row.qty is None and row.n is None:
            state = ObservationState.MISSING
    return MarketOfferSnapshot(
        source_id=SOURCE_ID,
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
        currency="wow-forever:COPPER",
        minimum_offer_price=row.minp,
        median_offer_price=row.med,
        provider_market_price=row.mkt,
        provider_market_price_definition=_MARKET_PRICE_METHOD if row.mkt is not None else None,
        listed_quantity=Decimal(row.qty) if row.qty is not None else None,
        active_listings_count=row.n,
        observation_state=state,
        data_quality_status=(
            DataQualityStatus.INCOMPLETE
            if state == ObservationState.MISSING
            else DataQualityStatus.VALID
        ),
        provenance_id=snapshot.provenance_id,
    )
