"""Shared metadata for bounded historical adapters."""

from datetime import UTC, datetime
from hashlib import sha256
from uuid import uuid4

from quantcore.adapters.base import InstrumentCatalog
from quantcore.core.enums import Completeness, InstrumentType, MappingStatus, VariantScope
from quantcore.core.models import (
    DataProvenance,
    DataSource,
    DataUsagePolicy,
    Instrument,
    SourceInstrumentMapping,
    SourceMarketMapping,
    SourceResponse,
)

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def spot_catalog(
    source: DataSource,
    market: SourceMarketMapping,
    pairs: tuple[tuple[str, str], ...],
) -> InstrumentCatalog:
    instruments = []
    mappings = []
    for symbol, source_id in pairs:
        base, quote = symbol.split("/")
        assert market.market_segment_id is not None
        instrument = Instrument(
            instrument_id=f"{market.market_segment_id}:{symbol}",
            instrument_type=InstrumentType.SPOT_PAIR,
            namespace=market.market_segment_id,
            instrument_key=symbol,
            symbol=symbol,
            base_asset=base,
            quote_asset=quote,
            unit_of_measure=base,
        )
        instruments.append(instrument)
        mappings.append(
            SourceInstrumentMapping(
                source_id=source.source_id,
                source_instrument_mapping_id=f"{market.source_market_mapping_id}:{symbol}",
                source_instrument_namespace=market.source_market_namespace,
                source_market_mapping_id=market.source_market_mapping_id,
                source_instrument_id=source_id,
                source_variant_scope=VariantScope.NOT_APPLICABLE,
                instrument_id=instrument.instrument_id,
                mapping_status=MappingStatus.UNVERIFIED,
                valid_from=EPOCH,
            )
        )
    return InstrumentCatalog(
        market=market,
        source_type=source.source_type,
        instruments=tuple(instruments),
        mappings=tuple(mappings),
        completeness=Completeness.COMPLETE,
    )


def dataset_identity(*parts: str) -> str:
    return sha256("\x00".join(parts).encode()).hexdigest()


def delivery(
    market: SourceMarketMapping,
    source: DataSource,
    policy: DataUsagePolicy,
    *,
    endpoint: str,
    checksum: str | None,
    started: datetime,
    received: datetime,
    run_id: str | None,
    records: int,
    http_status: int | None = None,
) -> tuple[SourceResponse, DataProvenance]:
    response = SourceResponse(
        response_id=uuid4().hex,
        endpoint=endpoint,
        requested_at=started,
        received_at=received,
        records_received=records,
        records_rejected=0,
        raw_checksum=checksum,
        http_status=http_status,
    )
    return response, DataProvenance(
        provenance_id=f"{source.source_id}:{response.response_id}",
        source_id=source.source_id,
        source_type=source.source_type,
        source_market_namespace=market.source_market_namespace,
        source_market_id=market.source_market_id,
        source_region=market.source_region,
        source_market_mapping_id=market.source_market_mapping_id,
        response_id=response.response_id,
        run_id=run_id,
        endpoint=endpoint,
        requested_at=started,
        received_at=received,
        usage_policy_id=policy.usage_policy_id,
        normalizer_version="1",
        domain_schema_version="1",
        source_schema_version=source.schema_version,
        raw_checksum=checksum,
    )
