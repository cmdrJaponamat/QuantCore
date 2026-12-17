"""Authorized reference vintages projected onto the TASK-028 research contract."""

from datetime import datetime

from quantcore.core.enums import MarketDataType
from quantcore.research.models import PriceObservation, PriceSeries, SeriesSpec
from quantcore.storage.base import StoredHistory
from quantcore.storage.policy import ConditionEvidence, StoragePermission, authorize


def reference_series(
    spec: SeriesSpec,
    vintages: tuple[StoredHistory, ...],
    *,
    as_of: datetime,
    evidence: tuple[ConditionEvidence, ...] = (),
) -> PriceSeries:
    """Preserve provider availability separately from the time of Silver ingestion."""
    if as_of.utcoffset() is None:
        raise ValueError("research_as_of_requires_timezone")
    if spec.price_semantics != "REFERENCE":
        raise ValueError("reference_series_requires_reference_semantics")
    points = []
    for vintage in vintages:
        row = vintage.observation
        if (
            row.data_type != MarketDataType.REFERENCE_HISTORY
            or row.instrument.instrument_id != spec.instrument_id
            or row.instrument.instrument_variant_id != spec.variant_id
            or row.instrument.source_id != spec.source_id
            or vintage.provenance.source_id != spec.source_id
            or vintage.usage_policy.source_id != spec.source_id
            or vintage.usage_policy.usage_policy_id != vintage.provenance.usage_policy_id
            or row.instrument.source_market_mapping_id
            != vintage.provenance.source_market_mapping_id
            or row.currency != spec.quote_currency
            or row.resolution != spec.timeframe
            or spec.price_metric not in row.price_metrics
            or row.aggregation_method.get(spec.price_metric) != spec.aggregation_method
            or row.observed_at is None
            or row.available_at is None
        ):
            raise ValueError("incompatible_reference_series")
        if vintage.available_at > as_of:
            continue
        expiry = authorize(
            vintage.usage_policy,
            (StoragePermission.STATISTICAL,),
            received_at=vintage.provenance.received_at,
            retention_started_at=vintage.provenance.retention_started_at,
            now=as_of,
            existing_expiry=vintage.expires_at,
            evidence=evidence,
        )
        points.append(
            PriceObservation(
                observed_at=row.observed_at,
                available_at=row.available_at,
                price=row.price_metrics[spec.price_metric],
                revision=row.revision,
                provenance_id=vintage.provenance.provenance_id,
                usage_policy_id=vintage.usage_policy.usage_policy_id,
                expires_at=expiry,
            )
        )
    return PriceSeries(spec=spec, observations=tuple(points))
