"""Decode the documented single-item history into offer aggregates."""

from datetime import UTC, datetime

from pydantic import TypeAdapter, ValidationError

from quantcore.adapters.base import HistoricalPriceObservation, HistoryRequest
from quantcore.core.bars import BAR_PERIODS, aligned
from quantcore.core.enums import AvailabilityBasis, ObservationState, PeriodStatus, Resolution
from quantcore.core.models import Amount

_PERIODS = {
    Resolution.HOURLY: ("7d", 7 * 24),
    Resolution.DAILY: ("30d", 30),
}
_AMOUNT = TypeAdapter(Amount)
_PRICE_FIELDS = {
    "minp": "minimum_offer_price",
    "mkt": "provider_market_price",
    "med": "median_offer_price",
}
_COLUMNS = {"ts", "qty", *_PRICE_FIELDS}


def profile(resolution: Resolution) -> tuple[str, int]:
    return _PERIODS[resolution]


def decode_history(
    payload: object, request: HistoryRequest, received: datetime, provider_period: str
) -> tuple[tuple[str, ...], tuple[HistoricalPriceObservation, ...], int, int, int]:
    if not isinstance(payload, dict) or (
        payload.get("region") != request.market.source_region
        or type(payload.get("house")) is not int
        or str(payload["house"]) != request.market.source_market_id
        or type(payload.get("item")) is not int
        or str(payload["item"]) != request.instrument.source_instrument_id
        or payload.get("bkey") != (request.instrument.source_bonus_key or "")
        or payload.get("period") != provider_period
        or payload.get("res") != request.resolution.value
    ):
        raise ValueError("unexpected historical feed identity")
    fields, points = payload.get("fields"), payload.get("points")
    if (
        not isinstance(fields, list)
        or not all(isinstance(field, str) for field in fields)
        or len(fields) != len(set(fields))
        or not _COLUMNS <= set(fields)
        or not isinstance(points, list)
        or len(points) > profile(request.resolution)[1] + 1
    ):
        raise ValueError("unexpected historical feed columns or size")

    rejected = 0
    rows = []
    step = BAR_PERIODS[request.resolution]
    previous = None
    for point in points:
        if not isinstance(point, list) or len(point) != len(fields):
            rejected += 1
            continue
        row = dict(zip(fields, point, strict=True))
        try:
            if type(row["ts"]) is not int:
                raise ValueError("invalid historical timestamp")
            start = datetime.fromtimestamp(row["ts"], UTC)
        except (ValueError, OverflowError, OSError):
            rejected += 1
            continue
        if previous is not None and start <= previous:
            raise ValueError("unordered or duplicate source intervals")
        previous = start
        if not request.period_start <= start < request.period_end:
            continue
        end = start + step
        try:
            if not aligned(start, request.resolution) or start > received:
                raise ValueError("unavailable source interval")
            prices = {
                name: _AMOUNT.validate_python(row[key]) if row[key] is not None else None
                for key, name in _PRICE_FIELDS.items()
            }
            quantity = _AMOUNT.validate_python(row["qty"]) if row["qty"] is not None else None
            if all(value is None for value in prices.values()) and quantity is None:
                raise ValueError("no observation in interval")
            method = f"umbral-item-history:{request.resolution.value}"
            rows.append(
                HistoricalPriceObservation(
                    instrument=request.instrument,
                    period_start=start,
                    period_end=end,
                    resolution=request.resolution,
                    currency="COPPER",
                    price_metrics=prices,
                    quantity_metrics={"listed_quantity": quantity},
                    aggregation_method={
                        name: f"{method}:{name}" for name in (*prices, "listed_quantity")
                    },
                    observation_state=ObservationState.OBSERVED,
                    period_status=PeriodStatus.OPEN if received < end else PeriodStatus.CLOSED,
                    is_final=False if received < end else None,
                    revision=1,
                    available_at=received,
                    availability_basis=AvailabilityBasis.CONSERVATIVE_RECEIPT,
                )
            )
        except (ValueError, ValidationError):
            rejected += 1
    return tuple(fields), tuple(rows), len(points), len(points) - len(rows), rejected
