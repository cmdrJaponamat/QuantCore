"""Explicit, read-only smoke check. No market data is written to disk."""

from datetime import UTC, datetime
from itertools import islice
from time import perf_counter

from pydantic_settings import SettingsError

from quantcore.adapters.base import SnapshotRequest
from quantcore.adapters.umbral import UmbralMarketAdapter
from quantcore.adapters.umbral.config import ATTRIBUTION, ATTRIBUTION_URL
from quantcore.config import Settings
from quantcore.core.errors import AdapterError


def main() -> int:
    try:
        if not Settings().network_enabled(True):
            print("NETWORK_DISABLED")
            return 2
        adapter = UmbralMarketAdapter()
    except (ValueError, SettingsError, AdapterError):
        print("Некорректная конфигурация Umbral. Проверьте переменные QUANTCORE_UMBRAL_*.")
        return 2

    config = adapter.config
    endpoint = f"items?region={config.region}&set={config.source_set}&faction={config.faction}"
    print(f"{ATTRIBUTION} — {ATTRIBUTION_URL}")
    print(f"Endpoint: {endpoint}")
    started_at = datetime.now(UTC)
    start = perf_counter()
    try:
        with adapter:
            result = adapter.fetch_snapshot(SnapshotRequest(market=adapter.market_mapping))
    except AdapterError as error:
        print(f"Начало проверки UTC: {started_at.isoformat()}")
        print(
            f"Umbral smoke check — {type(error).__name__}, HTTP {error.http_status or '—'}, "
            f"{perf_counter() - start:.3f} с"
        )
        return 1
    elapsed = perf_counter() - start

    response = result.response
    snapshot = result.snapshot
    request_duration = response.request_duration
    network_time = request_duration.total_seconds() if request_duration else 0.0
    print(f"HTTP: {response.http_status}, состояние: {result.status}")
    print(f"Запрос UTC: {response.requested_at.isoformat()}")
    print(f"Снимок UTC: {snapshot.observed_at if snapshot else '—'}")
    print(
        f"Получено: {response.records_received}, нормализовано: {len(result.observations)}, "
        f"отклонено: {response.records_rejected}"
    )
    print(
        f"HTTP: {network_time:.3f} с, декодирование и нормализация: "
        f"{max(elapsed - network_time, 0):.3f} с"
    )
    if result.catalog is not None:
        mappings = {
            mapping.source_instrument_mapping_id: mapping for mapping in result.catalog.mappings
        }
        priced_offers = (
            offer for offer in result.observations if offer.minimum_offer_price is not None
        )
        for offer in islice(priced_offers, 3):
            item_id = mappings[offer.source_instrument_mapping_id].source_instrument_id
            print(
                f"Предмет {item_id}, минимум {offer.minimum_offer_price} copper за единицу, "
                f"предложение {offer.listed_quantity}. {ATTRIBUTION_URL}/item/{item_id}"
            )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
