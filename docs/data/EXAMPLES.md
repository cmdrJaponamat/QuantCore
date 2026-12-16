# Сопоставление API и примеры моделей

Описания маршрутов проверены на документации поставщиков и результатах запросов TASK-001. Ниже нормализованные примеры с **демонстрационными значениями**, а не архив исходных ответов. Общие метаданные и ссылки происхождения могут сокращаться для наглядности. [Журнал проверки API](../research/API_VERIFICATION_REPORT.md)

## Первоначальный сегмент

- `Market` — WoW Forever, `GAME_AUCTION`, production. `MarketSegment` — версия Forever, EU, PvE (ruleset `normal`), Alliance, аукцион 111. Рынок регистрируется своим внутренним ID независимо от идентификаторов поставщиков.
- Umbral `/houses?region=eu` связывает `set=B`, `normal`, `alliance` и `house=111`. `/items?region=eu&set=B&faction=alliance` вернул дом 111. Это основание подтвердить mapping Umbral для MVP.
- TK `eu-2-111` — отдельный исходный ключ. `2` в ключе является частью маршрута поставщика. Сам по себе он не переносится в канонический ruleset. В TK следует сверять native house ID, регион, фракцию и `grp`, а не только `ruleset_name` или сходство цены. До подтверждения эквивалентности TK хранится своим потоком. [Umbral, текстовая спецификация](https://umbralmarket.com/forever/developers.txt) · [TK, правила ключей](https://auctionhouse.tk.gg/data/)

Подробное [сопоставление полей](SOURCE_FIELD_MAPPING.md) связывает эти примеры с наблюдавшимися контрактами.

## Пример WoW Forever

Сокращённая логическая запись текущего предложения с различимым базовым вариантом:

```json
{
  "example_status": "SYNTHETIC",
  "type": "MarketOfferSnapshot",
  "source_id": "umbral",
  "source_market_mapping_id": "umbral-forever-eu-111",
  "market_segment_id": "wow-forever-eu-pve-alliance-111",
  "source_instrument_mapping_id": "umbral-forever-item-2589-plain",
  "instrument_id": "wow-forever-item-2589",
  "instrument_variant_id": "wow-forever-item-2589-plain",
  "variant_scope": "PLAIN",
  "snapshot_id": "umbral-eu-111-20261215T140000Z",
  "snapshot_revision": 1,
  "observed_at": "2026-12-15T14:00:00Z",
  "observation_time_basis": "SOURCE_BUCKET",
  "published_at": null,
  "provider_processed_at": "2026-12-15T14:03:43Z",
  "received_at": "2026-12-15T14:14:00Z",
  "ingested_at": "2026-12-15T14:14:01Z",
  "available_at": "2026-12-15T14:14:01Z",
  "availability_basis": "LIVE_READY",
  "collection_mode": "LIVE",
  "currency": "wow-forever:COPPER",
  "price_basis": "PER_UNIT",
  "minimum_offer_price": "20",
  "median_offer_price": "27",
  "average_offer_price": null,
  "provider_market_price": "22",
  "provider_market_price_definition": "umbral-mkt-cheapest-15pct-units",
  "listed_quantity": "200",
  "active_listings_count": 14,
  "observation_state": "OBSERVED",
  "quality_status": "UNKNOWN",
  "revision": 1,
  "provenance_id": "example-umbral-source-response-items"
}
```

## Пример финансового рынка

Логическая spot-пара BTC/USDT условной площадки. Это пример внутреннего представления, не обещание параметров какой-либо биржи. В примере шаг цены `0.01`, шаг количества `0.00001`. Общие ссылки на source/segment/instrument/policy заданы соответствиями, как в примере WoW.

```json
{
  "example_status": "SYNTHETIC",
  "market_segment_id": "example-exchange-spot",
  "instrument_id": "example-exchange-btc-usdt",
  "currency": "crypto:USDT",
  "quantity_unit": "BTC",
  "illustrative_observations": [
    {
      "example_status": "SYNTHETIC",
      "type": "MarketBar",
      "timeframe": "1h",
      "open_time": "2026-12-15T13:00:00Z",
      "close_time": "2026-12-15T14:00:00Z",
      "open": "85000.00",
      "high": "85500.50",
      "low": "84990.00",
      "close": "85220.10",
      "volume": "12.34567",
      "quote_volume": null,
      "trades_count": 320,
      "aggregation_method": "VENUE_EXECUTED_TRADES",
      "is_closed": true,
      "available_at": "2026-12-15T14:00:04Z"
    },
    {
      "example_status": "SYNTHETIC",
      "type": "OrderBookSnapshot",
      "sequence_id": "94821",
      "observed_at": "2026-12-15T14:00:05Z",
      "bids": [{"price": "85219.90", "quantity": "0.01300"}],
      "asks": [{"price": "85220.10", "quantity": "0.02100"}],
      "completeness": "PARTIAL"
    },
    {
      "example_status": "SYNTHETIC",
      "type": "ExecutedTrade",
      "trade_id": "example-trade-1001",
      "external_trade_id": "1001",
      "executed_at": "2026-12-15T14:00:06Z",
      "received_at": "2026-12-15T14:00:07Z",
      "price": "85220.10",
      "quantity": "0.01234",
      "side": "BUY",
      "side_basis": "AGGRESSOR",
      "confirmation_basis": "VENUE_EXECUTION_FEED"
    }
  ]
}
```

Объём свечи, количество заявки и объём сделки имеют одинаковую единицу BTC, но разные значения и разные ключи. OHLCV относится к исполненным сделкам за интервал, книга и лот — к текущему предложению.

## История, лоты, качество и политика

Два закрытых наблюдения ниже имеют одну логическую идентичность, но разные версии и время доступности. На 15 декабря в 03:00 UTC запрос as-of увидит версию 1, в 15:00 UTC — версию 2. Незавершённый день имеет собственный ключ и явно ограниченное покрытие. Строки сокращены до полей, нужных для демонстрации. Политика в последнем примере вымышлена и не описывает разрешения какого-либо поставщика.

### Час, закрытый и открытый день, пересмотр

```json
[
  {
    "example_status": "SYNTHETIC",
    "case": "hourly",
    "type": "HistoricalPriceObservation",
    "source_id": "umbral",
    "market_segment_id": "wow-forever-eu-pve-alliance-111",
    "instrument_id": "wow-forever-item-2589",
    "stream_key": "umbral-variant-history",
    "resolution": "1h",
    "variant_scope": "PLAIN",
    "instrument_variant_id": "wow-forever-item-2589-plain",
    "period_start": "2026-12-15T13:00:00Z",
    "period_end": "2026-12-15T14:00:00Z",
    "received_at": "2026-12-15T14:10:00Z",
    "published_at": null,
    "available_at": "2026-12-15T14:10:00Z",
    "availability_basis": "CONSERVATIVE_RECEIPT",
    "period_status": "CLOSED",
    "is_final": null,
    "revision": 1,
    "currency": "wow-forever:COPPER",
    "price_metrics": {
      "minimum_offer_price": "19"
    },
    "quantity_metrics": {
      "listed_quantity": "123"
    },
    "observation_state": "OBSERVED",
    "aggregation_method": {
      "minimum_offer_price": "HOURLY_PROVIDER_MINIMUM",
      "listed_quantity": "HOURLY_PROVIDER_QUANTITY"
    },
    "collection_mode": "BACKFILL",
    "provenance_id": "example-hour"
  },
  {
    "example_status": "SYNTHETIC",
    "case": "closed_daily",
    "type": "HistoricalPriceObservation",
    "source_id": "umbral",
    "market_segment_id": "wow-forever-eu-pve-alliance-111",
    "instrument_id": "wow-forever-item-2589",
    "stream_key": "umbral-bulk-history",
    "resolution": "1d",
    "variant_scope": "BASE_ITEM_SERIES",
    "instrument_variant_id": null,
    "period_start": "2026-12-14T00:00:00Z",
    "period_end": "2026-12-15T00:00:00Z",
    "received_at": "2026-12-15T00:12:00Z",
    "published_at": null,
    "available_at": "2026-12-15T00:12:00Z",
    "availability_basis": "CONSERVATIVE_RECEIPT",
    "period_status": "CLOSED",
    "is_final": null,
    "revision": 1,
    "currency": "wow-forever:COPPER",
    "price_metrics": {
      "minimum_offer_price": "17"
    },
    "quantity_metrics": {
      "listed_quantity": "125.50"
    },
    "observation_state": "OBSERVED",
    "aggregation_method": {
      "minimum_offer_price": "MIN_OF_HOURLY_MINIMA",
      "listed_quantity": "MEAN_OF_HOURLY"
    },
    "collection_mode": "LIVE",
    "provenance_id": "example-day-rev-1"
  },
  {
    "example_status": "SYNTHETIC",
    "case": "open_daily",
    "type": "HistoricalPriceObservation",
    "source_id": "umbral",
    "market_segment_id": "wow-forever-eu-pve-alliance-111",
    "instrument_id": "wow-forever-item-2589",
    "stream_key": "umbral-bulk-history",
    "resolution": "1d",
    "variant_scope": "BASE_ITEM_SERIES",
    "instrument_variant_id": null,
    "period_start": "2026-12-15T00:00:00Z",
    "period_end": "2026-12-16T00:00:00Z",
    "received_at": "2026-12-15T14:10:00Z",
    "published_at": null,
    "available_at": "2026-12-15T14:10:00Z",
    "availability_basis": "CONSERVATIVE_RECEIPT",
    "period_status": "OPEN",
    "is_final": false,
    "revision": 1,
    "currency": "wow-forever:COPPER",
    "price_metrics": {
      "minimum_offer_price": "18"
    },
    "quantity_metrics": {
      "listed_quantity": "127.25"
    },
    "observation_state": "OBSERVED",
    "aggregation_method": {
      "minimum_offer_price": "MIN_OF_HOURLY_MINIMA",
      "listed_quantity": "MEAN_OF_HOURLY"
    },
    "collection_mode": "LIVE",
    "coverage_through": "2026-12-15T14:00:00Z",
    "provenance_id": "example-open-day"
  },
  {
    "example_status": "SYNTHETIC",
    "case": "revised_daily",
    "type": "HistoricalPriceObservation",
    "source_id": "umbral",
    "market_segment_id": "wow-forever-eu-pve-alliance-111",
    "instrument_id": "wow-forever-item-2589",
    "stream_key": "umbral-bulk-history",
    "resolution": "1d",
    "variant_scope": "BASE_ITEM_SERIES",
    "instrument_variant_id": null,
    "period_start": "2026-12-14T00:00:00Z",
    "period_end": "2026-12-15T00:00:00Z",
    "received_at": "2026-12-15T14:10:00Z",
    "published_at": null,
    "available_at": "2026-12-15T14:10:00Z",
    "availability_basis": "CONSERVATIVE_RECEIPT",
    "period_status": "CLOSED",
    "is_final": null,
    "revision": 2,
    "currency": "wow-forever:COPPER",
    "price_metrics": {
      "minimum_offer_price": "16"
    },
    "quantity_metrics": {
      "listed_quantity": "125.25"
    },
    "observation_state": "OBSERVED",
    "aggregation_method": {
      "minimum_offer_price": "MIN_OF_HOURLY_MINIMA",
      "listed_quantity": "MEAN_OF_HOURLY"
    },
    "collection_mode": "BACKFILL",
    "provenance_id": "example-day-rev-2"
  }
]
```

### Лот, глубина и оценка ликвидности

```json
[
  {
    "example_status": "SYNTHETIC",
    "case": "auction_listing",
    "type": "AuctionListing",
    "source_id": "example-github-mirror",
    "market_segment_id": "example-eu-house-113",
    "snapshot_id": "example-eu-house-113-items",
    "snapshot_revision": 1,
    "listing_id_scope": "ITEMS",
    "external_listing_id": "91001",
    "instrument_id": "wow-forever-item-2589",
    "variant_scope": "UNKNOWN",
    "quantity": "3",
    "currency": "wow-forever:COPPER",
    "bid_price": null,
    "buyout_price": {
      "amount": "50",
      "basis": "PER_LOT"
    },
    "unit_price": null,
    "time_left_category": "LONG",
    "observed_at": "2026-12-15T13:00:00Z",
    "received_at": "2026-12-15T13:05:00Z",
    "provenance_id": "example-lot-input"
  },
  {
    "example_status": "SYNTHETIC",
    "case": "offer_depth",
    "type": "OfferDepthSnapshot",
    "source_id": "auction-house-tk",
    "market_segment_id": null,
    "source_market_mapping_id": "tk-eu-2-111",
    "instrument_id": "wow-forever-item-2589",
    "variant_scope": "BASE_ITEM_SERIES",
    "snapshot_id": "example-tk-eu-2-111-book",
    "snapshot_revision": 1,
    "observed_at": "2026-12-15T14:00:00Z",
    "received_at": "2026-12-15T14:10:00Z",
    "currency": "wow-forever:COPPER",
    "levels": [
      {
        "price": "20",
        "available_quantity": "12",
        "listings_count": 2
      },
      {
        "price": "21",
        "available_quantity": "40",
        "listings_count": 9
      }
    ],
    "completeness": "PARTIAL",
    "reason": "EXCERPT_OF_TOP_N",
    "returned_depth": 2,
    "provenance_id": "example-tk-book-input"
  },
  {
    "example_status": "SYNTHETIC",
    "case": "estimated_liquidity",
    "type": "DerivedMarketMetric",
    "source_id": "auction-house-tk",
    "market_segment_id": null,
    "source_market_mapping_id": "tk-eu-2-111",
    "instrument_id": "wow-forever-item-2589",
    "upstream_source_ids": [
      "blizzard"
    ],
    "metric_name": "estimated_liquidity_units_over_window",
    "value": "34",
    "unit": "ITEM_PER_WINDOW",
    "metric_scope": "SOURCE_HOUSE",
    "observation_period": {
      "start": "2026-12-15T13:00:00Z",
      "end": "2026-12-15T14:00:00Z"
    },
    "calculation_method": "TK_INFERRED_SOLD_UNITS_PROXY",
    "methodology_version": "2",
    "quality_status": "SUSPECT",
    "metric_kind": "ESTIMATED",
    "provenance_id": "example-tk-flow"
  }
]
```

### Запуск, проблема качества и вымышленная политика

```json
[
  {
    "example_status": "SYNTHETIC",
    "case": "collection_run",
    "type": "CollectionRun",
    "run_id": "example-live-run",
    "source_id": "umbral",
    "market_segment_id": "wow-forever-eu-pve-alliance-111",
    "collection_type": "LIVE",
    "started_at": "2026-12-15T14:10:00Z",
    "finished_at": "2026-12-15T14:11:00Z",
    "status": "PARTIAL",
    "records_received": 10,
    "records_validated": 9,
    "records_saved": 7,
    "duplicate_count": 2,
    "rejected_count": 1,
    "schema_version": "1.0-draft",
    "error_details": [
      {
        "code": "REQUIRED_ITEM_ID_MISSING",
        "stage": "VALIDATION",
        "class": "ROW_REJECTED"
      }
    ]
  },
  {
    "example_status": "SYNTHETIC",
    "case": "quality_issue",
    "type": "DataQualityIssue",
    "issue_id": "example-invalid-row",
    "run_id": "example-live-run",
    "source_id": "umbral",
    "affected_entity": {
      "type": "SOURCE_ROW",
      "scope": "umbral-eu-111",
      "row_ordinal": 9
    },
    "issue_type": "REQUIRED_FIELD_MISSING",
    "severity": "ERROR",
    "detected_at": "2026-12-15T14:11:00Z",
    "details": {
      "field": "id",
      "action": "ROW_REJECTED"
    },
    "resolution_status": "OPEN"
  },
  {
    "example_status": "SYNTHETIC",
    "case": "usage_policy",
    "type": "DataUsagePolicy",
    "usage_policy_id": "fictional-policy-1",
    "source_id": "fictional-example-api",
    "policy_version": "1",
    "dataset_scope": "demo-auction",
    "verified_at": null,
    "terms_url": null,
    "verification_status": "UNVERIFIED",
    "raw_storage_allowed": "CONDITIONAL",
    "normalized_storage_allowed": "CONDITIONAL",
    "historical_archive_allowed": "UNKNOWN",
    "derived_data_allowed": "UNKNOWN",
    "statistical_analysis_allowed": "CONDITIONAL",
    "ml_training_allowed": "UNKNOWN",
    "commercial_use_allowed": "UNKNOWN",
    "redistribution_allowed": "PROHIBITED",
    "attribution_required": {
      "required": true,
      "display_text": "Fictional example only"
    },
    "allowed_retention_period": {
      "scope": [
        "RAW",
        "NORMALIZED"
      ],
      "duration": "P7D",
      "anchor": "FIRST_ACQUIRED_AT"
    },
    "evidence_reference": [
      "SYNTHETIC_RULE_NO_REAL_AUTHORIZATION"
    ],
    "restrictions": [
      "Fictional rule for test only"
    ],
    "deletion_scope": [
      "RAW",
      "NORMALIZED",
      "BACKUP_COPY"
    ]
  }
]
```
