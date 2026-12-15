# Сопоставление API и примеры моделей

Описания маршрутов проверены на документации поставщиков и результатах запросов TASK-001. Ниже нормализованные примеры с **демонстрационными значениями**, а не архив исходных ответов. Общие метаданные и ссылки происхождения могут сокращаться для наглядности. [Журнал проверки API](research/API_VERIFICATION_REPORT.md)

## Первоначальный сегмент

- `Market` — WoW Forever, `GAME_AUCTION`, production. `MarketSegment` — версия Forever, EU, PvE (ruleset `normal`), Alliance, аукцион 111. Рынок регистрируется своим внутренним ID независимо от идентификаторов поставщиков.
- Umbral `/houses?region=eu` связывает `set=B`, `normal`, `alliance` и `house=111`. `/items?region=eu&set=B&faction=alliance` вернул дом 111. Это основание подтвердить mapping Umbral для MVP.
- TK `eu-2-111` — отдельный исходный ключ. `2` в ключе является частью маршрута поставщика. Сам по себе он не переносится в канонический ruleset. В TK следует сверять native house ID, регион, фракцию и `grp`, а не только `ruleset_name` или сходство цены. До подтверждения эквивалентности TK хранится своим потоком. [Umbral, текстовая спецификация](https://umbralmarket.com/forever/developers.txt) · [TK, правила ключей](https://auctionhouse.tk.gg/data/)

## Сопоставление подтверждённых полей

| Маршрут и вход | Нормализованное значение |
| --- | --- |
| Umbral `/items`, `house region set faction` | `SourceMarketMapping`. Umbral set хранится как исходный атрибут. |
| Umbral `/items`, `rows` и `fields` | Декодирование по именам полей, а не по жёстким индексам. `id` относится к пространству WoW Forever, `bkey/sfx` сохраняются как признаки варианта. Пустая строка `bkey` в документированном variant-aware ответе — базовый вариант. При отсутствии поля или неизвестном коде scope `UNKNOWN`. `cls`, `sub`, `q`, `ilvl`, `req` могут дополнять справочник с происхождением. |
| Umbral `/items`, `minp med mkt qty n` | `MarketOfferSnapshot`. `minp` — минимальная цена выкупа за единицу, `med` — медиана поставщика, `mkt` — средняя цена самых дешёвых 15% выставленных **единиц**. Храним `provider_market_price_definition` со ссылкой на методику Umbral, не заполняем `average_offer_price` для всего рынка. Точный способ выбора пограничной доли и её округления не реконструируем без спецификации. `qty` — выставленные единицы, `n` — лоты, цены в copper за единицу. [API Umbral](https://umbralmarket.com/forever/developers) · [Определение market value](https://umbralmarket.com/forever/us) |
| Umbral `ts`, `scanned`, `ref_ts`, `tsm_ts` | `ts` — временной якорь предоставляемого среза с точностью поставщика. В TASK-001 наблюдалась часовая отметка. `scanned` — время получения/считывания посредником, отдельно от публикации и часов QuantCore. `ref_ts` и `tsm_ts` относятся к дополнительным данным и не подменяют время среза. |
| Umbral `/history?region=eu&house=111`, `days[] + items{}` | `HistoricalPriceObservation`, `1d`, `BASE_ITEM_SERIES`. Предел запроса — до 90 дней с текущим. Выборка обусловлена предметами из последнего снимка аукциона, без разреза по вариантам. Способ включения данных отдельных вариантов вне явно описанной выборки не предполагается. Отсутствие ID не свидетельствует, что предмет отсутствовал во всех предыдущих днях. |
| Umbral дневной `[minp,mkt,med,qty]` | `minp` — минимум почасовых минимумов. `mkt`, `med` и `qty` — усреднённые значения почасовых наблюдений каждой метрики. Среднее от медиан сохраняет собственную агрегацию и не является медианой всех единиц за день. Текущее значение дня считается открытым при незавершённом интервале. Обновляемая выдача допускает новые версии. Факт отдельных поздних исправлений закрытых дней в TASK-001 не проверялся. |
| Umbral `/history`, null в ячейке и отсутствующие позиции | Поставщик описывает явную null-ячейку как отсутствие лотов по его серии. Сохраняем исходную метку в наблюдении, а отсутствие предложения атрибутируем источнику и только данному охвату. При неизвестной полноте сканов состояние остаётся `MISSING` с причиной `UNVERIFIED_NO_LISTINGS`, без подстановки нулей. Для подтверждённого пустого скана возможно `NO_ACTIVE_OFFERS`. Пропуск даты/позиции, отсутствие предмета по условию выборки и обрыв запроса — разные причины `MISSING`. [Umbral, история](https://umbralmarket.com/forever/developers) |
| Umbral `/history/{id}`, `res`, `points[]`, `bkey` | Отдельный поток variant-aware наблюдений. `24h/7d` даёт `1h`, `30d/all` даёт `1d` по документации. Сохраняем фактическое `bkey` ответа, границы из `ts` и `res`, пропуски между точками отмечаем отдельно. Данные не переносятся между вариантами или bulk без доказанного совпадения scope и расчёта. |
| TK `/api/m/{key}` и item `series/daily` | Раздельные определения котировок предложения. `ask` — цена предложения, `listed` — выставленные единицы, `listings` — лоты. Дневные значения с колонками `open/high/low/close` остаются историей предложения по методике TK, объём `vol` имеет расчётную семантику. Это `HistoricalPriceObservation` с именованными показателями, а не `MarketBar` по сделкам. |
| TK item `book, bookMore, bookT` | `OfferDepthSnapshot` с уровнями `[price, units, auctions]` и временем `bookT` в миллисекундах, если доступно. До 60 уровней. При `bookMore > 0` полнота `PARTIAL` с причиной `TOP_N`. Верхняя часть книги предложения не даёт bid-стороны. [Поля TK](https://auctionhouse.tk.gg/data/) |
| TK `trades, sold, sure, method` и Umbral `sold_per_day, sale_rate, avg_sale` | `DerivedMarketMetric` с разделением методов. У TK `sure` — результат классификации провайдера по изменениям снимков, даже если API называет его подтверждённым. У Umbral перечисленные показатели идут из TSM в региональном scope; `sold_per_day` описан как средний показатель одного дома в этом регионе, а не конкретного EU 111. Сохраняем источник, метод, период и неопределённые поля, где методика не раскрыта. |
| Сторонний GitHub-образец исходных лотов | Два маршрута/файла — два компонента снимка, с отдельной идентичностью HTTP и охватом. В commodities `unit_price` за единицу. В items `bid` и `buyout` относятся к полному лоту, если источник гарантирует такую базу, с nullable значениями. `quantity` и `time_left` не означают исполнение или точный срок. `id` лота ограничен источником и домом, область ID разных компонентов не объединяется автоматически. [Проверенные структуры](research/API_VERIFICATION_REPORT.md) |
| TK `/api/recipes` | Отдельный справочник `id, prof, item, qty, r` с выходом и реагентами. Цена крафта может в будущем ссылаться на рецепты и снимки как производная величина. В TASK-002 расчёт не выполняется. |

## Пример WoW Forever

Сокращённая логическая запись текущего предложения с различимым базовым вариантом:

```json
{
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
  "quality_status": "UNASSESSED",
  "revision": 1,
  "provenance_id": "example-umbral-source-response-items"
}
```

Дневная строка bulk имеет `variant_scope=BASE_ITEM_SERIES`, `instrument_variant_id=null`, `resolution=1d` и ключ потока, отличный от текущего снимка. Для окна 15 декабря границы `2026-12-15T00:00:00Z` и `2026-12-16T00:00:00Z`. Если запрос сделан в 14:14 UTC, `period_status=OPEN`, `is_final=false`. Например, `qty="127.25"` означает среднее количества по часам, a `minp="18"` — минимум по наблюдённым часам. Состояние такого дневного агрегата может быть `OBSERVED` при `period_status=OPEN`. При последующем пересмотре того же окна меняется версия, а исходные значения и времена остаются прослеживаемыми. Для предыдущего дня `CLOSED` и `is_final=null` допустимы одновременно. Без сведений о публикации конкретной версии, полученной через backfill, её историческая доступность остаётся неизвестной.

Один лот с `quantity="3"`, `buyout_price={"amount":"50","basis":"PER_LOT"}` и `bid_price=null` сохраняет выкуп 50 copper на лот. Цена единицы `50/3` выводится из этих чисел только с явными правилами точности. Другой лот с документированным `unit_price="17"` и `quantity="3"` имеет 51 copper за лот при расчёте по той же цене. Появление и исчезновение любого из лотов меняет состояние предложения.

## Пример финансового рынка

Логическая spot-пара BTC/USDT условной площадки. Это пример внутреннего представления, не обещание параметров какой-либо биржи. В примере шаг цены `0.01`, шаг количества `0.00001`. Общие ссылки на source/segment/instrument/policy заданы соответствиями, как в примере WoW.

```json
{
  "market_segment_id": "example-exchange-spot",
  "instrument_id": "example-exchange-btc-usdt",
  "currency": "crypto:USDT",
  "quantity_unit": "BTC",
  "illustrative_observations": [
    {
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
      "type": "OrderBookSnapshot",
      "sequence_id": "94821",
      "observed_at": "2026-12-15T14:00:05Z",
      "bids": [{"price": "85219.90", "quantity": "0.01300"}],
      "asks": [{"price": "85220.10", "quantity": "0.02100"}],
      "completeness": "PARTIAL"
    },
    {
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
