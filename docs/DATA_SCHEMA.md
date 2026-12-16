# Логическая модель рыночных данных

TASK-002 · Версия логической схемы `1.0-draft` · Основание: TASK-001, коммит `fce6b58`. Это контракт семантики и идентичности. Типы ниже не задают Python-классы, формат файлов и физические таблицы.

- [Пополевое сопоставление Umbral и TK](data/SOURCE_FIELD_MAPPING.md) и [синтетические примеры](data/EXAMPLES.md)
- [Идентичность, версии и происхождение](data/DATA_IDENTIFICATION.md)
- [Временная семантика](data/TIME_SEMANTICS.md) и [политика использования](data/DATA_USAGE_POLICY.md)
- [Решение ADR-002](decisions/ADR-002-market-data-models.md)
- [Проверенные структуры API](research/API_VERIFICATION_REPORT.md)

## Соглашения о типах

`Id` — непрозрачный внутренний идентификатор. Внешние ключи сохраняются строками и интерпретируются в пространстве исходного источника. `Instant` — UTC timestamp с явным смещением при обмене. `Decimal` — точное десятичное значение. `Count` — целое неотрицательное. Суффикс `?` обозначает необязательное значение. Перечисленные поля обязательны, если явно не помечены иначе. Идентификаторы, перечисления и числовые величины имеют собственные типы в будущем коде. `metadata?` и исходные атрибуты дополняют объект, а поля идентичности, времени, денежных величин и покрытия определяются явно.

## Справочники и соответствия

| Сущность | Ключи | Поля и смысл |
| --- | --- | --- |
| `Market` | PK `market_id: Id`. Естественная уникальность `platform + environment` для зарегистрированной площадки. | `market_type` — `GAME_AUCTION`, `CRYPTO_EXCHANGE`, `STOCK_EXCHANGE`, `COMMODITY_EXCHANGE`, `MARKETPLACE`. `name: str`, `platform: str` устойчивый ключ оператора или продукта, `environment: str` например production/test, `metadata?`. |
| `MarketSegment` | PK `market_segment_id: Id`, FK `market_id`. Естественная уникальность `market_id + segment_key`. | `segment_key: str` — внутренний устойчивый ключ, `name?`, `attributes` типизированы по виду рынка. Для WoW — версия игры, регион, ruleset, фракция и устойчивый идентификатор аукциона внутри площадки. Для финансовых площадок — например spot и юрисдикция, если она разделяет книгу заявок. Переименование не меняет идентичность. |
| `DataSource` | PK `source_id: Id`, устойчивый уникальный `source_key: str`. | `name`, `source_type` — API площадки, посредник, набор данных или сканы, `base_url?`, `documentation_url?`, `terms_url?`, `attribution?`, `capabilities` по наборам данных и операциям, `update_frequency?` как документированная или наблюдённая частота, `schema_version?` текущая известная, `status` — `ACTIVE/UNVERIFIED/INACTIVE`, `upstream_source_ids` со ссылками на источники, если известны. Umbral и TK оба ссылаются на Blizzard для аукционных наблюдений. Метрики TSM в ответах Umbral имеют отдельное происхождение. |
| `SourceMarketMapping` | PK `source_market_mapping_id: Id`. Естественный ключ `source_id + source_market_namespace + source_region + source_market_id + valid_from`. | `source_id`, `market_segment_id: Id?`, `source_market_namespace: str`, `source_market_id: str`, `source_region: str?`, `source_market_attributes?`, `mapping_status`, `verification_method?`, `verified_at: Instant?`, `evidence_reference?`, `valid_from: Instant`, `valid_to: Instant?`. Пространство исходного рынка включает версию игры или тип площадки, если это влияет на уникальность. Отсутствие региона допустимо для документированно нерегионального пространства. |
| `Instrument` | PK `instrument_id: Id`. Уникальность `namespace + instrument_key`. | `instrument_type` (например `GAME_ITEM`, `SPOT_PAIR`, `SECURITY`), `namespace: str`, `instrument_key: str`, `symbol?`, `name?`, `base_asset?`, `quote_asset?`, `unit_of_measure`, `metadata?`. У пары base/quote обязательны. Идентичность игры включает версию, идентичность биржевой пары учитывает площадку и тип рынка до доказанной эквивалентности. Шаги хранятся по инструменту в сегменте и периоду действия. |
| `InstrumentVariant` | PK `instrument_variant_id: Id`, FK `instrument_id`. Уникальность `instrument_id + variant_namespace + variant_key`. | Для WoW сохраняются `base_item_id: str` из паспорта инструмента, `bonus_key: str?`, `suffix: str?`, `variant_namespace: str`, `variant_key: str`, подтверждённые характеристики. Для подтверждённого простого предмета `bonus_key=""`. Неизвестный бонус `null` не создаёт общую запись варианта. Непроверенные ключи варианта остаются в пространстве поставщика. Суффикс-строка сам по себе имени ключа не заменяет. |
| `SourceInstrumentMapping` | PK `source_instrument_mapping_id: Id`. Естественный ключ `source_id + source_instrument_namespace + source_instrument_id + source_variant_scope + valid_from`. | `source_id`, `source_instrument_namespace`, `source_instrument_id: str`, `source_variant_scope` со значением бонуса при известном, `instrument_id: Id?`, `instrument_variant_id: Id?`, `source_market_mapping_id: Id?` при локальной уникальности символов, `mapping_status`, `verification_method?`, `verified_at?`, `evidence_reference?`, `valid_from`, `valid_to?`. Для локальных ID namespace включает исходный рынок. |

Статусы сопоставления — `UNVERIFIED`, `VERIFIED`, `AMBIGUOUS`, `RETIRED`. Для `VERIFIED` нужны ссылка на доказательство, метод, время и целевой ID. Для одного исходного ключа интервалы подтверждённых соответствий не перекрываются. Исходная запись может оставаться привязанной к неподтверждённому соответствию, с пустым внутренним ID. Она недоступна для объединённой канонической выборки до верификации. Похожее название, суффикс или один общий тикер недостаточны.

## Специализированные типы наблюдений

Общий контекст применяется через композицию и включает `source_id`, `source_market_mapping_id`, `market_segment_id?`, `instrument_id?`, `instrument_variant_id?`, `source_instrument_mapping_id?`, временные отметки, `provenance_id`, `revision`, `quality_status`. Для наблюдений инструмента требуется его исходная идентичность. Внутренние ID допускают отсутствие лишь при неподтверждённом mapping. Для варианта есть явный scope:

| Scope | Значение |
| --- | --- |
| `NOT_APPLICABLE` | Класс инструмента без вариантности. |
| `PLAIN` | Источник подтвердил базовый вариант. У Umbral пустой `bkey` в variant-aware маршруте имеет эту документированную семантику. |
| `SPECIFIC` | Известный исходный ключ варианта, внутренний вариант при подтверждённой привязке. |
| `BASE_ITEM_SERIES` | Источник вернул ряд по базовому ID без размерности варианта. Это отдельная область выборки. Способ включения вариантов отмечается как неизвестный, если документация его не фиксирует. |
| `UNKNOWN` | Где вариантность применима, но поставщик не передал достаточных сведений. |

Для каждой семьи свой тип полезной нагрузки:

| Сущность | Обязательные поля помимо контекста | Необязательные поля и ограничения |
| --- | --- | --- |
| `MarketSnapshot` | `snapshot_id`, `source_id`, исходный рынок, `stream_key`, временной якорь, `coverage_scope`, `completeness`, ссылка на происхождение | Внешний идентификатор снимка или точное `observed_at?`. Дочерние строки фиксируют конкретную версию снимка через `snapshot_id` и ссылку на его ревизию. Отбор инструментов и полнота доставки учитываются отдельно. |
| `MarketOfferSnapshot` | `snapshot_id`, инструмент, scope, `currency`, `price_basis=PER_UNIT`, `observation_state` | `minimum_offer_price?`, `median_offer_price?`, `average_offer_price?`, `provider_market_price?` со ссылкой на `provider_market_price_definition`, `listed_quantity?`, `active_listings_count?`. Последние два означают доступное предложение, количество и число лотов соответственно. |
| `HistoricalPriceObservation` | инструмент, scope, `period_start`, `period_end`, `resolution`, `currency`, `aggregation_method` по метрике, `observation_state`, `period_status` | `price metrics?`, `quantity metrics?`, `expected_samples?`, `actual_samples?`, `is_final: bool?`. Допускаются `1h`, `1d` и будущие длительности с зафиксированным выравниванием. |
| `AuctionListing` | `snapshot_id`, `external_listing_id`, инструмент, `currency` | `quantity?`, `unit_price?`, `total_price?`, `bid_price?`, `buyout_price?`, `time_left_category?`. Bid и buyout имеют свою базу `PER_UNIT/PER_LOT`. `total_price` всегда за весь лот и указывает, из какого вида цены выведен. `quantity` положительно при наличии. Поддерживаются аукционы только со ставкой и отсутствующие данные. Категорию срока сохранять с исходным кодом, точное время истечения из неё не выводится. |
| `OfferDepthSnapshot` | `snapshot_id`, инструмент, `currency`, `completeness`, `levels: PriceLevel[]` | Уровень содержит `price` за единицу, `available_quantity`, `listings_count?`. `requested_depth?`, `returned_depth`, `remaining_levels?`. Пустой и достоверно полный набор означает отсутствие предложения на этом охвате. Усечённый набор значим только в пределах возвращённых уровней. |
| `MarketBar` | `source_id`, `market_segment_id`, `instrument_id`, `timeframe: 1h/1d`, `open_time/close_time`, OHLC, `quote_currency`, `is_closed`, `received_at/available_at`, `provenance` | В новых поставках обязательны `price_semantics` и `price_metric`. `volume` — подтверждённый торговый объём или NULL. Если объём известен, обязательна `volume_unit`. Остальные поля и правила совместимости приведены ниже. |
| `OrderBookSnapshot` | инструмент, `snapshot_id`, `currency`, `bids[]`, `asks[]`, `completeness` | Уровни `price, quantity`, `sequence_id?` и область последовательности, `timestamp?` через `observed_at`, запрошенная/возвращённая глубина по сторонам. Данные заявок двусторонние, хотя одна сторона достоверно может быть пустой. `PARTIAL` обязательно для top-N, сетевого обрыва или неполного диапазона, с разными причинами. |
| `ExecutedTrade` | внутренний `trade_id`, инструмент, `price`, `quantity`, `currency`, `executed_at`, `received_at`, `confirmation_basis` | `external_trade_id?`, `side?` только вместе с `side_basis` — например сторона агрессора. Подтверждение — авторитетный источник событий или разрешённая запись подтверждённой сделки с определённым охватом. Рыночные и личные сделки разграничиваются. |
| `DerivedMarketMetric` | `metric_name`, `value: Decimal?`, `unit`, `calculation_method`, `methodology_version` либо явно неизвестная версия, `source_id`, `observation_period` либо точка, `metric_scope` | `upstream_source_ids?`, `confidence?`, `quality_status`, `input_observation_ids?`. Для оценок продаж, ликвидности и оборота отмечать `ESTIMATED`. Поставщицкая цена в снимке ссылается на тот же тип определения метрики. Региональный TSM-показатель не становится показателем одного дома при повторении в его таблице. |

`MarketObservation` — имя общей роли для перечисленных специализированных объектов и их общего контекста. Контракт не обязан иметь собственную таблицу или базовый класс. Рецепты пока остаются отдельным справочным набором поставщика. Их материалы и выход не включаются в ценовые наблюдения.

## Отсутствие, полнота, качество и завершённость

- `OBSERVED` — источник предоставил наблюдение, отдельные неподдержанные метрики в нём остаются `null`. `NO_ACTIVE_OFFERS` — источник явно подтверждает отсутствие предложения в определённом охвате. Ноль допустим для подтверждённых счётчиков, цены остаются `null`. `MISSING` — ожидаемое наблюдение не получено либо данных недостаточно для утверждения о пустом рынке. Запись об отсутствии и реальное наблюдение не заменяют друг друга.
- `completeness: COMPLETE/PARTIAL/UNKNOWN` оценивается относительно `coverage_scope` с указанием причины. Полный ответ на фильтр может быть полным для выбранного фильтра и частичным относительно рынка. Обрезка ответа не создаёт нулей в отсутствующих строках.
- `period_status: OPEN/CLOSED/UNKNOWN` сообщает о границах периода. `is_final` зависит от гарантии поставщика: открытый период имеет `false`, при закрытом без гарантии окончательности — `null`. `revision` отражает пересмотр отдельно. Поздний пересмотр закрытого периода допустим.
- `DataQualityStatus` — `VALID` при пройденных проверках в заявленном охвате, `SUSPECT` при аномалии или мягком нарушении, `INVALID` при нарушении обязательного инварианта, `INCOMPLETE` при подтверждённом пропуске необходимых данных, `UNKNOWN` до проверки или при недостатке сведений. Для сводного статуса порядок приоритета — `INVALID > INCOMPLETE > SUSPECT > VALID`. Если необходимые проверки ещё не проведены и других выводов нет, статус `UNKNOWN`. Отдельные проблемы сохраняются, даже если сводный статус отражает только старшую.
- Полнота `PARTIAL` у корректного запроса top-N сообщает об охвате и сама по себе не означает `INCOMPLETE`: статус качества определяется полнотой именно заявленного top-N. Открытый период и незаявленная опциональная метрика также сами по себе не означают ошибку.
- Отсутствующие цена, объём, срок и иные величины остаются `null`, если источник их не подтвердил. Гэп истории отмечается метаданными, без генерации синтетического рыночного наблюдения. Доказанное отсутствие предложения может дать нулевое количество, но никогда не даёт цену ноль или вывод о продаже. Оценочная метрика не заполняет отсутствие записи о сделке.

## Метаданные сборщика и качества

| Сущность | Ключи и обязательные поля | Необязательные поля и ограничения |
| --- | --- | --- |
| `CollectionRun` | `run_id: Id`, `source_id: Id`, `source_market_mapping_id: Id`, `collection_mode: DRY_RUN/PERSIST`, `started_at/finished_at: Instant`, `duration: timedelta`, `status: SUCCESS/NO_UPDATE/EMPTY/PARTIAL/POLICY_BLOCKED/FAILED` | `market_segment_id: Id?`, `snapshot_status`, `save_status`, `records_received/records_validated/records_rejected/records_saved/duplicate_count/revision_count: Count?`, ссылки на снимок, ревизию и исходный ответ, статус Bronze и безопасные сведения об ошибке. Тип операции в TASK-007 — разовое получение текущего снимка. Разные типы исторических запусков будут описаны при реализации. [Семантика отчёта](tasks/TASK-007.md) |
| `SourceResponse` | PK `response_id: Id`, FK `run_id: Id`, `endpoint`, очищенные параметры, `requested_at: Instant`, `status` транспорта/HTTP | `received_at: Instant?`, `http_status?`, `api_version?`, `etag?`, `source_fields?`, `source_snapshot_at?`, `source_reported_at?`, `raw_checksum?`, `raw_reference?`. Ошибки до получения тела допускают незаполненный `received_at`. |
| `DataQualityIssue` | PK `issue_id: Id`, FK `source_id: Id`, `affected_entity` — тип и ID записи либо исходный scope для ещё не созданного наблюдения, `issue_type`, `severity: INFO/WARNING/ERROR/CRITICAL`, `detected_at: Instant`, безопасный `details`, `resolution_status: OPEN/ACKNOWLEDGED/RESOLVED/DISMISSED` | `run_id: Id?` для проверки после сбора, `rule_code?`, `rule_version?`, `resolved_at?`. Категории включают пропуск, устаревание, невалидность, неоднозначное сопоставление, аномалию, изменение схемы и неполное покрытие. Подозрительная цена сама по себе не основание для удаления. |

Счётчики относятся к логическим кандидатам после разбора единицы источника, не к HTTP-ответам. `records_received` включает все распознанные кандидаты, `records_validated` — прошедшие обязательную валидацию, `records_saved` — принятые и записанные, `duplicate_count` — прошедшие валидацию повторы без новой записи, `rejected_count` — явно отклонённые. На успешном завершении число прошедших валидацию равно сумме записанных и повторов, а число полученных — сумме прошедших и отклонённых. Частичный/прерванный запуск может содержать нерассмотренные или ещё не записанные кандидаты. Нетестируемое тело отражается ошибкой, а число невозможных к подсчёту записей не выдумывается.

## Приоритет реализации сущностей

| Статус | Сущности |
| --- | --- |
| `REQUIRED_FOR_MVP` | `Market`, `MarketSegment`, `DataSource`, `SourceMarketMapping`, `Instrument`, `InstrumentVariant`, `SourceInstrumentMapping`, `MarketSnapshot`, `MarketOfferSnapshot`, `MarketBar`, `CollectionRun`, `SourceResponse`, `Provenance`, `DataUsagePolicy`, `DataQualityStatus`. |
| `REQUIRED_LATER_IN_PHASE_1` | `HistoricalPriceObservation` при backfill, `DataQualityIssue` для полноценного контроля качества, автоматический жизненный цикл данных и интеграция расписаний. |
| `FUTURE_EXTENSION` | `AuctionListing`, `OfferDepthSnapshot` и вложенный `PriceLevel`, `OrderBookSnapshot`, `ExecutedTrade`, `DerivedMarketMetric` как отдельный поток расчётных значений. |

В MVP `provider_market_price` хранится с именованным определением прямо в агрегате. Отдельная подсистема расчётных метрик не нужна для сохранения `mkt`. `MarketObservation` и `ObservationContext` обозначают общую роль и схему композиции, не самостоятельные сущности для реализации. Для первого сборщика достаточно конфигураций рынка и соответствий, типизированного текущего агрегата, простой валидации, учёта запусков и ссылок на происхождение и политику. Никакой новый источник не обязан предоставлять все типы данных.


## Деньги и количество

| Аспект | Правило |
| --- | --- |
| Валюта и единица котировки | Код с пространством имён. Например `wow-forever:COPPER` и `ITEM`, `crypto:USDT` и `BTC`. Цена содержит валюту и базу `PER_UNIT/PER_LOT`. Объём и количество имеют самостоятельную единицу. Без явного пересчёта цены разных валют или баз несопоставимы. |
| Точное представление | Логически `Decimal` с заданным масштабом или эквивалентное `(целое, scale)`. В JSON точную дробь представлять десятичной строкой, целые copper допустимы как целые значения. Разбор исходного числа идёт без промежуточного бинарного float. `NaN` и бесконечности недопустимы. |
| Точность и шаги | Для правил инструмента в сегменте на интервале действия хранить `price_precision`, `quantity_precision` как предельные числа значащих цифр при известных пределах, `price_scale`, `quantity_scale` как максимальные разряды после десятичной точки, отдельно `price_tick`, `quantity_step` и единицы. Шаг может быть 0.05 при scale 2. Поле с неизвестным ограничением остаётся пустым. Для биржевых ордерных уровней/сделок проверять применимый шаг, для агрегата или аналитической величины не округлять к этому шагу автоматически. |
| WoW | Исходные цены copper сохраняются целыми, scale 0 у исходной цены. Количество выставленных целых единиц имеет scale 0. `100 copper = 1 silver`, `10 000 copper = 1 gold`. Silver и gold — отображение, канонические значения хранятся в copper. |
| Производные дроби | Усреднённая цена, среднее количество и цена за единицу из неделимой цены стека могут быть дробными. Сохранять переданное точное значение и отдельно отмечать единицу и метод. Для собственных делений, когда точная запись конечна, лишнего округления нет. Для бесконечной десятичной дроби сохраняются точные операнды и способ расчёта. Если публикуется десятичное приближение, его scale задаётся потребителем или методикой, режим по умолчанию `ROUND_HALF_EVEN`, факт округления отмечается. |
| Допустимые преобразования | `PER_LOT → PER_UNIT` только если количество известно и положительно, с записью операндов и базы. `PER_UNIT → PER_LOT` умножением в том же ценовом контексте. Ручное округление для UI не меняет исходное значение. Денежная точность и физические ограничения типов выбираются отдельно в задаче хранения. |

## Диаграмма сущностей

```mermaid
erDiagram
    MARKET ||--o{ MARKET_SEGMENT : contains
    DATA_SOURCE ||--o{ SOURCE_MARKET_MAPPING : provides
    MARKET_SEGMENT |o--o{ SOURCE_MARKET_MAPPING : resolves
    DATA_SOURCE ||--o{ SOURCE_INSTRUMENT_MAPPING : provides
    INSTRUMENT |o--o{ SOURCE_INSTRUMENT_MAPPING : resolves
    INSTRUMENT ||--o{ INSTRUMENT_VARIANT : has
    INSTRUMENT_VARIANT |o--o{ SOURCE_INSTRUMENT_MAPPING : resolves
    DATA_SOURCE ||--o{ DATA_USAGE_POLICY : versions
    DATA_SOURCE ||--o{ COLLECTION_RUN : collects
    COLLECTION_RUN ||--o{ SOURCE_RESPONSE : receives
    SOURCE_RESPONSE ||--o{ PROVENANCE : documents
    DATA_USAGE_POLICY ||--o{ PROVENANCE : governs
    SOURCE_MARKET_MAPPING ||--o{ MARKET_SNAPSHOT : identifies
    SOURCE_MARKET_MAPPING ||--o{ OBSERVATION_CONTEXT : anchors
    SOURCE_INSTRUMENT_MAPPING |o--o{ OBSERVATION_CONTEXT : identifies
    PROVENANCE ||--o{ OBSERVATION_CONTEXT : describes
    MARKET_SNAPSHOT |o--o{ OBSERVATION_CONTEXT : groups
    OBSERVATION_CONTEXT ||--o| MARKET_OFFER_SNAPSHOT : specializes
    OBSERVATION_CONTEXT ||--o| HISTORICAL_PRICE_OBSERVATION : specializes
    OBSERVATION_CONTEXT ||--o| AUCTION_LISTING : specializes
    OBSERVATION_CONTEXT ||--o| OFFER_DEPTH_SNAPSHOT : specializes
    OBSERVATION_CONTEXT ||--o| MARKET_BAR : specializes
    OBSERVATION_CONTEXT ||--o| ORDER_BOOK_SNAPSHOT : specializes
    OBSERVATION_CONTEXT ||--o| EXECUTED_TRADE : specializes
    OBSERVATION_CONTEXT ||--o| DERIVED_MARKET_METRIC : specializes
    COLLECTION_RUN |o--o{ DATA_QUALITY_ISSUE : reports
    OBSERVATION_CONTEXT |o--o{ DATA_QUALITY_ISSUE : locates
```

Контекст на диаграмме обозначает логическую композицию. У каждого наблюдения ровно один специализированный тип. Для повторной обработки и производных записей дополнительные родители фиксируются ссылками происхождения.

## Контракт MarketBar

| Поля | Контракт |
| --- | --- |
| `price_semantics`, `price_metric` | `TRADE_BASED` или `OFFER_BASED` и стабильный ID показателя. Примеры: `executed_trade_price`, `minimum_offer_price`, `median_offer_price`, `calculated_market_price`. Имена показателей расширяемы. Новая поставка выбирает ровно один ряд. Неопределённая семантика возможна для чтения наследованных строк. |
| `instrument_id`, `instrument_variant_id`, `quote_currency` | Внутренние идентификаторы из каталога, вариант опционален. Валюта или единица котировки берётся из инструмента. OHLC и известный объём сохраняются без округления в `DECIMAL(38,18)`. |
| `volume`, `volume_unit` | `volume` означает подтверждённый торговый объём. `0` — подтверждённый ноль, NULL — неизвестное значение. Единица допустима как часть определения показателя при неизвестном объёме. Количество предложений остаётся в `MarketOfferSnapshot`. |
| `observation_count`, `coverage`, `completeness`, `is_closed` | Количество, если известно, положительно. Доля покрытия хранится точно в диапазоне 0–1 по определению метода, NULL означает неизвестный охват. Полнота имеет значения COMPLETE, PARTIAL и UNKNOWN. `is_closed` описывает завершённость интервала отдельно. При одном исходном наблюдении все значения OHLC совпадают. Kraken оставляет число, охват и полноту неизвестными. |
| `aggregation_method`, `aggregation_version`, `inputs` | Метод идентифицирует ценовой ряд. Версия описывает вычислительную ревизию. Локальная производная поставка перечисляет исходные версии, их происхождение, доступность и политики. Поставщик может сообщить свой метод без раскрытия входов. |
| `available_at`, `revision`, `provenance` | Доступность не раньше получения, применённых входов и записи в Silver. Ревизия назначается хранилищем. Происхождение сохраняет первую доставку данной ревизии и версию нормализатора. Применимые политики остальных доставок сохраняются по связям. |

## Хранение и совместимость

Логический ключ наблюдения включает источник, исходный рынок (namespace, регион и ID), инструмент, вариант, валюту котировки, свечную семантику, показатель, метод агрегации, таймфрейм и открытие интервала UTC. Для исправления содержимого, смены версии метода или нормализатора сохраняется новая ревизия того же ряда. Переход на другой метод формирует отдельный ряд. Ревизии исходных наблюдений, покрытие и полнота входят в отпечаток содержимого. Повтор доставки проверяется отдельно. `read_bars` с `as_of` выбирает доступную на этот момент ревизию. `BarFilter` позволяет явно выбрать вид цены, показатель, метод, валюту, таймфрейм и вариант.

В DuckDB v3 логическая идентичность отделена от физического `bar_id`, чтобы сохранить уже выданные идентификаторы и отношения с доставками. Миграция v2 переносит все версии, OHLCV, время, источник и политики. Проверенные ряды Kraken получают `TRADE_BASED/executed_trade_price` по записанному происхождению TASK-012. При недостаточных доказательствах поля семантики и показателя остаются NULL, ряд сохраняется и не объединяется с новыми типизированными поставками. Аукционные таблицы сохраняются. Миграция выполняется одной транзакцией. Повторное открытие v3 сохраняет данные. Пустая база и v1 получают v3 напрямую.

Parquet сохраняет точные суммы, NULL, новую метаинформацию, список применимых политик и происхождение. При локальной агрегации проверяются права производной записи и всех перечисленных входов. Для производной из нескольких ступеней поставщик передаёт все применимые политики от предков. Свеча с обязательным сроком удаления пока блокируется на записи. [ADR-014](decisions/ADR-014-universal-market-bar.md)

## Последующие контракты

TASK-028 вводит общее представление наблюдений, стаканов и баров. TASK-029 будет строить offer-based OHLC из последовательности наблюдаемых значений конкретной метрики, сохраняя исходные данные, покрытие, пропуски и происхождение. Пустые интервалы остаются пропусками. TASK-031 выбирает совместимые ряды и использует доступные на момент расчёта версии. Отсутствующий торговый объём и низкий охват не заменяются фиктивными значениями. Личная модель хранится в [отдельном контуре архитектуры](ARCHITECTURE.md#хранилища-и-владение-данными).
