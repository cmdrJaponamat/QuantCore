# TASK-001 — Журнал проверки API

15 декабря 2026 года, время начала каждой проверки в UTC. Запросы выполнялись непосредственно с рабочего ПК через curl, с проверкой TLS, без авторизации и без cookie. Применялся GET, в таблице приведены полные пути и параметры. `If-None-Match` в двух строках отправлял значение предыдущего ETag. Таймаут соединения 6 с, полный таймаут 16 с и предел тела 15 MB. HTTP 000 означает отсутствие ответа HTTP. Объём по проводу относится к телу, при наличии gzip он меньше размера декодированного тела. Пропущенные значения обозначены тире.

| UTC | GET и параметры | Доступ | HTTP | Content-Type | Байты по HTTP / после декодирования | Секунды | Наблюдение |
| --- | --- | --- | ---: | --- | ---: | ---: | --- |
| 2026-12-15T14:12:03.744Z | `https://forever-ah.com/v1/houses` | публичный | 000 | — | 0 / — | 5.034 | обрыв TLS |
| 2026-12-15T14:13:02.631Z | `https://forever-ah.com/v1/houses` | публичный | 000 | — | 0 / — | 5.035 | обрыв TLS |
| 2026-12-15T14:12:03.745Z | `https://forevergoblin.trade/api/v1/markets` | Bearer требуется | 401 | application/json; charset=utf-8 | 69 / 69 | 0.235 | JSON ошибки, без записей |
| 2026-12-15T14:14:51.705Z | `https://forevergoblin.trade/api/v1/m/eu-113/item/14047?days=7` | Bearer требуется | 401 | application/json; charset=utf-8 | 69 / 69 | 0.230 | JSON ошибки, без записей |
| 2026-12-15T14:12:03.746Z | `https://api.ahledger.com/v1/markets` | публичный | 200 | application/json; charset=utf-8 | 570 / 5043 | 0.284 | 40 рынков, 8 EU |
| 2026-12-15T14:13:02.629Z | `https://api.ahledger.com/v1/prices/forever.normal.alliance.eu/2589?range=7d` | публичный | 200 | application/json; charset=utf-8 | 2652 / 16519 | 0.343 | 148 точек |
| 2026-12-15T14:12:26.893Z | `https://api.ahledger.com/v1/prices/forever.normal.alliance.eu/2589?range=90d` | для 90d нужна лицензия | 403 | application/json; charset=utf-8 | 92 / 113 | 0.287 | требуется лицензия на 90d |
| 2026-12-15T14:14:51.704Z | `https://api.ahledger.com/v1/pricetable/forever.normal.alliance.eu` | публичный | 200 | text/plain; charset=utf-8 | 160090 / 370309 | 0.249 | 7 458 строк данных |
| 2026-12-15T14:16:54.705Z | `https://api.ahledger.com/v1/pricetable/forever.normal.alliance.eu` | публичный, If-None-Match | 304 | — | 0 / — | 0.141 | ETag подтверждён, тело отсутствует |
| 2026-12-15T14:12:26.897Z | `https://api.azerothauctions.com/v1/public/key` | публичный маршрут | 403 | text/html; charset=UTF-8 | 2910 / 5155 | 0.272 | Cloudflare challenge, HTML |
| 2026-12-15T14:12:03.747Z | `https://data.azerothauctions.com/manifest.json` | публичный | 000 | — | 0 / — | 5.253 | обрыв TLS |
| 2026-12-15T14:13:02.632Z | `https://data.azerothauctions.com/manifest.json` | публичный | 000 | — | 0 / — | 5.042 | обрыв TLS |
| 2026-12-15T14:12:03.748Z | `https://everlookdb.com/api/v1/auctions` | публичный | 000 | — | 0 / — | 5.033 | обрыв TLS |
| 2026-12-15T14:12:26.896Z | `https://everlookdb.com/api/v1/auctions` | публичный | 200 | application/json | 959 / 7722 | 0.289 | 29 домов, 17 EU |
| 2026-12-15T14:14:51.704Z | `https://everlookdb.com/api/v1/auctions/house/EU-B113-Horde/compact` | публичный | 200 | application/json | 777502 / 3643083 | 6.634 | 30 863 текущие строки, 7 796 рядов минимумов |
| 2026-12-15T14:16:54.705Z | `https://everlookdb.com/api/v1/auctions/house/EU-B113-Horde/compact` | публичный, If-None-Match | 304 | — | 0 / — | 0.230 | ETag подтверждён, тело отсутствует |
| 2026-12-15T14:13:02.630Z | `https://everlookdb.com/api/v1/items/2589` | публичный | 000 | — | 0 / — | 5.036 | обрыв TLS |
| 2026-12-15T14:13:51.074Z | `https://everlookdb.com/api/v1/items/19019` | публичный | 000 | — | 0 / — | 5.053 | обрыв TLS |
| 2026-12-15T14:12:03.748Z | `https://umbralmarket.com/api/forever/v1/houses?region=eu` | публичный | 200 | application/json | 714 / 2174 | 0.239 | 5 наборов домов |
| 2026-12-15T14:12:26.892Z | `https://umbralmarket.com/api/forever/v1/items?region=eu&set=B&faction=alliance` | публичный | 000 | — | 0 / — | 5.040 | обрыв TLS |
| 2026-12-15T14:13:02.629Z | `https://umbralmarket.com/api/forever/v1/items?region=eu&set=B&faction=alliance` | публичный | 200 | application/json | 600229 / 3896808 | 0.347 | 31 686 строк, 7 488 уникальных ID |
| 2026-12-15T14:12:42.526Z | `https://umbralmarket.com/api/forever/v1/history?region=eu&house=111` | публичный | 200 | application/json | 1574829 / 4086271 | 0.463 | 5 873 ID × 36 дней |
| 2026-12-15T14:16:54.705Z | `https://umbralmarket.com/api/forever/v1/history/2589?region=eu&house=111&period=7d` | публичный | 200 | application/json | 2094 / 5178 | 0.268 | 165 точек |
| 2026-12-15T14:12:03.749Z | `https://auctionhouse.tk.gg/api/markets` | публичный | 200 | application/json | 1479 / 8821 | 0.472 | 30 домов, 15 EU |
| 2026-12-15T14:12:26.894Z | `https://auctionhouse.tk.gg/api/m/eu-2-111` | публичный | 200 | application/json | 705603 / 3615968 | 2.174 | 7 541 позиция |
| 2026-12-15T14:12:42.527Z | `https://auctionhouse.tk.gg/api/m/eu-2-111/item/2589?hours=168` | публичный | 200 | application/json | 7815 / 21159 | 0.763 | 165 часов, 32 дня, 60 уровней, 200 оценок событий |
| 2026-12-15T14:13:51.071Z | `https://auctionhouse.tk.gg/api/m/eu-2-111/item/2589?format=csv&res=daily` | публичный | 200 | text/csv; charset=utf-8 | 1746 / 1746 | 0.515 | 32 строки данных |
| 2026-12-15T14:13:51.072Z | `https://auctionhouse.tk.gg/api/recipes` | публичный | 200 | application/json | 119108 / 901213 | 1.053 | 2 494 рецепта |
| 2026-12-15T14:12:03.750Z | `https://eu.api.blizzard.com/data/wow/ruleset/index?namespace=dynamic-forever-eu` | OAuth Bearer требуется | 404 | — | 0 / 0 | 0.238 | пустой ответ без OAuth, маршрут не проверен с ключом |
| 2026-12-15T14:12:42.528Z | `https://eu.api.blizzard.com/data/wow/ruleset/2/auctions/111?namespace=dynamic-forever-eu` | OAuth Bearer требуется | 404 | — | 0 / 0 | 0.238 | пустой ответ без OAuth, маршрут не проверен с ключом |
| 2026-12-15T14:13:51.071Z | `https://wowforeverauction.com/api/v1` | публичный | 200 | application/json; charset=utf-8 | 315 / 676 | 0.762 | один индекс API |
| 2026-12-15T14:14:51.705Z | `https://wowforeverauction.com/api/v1/houses` | ключ требуется | 401 | application/problem+json | 209 / 209 | 0.776 | JSON ошибки, без записей |
| 2026-12-15T14:13:51.070Z | `https://auctionhouse.fyi/api/v1/ah/forever.normal.horde.us/2589` | публичный | 000 | — | 0 / — | 6.002 | таймаут |
| 2026-12-15T14:14:51.704Z | `https://auctionhouse.fyi/api/v1/ah/forever.normal.alliance.eu/2589` | публичный | 000 | — | 0 / — | 6.001 | таймаут |
| 2026-12-15T14:12:04.000Z | `https://api.github.com/repos/Yborshik/wow-forever-data/releases/latest` | публичный | 200 | application/json; charset=utf-8 | 4260 / 47169 | 0.677 | 27 файлов в метаданных |

## Скачанные образцы GitHub Release

GET с обычным переходом по редиректу для публичной загрузки. URL ниже заканчиваются именем файла и используют общий префикс `https://github.com/Yborshik/wow-forever-data/releases/download/ah-latest/`. Ответы 200, `application/octet-stream`, собственный формат файла gzip. Ссылки с временной подписью и полные тела в репозиторий не добавлялись.

| Время начала UTC | Имя файла | Байты gzip | Секунды | Структура и объём |
| --- | --- | ---: | ---: | --- |
| 2026-12-15 14:12:42–14:13:02 | `history.daily.2026-11.csv.gz` | 218 921 | 1,763 | CSV 22 098 строк |
| 2026-12-15 14:13:57 | `raw.2026-12-15T13-03Z_commodities.json.gz` | 1 270 993 | 2,601 | JSON 126 250 лотов, 1 410 ID |
| 2026-12-15 14:13:59 | `raw.2026-12-15T13-03Z_items.json.gz` | 1 855 079 | 2,650 | JSON 172 657 лотов, 5 891 ID |
| 2026-12-15 14:14:02 | `history.hourly.2026-12-14.csv.gz` | 1 858 131 | 3,717 | CSV 175 451 строк, 24 снимка |
| 2026-12-15 14:14:06 | `history.daily.2026-12.csv.gz` | 519 495 | 1,388 | CSV 52 090 строк |

## Фактические структуры и время наблюдения

Перечни ключей и размеры массивов воспроизводят структуру полученных ответов. Полные исходные примеры требуют подтверждения права на распространение, поэтому здесь приведены результаты разбора и отдельные измерения без секретов или персональных данных.

| Ответ | Структура и семантика времени |
| --- | --- |
| Umbral houses | Объект `region, default_set, confirmed, sets[], updated, scanned, credit, home, attribution, terms`. Запись sets содержит `set, ruleset, label, confirmed, empty, houses, listings, n_items, updated, scanned`. В 14:00 UTC был часовой бакет, максимальное `scanned` — 14:03:44 UTC. |
| Umbral items | Объект с `region, set, label, faction, house, ts, scanned, ref_ts, tsm_ts, fields[], rows[]` и блоком атрибуции. `fields` содержит `id, bkey, sfx, name, q, icon, cls, sub, ilvl, req, minp, mkt, med, qty, n, chg24, inv, sold_per_day, sale_rate, avg_sale`. Для EU 111 `ts` был 14:00, `scanned` 14:03:43 UTC. `ref_ts` и `tsm_ts` относятся к дополнительным данным и могут иметь иной возраст. |
| Umbral history | Объект с `house, region, set, ts, res, days[], fields[], items{}` и атрибуцией. Дневные значения — массивы `[minp, mkt, med, qty]` или null. `ts` — 14:00 UTC. У часового запроса `fields[]` начинается с `ts`, последняя точка 14:00 UTC. |
| Auction House TK | Каталог `houses[], now`. Сводка дома `house, t, hours, f[], items[]`, элементы items — объекты. `snapshot` 14:03:43, `processed` около 14:04:02 UTC в EU 111. Предмет содержит `item, house, f, series, trades, book, bookMore, bookT, daily, method, siblings, of`. `series` — объект с колонками, в том числе `t`, а `daily` — объект `f, rows`. `trades` содержит вычисленные кандидаты событий. `book` содержит агрегаты ценовых уровней. Рецепты возвращают `recipes, items, vendor`, рецепты содержат `id, name, prof, cat, item, qty, r`, где `r` задаёт материалы и количества. Время наблюдения каталога рецептов в ответе не указано. |
| AHledger | Каталог `markets[]`, элементы `id, game, ruleset, faction, region, label`. Ответ цены `market, item, attribution, latest, sales, range, series[]`. `latest.observedAt` 13:31:13 UTC и `source` указывает на скан аддона. `series[]` содержит `t, min, median, p25, p75, quantity, auctions`. `sales.estimatedPerDay` — оценка. Последняя точка 13:00 UTC. HTTP Last-Modified был 14:12:40 UTC и не совпадает с временем наблюдения. Текстовый bulk имеет преамбулу из четырёх полей и 7 458 строк с двоеточиями, у ресурса сработал 304. |
| EverlookDB | Каталог `default, houses[], now`. Compact `at, auctions, days, first_day, key, lows, realm, realm_id, region, row_columns, rows, scans, side, v`. В текущих колонках `id, suffix, low, p10, median, qty, auctions, bid_only, with_bids, short, medium, long, very_long, min_bid, name`. `at` и Last-Modified 14:03:44 UTC, есть ETag и проверенный 304. `first_day` представлен номером суток от Unix epoch. |
| GitHub JSON.gz | Commodities `{_links, auctions[]}`, лот `id, item, quantity, time_left, unit_price`. Items `{_links, auctions[], id, name, commodities, ruleset}`, поля лота `id, item, quantity, time_left, bid?, buyout?`. Префикс имени файла отмечает 13:03 UTC. Это формат опубликованных артефактов, прямого 2xx Blizzard не получено. |
| GitHub CSV.gz | Дневные столбцы `date,item,min,medAvg,qtyAvg,listingsAvg,points`. Часовые `time,item,min,p25,med,qty,listings`. Семантика выводится из полей и описания проекта. |
| WFA | Публичный индекс `data, meta, attribution`, в data — `name, version, documentation, openapi, routes`, в meta — `api_version, data_as_of, generated_at`. Рыночный запрос без ключа вернул `type, title, status, detail`. |
| Forever Goblin и AzerothAuctions | Goblin вернул JSON `error` с указанием на Bearer. AzerothAuctions вернул HTML challenge при запросе общего ключа. Эти тела не подтверждают структуру рыночных данных. |

HTTP Cache-Control в Umbral — 60 с каталог, 300 с текущие позиции, 900 с bulk истории. В этих ответах валидаторы отсутствовали. TK сводка и предмет — 60 с. У EverlookDB compact виден кэш 15 с и 304. У AHledger bulk виден кэш 60 с и 304. Эти заголовки не задают период публикации новых снимков. Ни один источник намеренно не доводился до 429.

## Авторизация и повторяемость

- Blizzard требует зарегистрировать приложение на Developer Portal, получить `BLIZZARD_CLIENT_ID` и `BLIZZARD_CLIENT_SECRET`, выполнить OAuth client credentials через документированный для зарегистрированного приложения token endpoint и передать токен как Bearer. Эти названия переменных — предложения QuantCore. Во время исследования переменные Blizzard и перечисленные ключи в окружении отсутствовали. Открытый GET к API без ключа вернул 404, что не подтверждает отсутствие аукциона. [Developer Portal](https://develop.battle.net/) · [Справочник OAuth](https://develop.battle.net/documentation/guides/using-oauth)
- Forever Goblin — войти, создать персональный ключ, передать `FG_API_KEY` в Bearer. WFA — аккаунт, Settings → Access keys, передать `WFA_API_KEY` в Bearer или X-API-Key. [Forever Goblin](https://forevergoblin.trade/developers) · [WFA](https://wowforeverauction.com/developers)
- AzerothAuctions — получить опубликованный ключ через `/v1/public/key` при обычной доступности сети, передать как `AZEROTHAUCTIONS_API_KEY` в Bearer и указать `X-Client`. Проверка остановилась на 403 challenge. AHledger — анонимные 7d проверены, для архива, модели и 90d нужна соответствующая лицензия, ключ при наличии передавать через секрет окружения `AHLEDGER_API_KEY` по правилам поставщика. [AzerothAuctions](https://azerothauctions.com/developers/api) · [AHledger](https://ahledger.com/developers)
- Для воспроизведения одного публичного запроса используйте `curl --compressed --max-time 16 --user-agent 'QuantCore-TASK-001/0.1' 'URL'` из таблицы. Для повторной проверки кэша используйте опубликованные условия каждого источника. Закрытые и заблокированные маршруты отмечены [в сравнении](SOURCE_COMPARISON.md).
