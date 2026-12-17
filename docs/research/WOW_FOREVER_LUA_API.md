# TASK-018 — Lua API WoW Forever

**Статус — REVIEW. Проверено 17 декабря 2026 года.** Официальный WoW Forever — отдельный продукт. Целевой сценарий QuantCore — EU, Normal/PvE, Alliance. Проверены статические материалы и поставки аддонов. Доступа к авторизованной игровой сессии Forever и образцам собственных SavedVariables владельца нет. Игровые запросы и сделки не выполнялись. [Анонс Blizzard][launch] · [Рыночное исследование TASK-001](MARKET_DATA_SOURCES.md)

## Доказательства и статусы

- **VERIFIED** — факт воспроизведён в рамках работы. Здесь это объявления, совпадение файлов и конкретные ветки опубликованного Lua. Для выполнения функции на EU live нужна отдельная пометка VERIFIED после ручного теста.
- **DOCUMENTED** — поведение описано Blizzard, выгрузкой интерфейса или издателем аддона.
- **UNVERIFIED** — доказательства недостаточны или расходятся.
- **UNSUPPORTED** — механизм исключён из поддерживаемого дизайна или для отмеченного сценария не найден поддерживаемый интерфейс. Отсутствие символа в одной выгрузке само по себе этого не доказывает.
- **RESTRICTED** — действуют ограничения использования или требуется отдельное разрешение.

Статически проверена ветка Forever на коммите `28a0b3411eda620d36866662e04400b8d27cdd2f` и выгрузка `bd44cdbe645becb3ab1df8b885dcca8c7bfa6a92`. Автор второй сопоставил её с продуктом `wowf`, **1.60.1.71427**, опубликовано 17 декабря. После приведения CRLF к LF совпали SHA-256 семи файлов — AuctionHouse, Container, Unit, TradeSkillUI, GameRules, MailInfo и MailFrame. Это две копии интерфейса Blizzard, а не два независимых игровых теста. TOC **16001** соответствует опубликованным пакетам под Forever. 1.60.2/16002 относится к PTR. Ketho отражает более ранний Forever-дамп и полезен для глобальных функций вне сгенерированных файлов. [FrameXML][ui] · [Выгрузка с build][dump] · [Ketho][ketho] · [PTR Blizzard][ptr] · [TOC PTR][ptr-toc]

Проверялся Namespace/LiteralName в выгрузке Forever и, где возможно, вызов в его UI или опубликованном аддоне. Возврат может быть пустым, асинхронным или ограниченным в текущем контексте. Значения, которые клиент помечает как секретные или непригодные для сериализации, пропускаются. [Примечания API 1.60.1][notes]

## Матрица возможностей

| Возможность | API и события, найденные в Forever | Граница и статус |
| --- | --- | --- |
| Версия и время | GetBuildInfo, GetServerTime, PLAYER_LOGIN, PLAYER_ENTERING_WORLD, ADDON_LOADED | **VERIFIED** объявления. Записать product/build/interface в происхождение. Время сервера при захвате нельзя заменить временем сохранения файла. Результат на EU live **UNVERIFIED**. [Сгенерированные объявления][ui] · [События][events] |
| Персонаж и фракция | UnitGUID("player"), UnitName("player"), UnitFactionGroup("player") | **VERIFIED** объявления и использование в аддонах. UUID QuantCore авторитетен для привязки. Имя используется для отображения. GUID локален, если нужен для привязки. Его доступность и устойчивость между входами **UNVERIFIED**. Фракция персонажа не определяет нейтральный дом. [Unit][unit] · [Inventory AHledger][ahle-inv] |
| Регион, слой, ruleset | GetCurrentRegion, GetRealmName, GetRealmID, C_GameRules.GetActiveGameMode, GetCurrentGameModeRecordID, IsGameRuleActive | **VERIFIED** объявления. Возврат названия/ID слоя после патчей **RESTRICTED** по сообщениям сообщества. Идентификаторы слоя не использовать как ключ рынка. Auctionator и Journalator читают признаки PvP/RP/HC через GameRule. Сопоставление локальных флагов с внешними ID на EU live **UNVERIFIED**. При неопределённости не отправлять Push. [GameRules][rules] · [Connection и Locale][ui] · [Journalator][journal-util] · [Наблюдения по слоям][layer] |
| Сумки и золото | C_Container.GetContainerNumSlots, GetContainerItemInfo, BAG_UPDATE_DELAYED, GetMoney, PLAYER_MONEY | **VERIFIED** объявления и вызовы. Наблюдать только готовые сумки и баланс персонажа в copper. Пропущенный контейнер или незагруженный предмет не считаются пустыми. Изменение золота само по себе не доказывает продажу. EU live **UNVERIFIED**. [Container][container] · [Объявления PlayerScript и CurrencyInfo][ui] · [Inventory AHledger][ahle-inv] |
| Банк и банковские деньги | BANKFRAME_OPENED/CLOSED, C_Container, C_Bank и FetchDepositedMoney | **DOCUMENTED** интерфейсы. Чтение только с подтверждённым охватом при открытом банке. Поздний результат и закрытие банка не обнуляют кэш. Вкладки, типы банка и банковское золото на Forever **UNVERIFIED**. Отложены за пределы MVP. [Bank][bank] · [Container][container] |
| Предмет, вариант, локаль | C_Item.GetItemInfo, GetItemInfoInstant, RequestLoadItemDataByID, ITEM_DATA_LOAD_RESULT, C_AuctionHouse.GetItemKeyFromItem | **VERIFIED** объявления. ItemKey содержит itemID, itemLevel, itemSuffix и battlePetSpeciesID. Кэш предметов асинхронный. Название, itemLink и эвристика суффикса не служат постоянным ключом. Bonus key внешнего API автоматически не выводится. [Item][item] · [AuctionHouse][auction] |
| Открытие и обычный просмотр аукциона | AUCTION_HOUSE_SHOW/CLOSED, SendBrowseQuery, GetBrowseResults, AUCTION_HOUSE_BROWSE_RESULTS_UPDATED/ADDED, RequestMoreBrowseResults, HasFullBrowseResults | **VERIFIED** объявления и ветка Auctionator с постраничным просмотром. Завершение относится к конкретному запросу и фильтрам. Просмотр даёт агрегаты вроде minPrice и totalQuantity. Полное число лотов из него не следует. Охват и частота на EU live **UNVERIFIED**. [AuctionHouse][auction] · [Auctionator build 359][auctionator] |
| Поиск предмета или commodity | SendSearchQuery, GetNumItemSearchResults/GetItemSearchResultInfo, GetNumCommoditySearchResults/GetCommoditySearchResultInfo, ITEM_SEARCH_RESULTS_UPDATED, COMMODITY_SEARCH_RESULTS_UPDATED, HasFullItemSearchResults/HasFullCommoditySearchResults | **VERIFIED** объявления. У commodity есть уровни unitPrice и quantity. ItemSearch может содержать auctionID, quantity, bidAmount и buyoutAmount. Число строк commodity или продавцов не равно числу отдельных лотов. Шаг цены и масштаб значения лота проверяются отдельно на EU live, статус **UNVERIFIED**. [AuctionHouse][auction] |
| Полный снимок через replicate | ReplicateItems, REPLICATE_ITEM_LIST_UPDATE, GetNumReplicateItems, GetReplicateItemInfo, GetReplicateItemLink | **VERIFIED** объявления и ветки аддонов. EU live **UNVERIFIED**. AHledger и AH Tool поддерживают этот путь и описывают ориентир около 15 минут. Автор Forged сообщил, что вызов не давал результата в его тесте. В Auctionator 359 по умолчанию выбран browse, replicate включается отдельно. Объявление, кнопка «Full Scan» и наличие лимита не подтверждают полноту или единый интервал. [AuctionHouse][auction] · [AHledger][ahledger] · [AH Tool][ahtool] · [Forged FullScan][forged-scan] · [Auctionator][auctionator] |
| Ограничение запросов | IsThrottledMessageSystemReady, AUCTION_HOUSE_THROTTLED_SYSTEM_READY, AUCTION_HOUSE_THROTTLED_MESSAGE_DROPPED/QUEUED | **VERIFIED** сигналы. **RESTRICTED** по нагрузке на игру. Подтверждённые лимиты для сканера QuantCore отсутствуют. MVP — ручной ограниченный запрос, остановка при закрытии окна, дропе, смене запроса или таймауте, без циклического сканирования. [AuctionHouse][auction] · [Правила Blizzard][policy] |
| Собственные лоты | QueryOwnedAuctions, GetOwnedAuctions, GetOwnedAuctionInfo, HasFullOwnedAuctionResults, OWNED_AUCTIONS_UPDATED, AUCTION_HOUSE_AUCTION_CREATED, AUCTION_HOUSE_AUCTIONS_EXPIRED | **VERIFIED** объявления. Это персональный контур. Размещение и исчезновение не доказывают продажу. Доступность вне окна и полнота закрытых состояний на EU live **UNVERIFIED**. [AuctionHouse][auction] |
| Собственная покупка | AUCTION_HOUSE_PURCHASE_COMPLETED, COMMODITY_PURCHASE_SUCCEEDED, COMMODITY_PURCHASED, позднее inbox invoice | **VERIFIED** объявления. Ни одно из этих событий не гарантирует полный набор цены, количества и идентичности. Например, PURCHASE_COMPLETED указывает auctionID, COMMODITY_PURCHASED содержит itemID и quantity, а SUCCEEDED сам по себе без цены. Подтверждение записи — проверенная корреляция либо квитанция. Семантика на EU live **UNVERIFIED**. [AuctionHouse][auction] · [Blizzard MailFrame][mail-frame] |
| Продажи, отмены, истечения и почта | MAIL_SHOW, MAIL_INBOX_UPDATE, GetInboxNumItems, GetInboxHeaderInfo, GetInboxInvoiceInfo, GetInboxItemLink | **VERIFIED** вызовы в MailFrame и Journalator. Структурированная аукционная квитанция или проверенное уведомление может быть свидетельством личной операции. Время чтения почты отдельно от неизвестного времени сделки. Пропущенная, удалённая или неполная почта означает неизвестное покрытие. Обычная пересылка золота, локализованная строка без сверки и исчезновение лота не считаются продажей. Имена корреспондентов не экспортируются в рыночный ряд. [MailFrame][mail-frame] · [Ketho][ketho] · [Journalator AuctionMail][journal-mail] |
| Завершённые сделки всего рынка | Просмотр, лоты, локальные уведомления и персональная почта | **UNSUPPORTED** для предлагаемого источника. Поддерживаемого общего trade tape в этих материалах не найдено. Статистика предложения отделена от подтверждённых сделок. [AuctionHouse][auction] |
| Профессии и материалы | GetProfessions, C_TradeSkillUI.GetAllRecipeIDs, GetRecipeInfo, GetRecipeSchematic, GetChildProfessionInfo, TRADE_SKILL_SHOW/LIST_UPDATE | **VERIFIED** объявления или глобальный дамп и вызовы AnvilbookExport. Начинать с открытой профессии персонажа, известных рецептов, материалов и диапазона выхода. Готовность списка, варианты и качество реагентов на Forever EU **UNVERIFIED**. Себестоимость — производная оценка по разрешённым ценам. [TradeSkillUI][trade] · [Ketho][ketho] · [AnvilbookExport][anvil-export] |

Хранить наблюдаемые region/ruleset/house_scope с методом подтверждения. Blackwater/neutral — самостоятельный scope, не определяется фракцией персонажа. Числа домов REST-поставщика относятся к его namespace. Совпадающие числа, «Normal» и «PvE» или совпавшие цены не создают проверенную связь. EU/PvE/Alliance/111/set B остаётся настройкой рынка Umbral. [Фактические запросы TASK-001](API_VERIFICATION_REPORT.md) · [Независимое описание домов][houses]

## Аддоны и переиспользование

| Артефакт | Статическая проверка совместимости и поведения | Лицензия и решение |
| --- | --- | --- |
| Auctionator 359 | **VERIFIED** скачан официальный архив CurseForge, SHA-256 a423e99ef0620ecaafa543b3edd26d885220f3a7217992c5bf2256121c76a2b8, TOC 16001. Ветки browse и replicate различимы. Цена в локальной базе отражает наблюдение, а нажатия кнопок и tooltip не образуют журнал подтверждённых исполнений. | Пакет и страница издания указывают All Rights Reserved. Публичный Lua исследован без включения в проект. [Пакет 359][auctionator] · [Карточка][auctionator-main] |
| Journalator | **VERIFIED** TOC включает 16001, имена SavedVariables и обработчики почты найдены. Читает квитанции и различает сообщения об отмене/истечении. Записи зависят от того, какую почту игрок открыл или забрал. | Корневой MIT. Лицензии отдельных компонентов проверяются отдельно. QuantCore не копирует исходник и не читает сторонний журнал автоматически. [Репозиторий][journal] · [Монитор почты][journal-mail] |
| Forged ForeverAuctionHouse | **VERIFIED** TOC 16001 и постраничный browse. Автор сообщил о неудачном replicate. Настройки автосканирования проекта не переносятся. | MIT, только сверка подхода. [Репозиторий][forged] · [Скан][forged-scan] |
| AHledger Addon + Sync | **VERIFIED** TOC 16001 и исходник. Replicate, упаковка ответа, отслеживание SavedVariables внешним клиентом. **DOCUMENTED** предлагается reload и отдельное согласие на отправку. | Source-available, All Rights Reserved. Разрешены изучение и личная сборка для проверки. Перенос или распространение требует разрешения. [Аддон][ahledger-page] · [Код и условия][ahledger] |
| AH Tool Logger и Anvilbook Export | **VERIFIED** оба TOC включают 16001. Logger использует replicate, AHToolLoggerDB и личные лоты/почту. Anvilbook использует AnvilbookExportDB для сумок/профессий и демонстрирует отдельный файл для обратного обмена. Ряд путей Anvilbook относится к beta. | AH Tool — AGPL-3.0. Требования сети и распространения оценивать отдельно при интеграции. Anvilbook — MIT. Использованы как справочные реализации. [AH Tool][ahtool] · [Anvilbook][anvil] · [Исходник экспорта][anvil-export] |
| TradeSkillMaster 4.15 | **DOCUMENTED** издатель заявляет поддержку Forever и Desktop app. Формат и внутренние API пакета в рамках этой проверки не разбирались. | CurseForge указывает All Rights Reserved для аддона. Условия Desktop app требуют отдельной проверки. [Релиз TSM][tsm] · [Карточка аддона][tsm-license] |

Совместимость по TOC и наличие ветки кода отделены от успешной загрузки и runtime. Результат сетевого запроса и сохранение файлов относятся к ручному протоколу.

## Разрешения

- **DOCUMENTED.** Blizzard требует бесплатного доступа к аддону, видимого кода, соблюдения EULA, отсутствия рекламы и запросов пожертвований внутри аддона и соблюдения ограничений нагрузки. Видимый код сам по себе не лицензирует копирование. [Политика Blizzard][policy]
- **RESTRICTED.** EU EULA ограничивает неавторизованные сбор и чтение данных платформы и использование сторонних программ. Права на долговременное хранение, передачу на сервер, выдачу, коммерцию и ML проверяются по каждому источнику и операции. Player opt-in необходим для выбранных сценариев передачи, но не заменяет права Blizzard или третьей стороны. [EU EULA][eula]
- **UNVERIFIED.** Публичный вопрос об addon synchronization и сроках не дал официального разрешения, найденного в ходе проверки. Условия Developer API устанавливают максимальный 30-дневный TTL для данных, полученных через эти API. Экспорт через Addon имеет отдельное происхождение. Применимость указанного TTL к SavedVariables не установлена. TASK-001 остаётся BLOCKED. TTL-restricted PERSIST остаётся заблокированным. [Форум Blizzard][permission-thread] · [Условия Developer API][rest-terms] · [Политика QuantCore](../data/DATA_USAGE_POLICY.md)

Схема обмена, синтетические данные и протокол ручной проверки приведены в [контракте WoW Bridge](../data/WOW_BRIDGE_V1.md).

[launch]: https://news.blizzard.com/en-us/article/24302093/carve-a-new-path-with-world-of-warcraft-forever
[ui]: https://github.com/Gethe/wow-ui-source/tree/28a0b3411eda620d36866662e04400b8d27cdd2f/Interface/AddOns/Blizzard_APIDocumentationGenerated
[dump]: https://github.com/reckhou/WoWBlzCode/tree/bd44cdbe645becb3ab1df8b885dcca8c7bfa6a92
[ketho]: https://github.com/Ketho/BlizzardInterfaceResources/tree/bac27281b3eefc8d1cce526c96ad63a2039d41ad/Resources
[ptr]: https://us.forums.blizzard.com/en/wow/t/ptr-patch-1602-development-notes/2453136
[ptr-toc]: https://warcraft.wiki.gg/wiki/Patch_1.60.2/API_changes
[notes]: https://warcraft.wiki.gg/wiki/Patch_1.60.1/API_changes/notes
[unit]: https://github.com/Gethe/wow-ui-source/blob/28a0b3411eda620d36866662e04400b8d27cdd2f/Interface/AddOns/Blizzard_APIDocumentationGenerated/UnitDocumentation.lua
[events]: https://github.com/Ketho/BlizzardInterfaceResources/blob/bac27281b3eefc8d1cce526c96ad63a2039d41ad/Resources/Events.lua
[rules]: https://github.com/Gethe/wow-ui-source/blob/28a0b3411eda620d36866662e04400b8d27cdd2f/Interface/AddOns/Blizzard_APIDocumentationGenerated/GameRulesDocumentation.lua
[layer]: https://www.reddit.com/r/wowaddons/comments/1y1etab/addon_creators_todays_forever_patch_blanks_the/
[container]: https://github.com/Gethe/wow-ui-source/blob/28a0b3411eda620d36866662e04400b8d27cdd2f/Interface/AddOns/Blizzard_APIDocumentationGenerated/ContainerDocumentation.lua
[bank]: https://github.com/Gethe/wow-ui-source/blob/28a0b3411eda620d36866662e04400b8d27cdd2f/Interface/AddOns/Blizzard_APIDocumentationGenerated/BankDocumentation.lua
[item]: https://github.com/Gethe/wow-ui-source/blob/28a0b3411eda620d36866662e04400b8d27cdd2f/Interface/AddOns/Blizzard_APIDocumentationGenerated/ItemDocumentation.lua
[auction]: https://github.com/Gethe/wow-ui-source/blob/28a0b3411eda620d36866662e04400b8d27cdd2f/Interface/AddOns/Blizzard_APIDocumentationGenerated/AuctionHouseDocumentation.lua
[trade]: https://github.com/Gethe/wow-ui-source/blob/28a0b3411eda620d36866662e04400b8d27cdd2f/Interface/AddOns/Blizzard_APIDocumentationGenerated/TradeSkillUIDocumentation.lua
[mail-frame]: https://github.com/Gethe/wow-ui-source/blob/28a0b3411eda620d36866662e04400b8d27cdd2f/Interface/AddOns/Blizzard_MailFrame/MailFrame.lua
[journal]: https://github.com/Auctionator/Journalator/tree/4b353fb9e182f951d527a490e658fe1ed3e11aa4
[journal-util]: https://github.com/Auctionator/Journalator/blob/4b353fb9e182f951d527a490e658fe1ed3e11aa4/Journalator/Source/Utilities.lua
[journal-mail]: https://github.com/Auctionator/Journalator/blob/4b353fb9e182f951d527a490e658fe1ed3e11aa4/Journalator/Source/Monitor/AuctionMail.lua
[ahle-inv]: https://github.com/DeepCapt/ahledger-sync/blob/0b545fee1fda928d903e25f0d2d35373507c6950/addon/AHledger/Inventory.lua
[ahledger]: https://github.com/DeepCapt/ahledger-sync/tree/0b545fee1fda928d903e25f0d2d35373507c6950
[ahledger-page]: https://ahledger.com/addon
[ahtool]: https://github.com/JDolven/ah-tool/tree/b33beb595fa5c9fa98934909bf32df1f2c4486e9
[anvil]: https://github.com/traagel/anvilbook/tree/3b53a187aa71cb2fce03631c6405ccfa587fbd06
[anvil-export]: https://github.com/traagel/anvilbook/blob/3b53a187aa71cb2fce03631c6405ccfa587fbd06/src/anvilbook/addon/AnvilbookExport/AnvilbookExport.lua
[forged]: https://github.com/chromag316/Forged_ForeverAuctionHouse/tree/dcb81cb1068ce593737d14dd9cd1133ed21a21bb
[forged-scan]: https://github.com/chromag316/Forged_ForeverAuctionHouse/blob/dcb81cb1068ce593737d14dd9cd1133ed21a21bb/FullScan.lua
[auctionator]: https://www.curseforge.com/wow/addons/auctionator/files/10115300
[auctionator-main]: https://www.curseforge.com/wow/addons/auctionator
[tsm]: https://tradeskillmaster.com/news/tsm-4-15-brings-wow-forever-support-plus-new-desktop-app-1180
[houses]: https://foreverdb.net/auction-house/about
[policy]: https://us.forums.blizzard.com/en/wow/t/ui-add-on-development-policy/24534/1
[eula]: https://www.blizzard.com/en-gb/legal/08b946df-660a-40e4-a072-1fbde65173b1/blizzard-end-user-license-agreement
[permission-thread]: https://us.forums.blizzard.com/en/blizzard/t/wow-forever-%E2%80%93-api-authorization-addon-synchronization/60888
[tsm-license]: https://www.curseforge.com/wow/addons/tradeskill-master
[rest-terms]: https://www.blizzard.com/en-us/legal/a2989b50-5f16-43b1-abec-2ae17cc09dd6/blizzard-developer-api-terms-of-use
