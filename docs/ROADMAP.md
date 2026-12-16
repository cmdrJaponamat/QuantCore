# Дорожная карта QuantCore

**MASTER ROADMAP REVISION — APPROVED**

Phase 1 остаётся активной фазой проекта. Владелец утвердил ревизию и принял TASK-014. TASK-015 ожидает рассмотрения. Следующая реализация требует отдельного задания. Phase 1.5 требует отдельного указания владельца. Эта карта — единый источник статусов, приоритетов и зависимостей. [Карточки требований](tasks/BACKLOG.md) · [Исходный план Phase 1](PHASE_1.md) · [Архитектурная ревизия](ARCHITECTURE_REVIEW.md)

Приоритеты: P0 — обязательная предпосылка безопасности, качества или допуска к этапу, P1 — целевая функциональность этапа, P2 — последующее расширение. Приоритет применяется после прохождения зависимостей. Статусы: NOT_STARTED, IN_PROGRESS, BLOCKED, REVIEW, DONE.

В графе обычное ребро требует выполнения указанной задачи. † означает уже доступный артефакт без закрытия карточки. Для TASK-001 это исследование источников, для TASK-012 — существующие финансовый адаптер и контракты. ‡ означает критерий закрытия TASK-012. TASK-010 проверяет расписания на доступном артефакте TASK-012, циклической зависимости по завершению нет. Разрешение на использование реальных данных и право запуска фазы действуют независимо от технической готовности.

## Phase 1 — Data Infrastructure

Завершить проверяемый контур сбора, качества, хранения и восстановления с действующим контролем использования данных.

| ID | Задача | Зависимости | Приоритет | Статус |
| --- | --- | --- | --- | --- | --- |
| <a name="task-001"></a>TASK-001 | [Исследование источников рынка](tasks/BACKLOG.md#task-001) | — | P0 | BLOCKED |
| <a name="task-002"></a>TASK-002 | [Универсальные модели данных](tasks/BACKLOG.md#task-002) | TASK-001† | P0 | DONE |
| <a name="task-003"></a>TASK-003 | [Инициализация проекта](tasks/BACKLOG.md#task-003) | TASK-002 | P0 | DONE |
| <a name="task-004"></a>TASK-004 | [Контракт рыночного адаптера](tasks/BACKLOG.md#task-004) | TASK-003 | P0 | DONE |
| <a name="task-005"></a>TASK-005 | [Адаптер WoW Forever](tasks/BACKLOG.md#task-005) | TASK-004 | P0 | DONE |
| <a name="task-006"></a>TASK-006 | [Рыночное хранилище](tasks/BACKLOG.md#task-006) | TASK-004 | P0 | DONE |
| <a name="task-007"></a>TASK-007 | [Разовый Collector](tasks/BACKLOG.md#task-007) | TASK-005, TASK-006 | P0 | DONE |
| <a name="task-008"></a>TASK-008 | [Исторический импорт](tasks/BACKLOG.md#task-008) | TASK-007, TASK-012† | P0 | NOT_STARTED |
| <a name="task-009"></a>TASK-009 | [Контроль качества](tasks/BACKLOG.md#task-009) | TASK-007, TASK-012† | P0 | NOT_STARTED |
| <a name="task-010"></a>TASK-010 | [Расписание и надёжность сбора](tasks/BACKLOG.md#task-010) | TASK-008, TASK-009 | P0 | NOT_STARTED |
| <a name="task-011"></a>TASK-011 | [CLI и наблюдаемость сбора](tasks/BACKLOG.md#task-011) | TASK-010 | P0 | NOT_STARTED |
| <a name="task-012"></a>TASK-012 | [Валидация нескольких рынков](tasks/BACKLOG.md#task-012) | TASK-007, TASK-010‡ | P0 | REVIEW |
| <a name="task-013"></a>TASK-013 | [Итоговая интеграция Phase 1](tasks/BACKLOG.md#task-013) | TASK-011, TASK-012, TASK-014, TASK-015 | P0 | NOT_STARTED |
| <a name="task-014"></a>TASK-014 | [Семантика и метаданные MarketBar](tasks/TASK-014.md) | TASK-012† | P0 | DONE |
| <a name="task-015"></a>TASK-015 | [Жизненный цикл данных и TTL](tasks/TASK-015.md) | TASK-006, TASK-007 | P0 | REVIEW |
| <a name="task-016"></a>TASK-016 | [Проверка и выравнивание конфигурации](tasks/BACKLOG.md#task-016) | TASK-012† | P1 | NOT_STARTED |

## Phase 1.5 — Multi-User Infrastructure & WoW Integration

Пройти первый защищённый многопользовательский вертикальный срез. Исследование игрового API предшествует контрактам интеграции. Синтетический Push допустим при закрытом реальном канале.

| ID | Задача | Зависимости | Приоритет | Статус |
| --- | --- | --- | --- | --- | --- |
| <a name="task-017"></a>TASK-017 | [Проектирование первого многопользовательского среза](tasks/BACKLOG.md#task-017) | TASK-013 | P0 | NOT_STARTED |
| <a name="task-018"></a>TASK-018 | [Исследование Lua API WoW Forever](tasks/BACKLOG.md#task-018) | TASK-013 | P0 | NOT_STARTED |
| <a name="task-019"></a>TASK-019 | [Персональный домен, PostgreSQL и доступ](tasks/BACKLOG.md#task-019) | TASK-017 | P0 | NOT_STARTED |
| <a name="task-020"></a>TASK-020 | [Центральный HTTPS API и локализация](tasks/BACKLOG.md#task-020) | TASK-019, TASK-016 | P0 | NOT_STARTED |
| <a name="task-021"></a>TASK-021 | [Локальный клиент и SQLite](tasks/BACKLOG.md#task-021) | TASK-017 | P0 | NOT_STARTED |
| <a name="task-022"></a>TASK-022 | [Минимальный аддон и Bridge](tasks/BACKLOG.md#task-022) | TASK-018, TASK-021 | P0 | NOT_STARTED |
| <a name="task-023"></a>TASK-023 | [Дельты персональной синхронизации](tasks/BACKLOG.md#task-023) | TASK-020, TASK-021 | P0 | NOT_STARTED |
| <a name="task-024"></a>TASK-024 | [Персональный торговый журнал](tasks/BACKLOG.md#task-024) | TASK-022, TASK-023 | P0 | NOT_STARTED |
| <a name="task-025"></a>TASK-025 | [Общий Ingestion Layer и Push](tasks/BACKLOG.md#task-025) | TASK-009, TASK-015, TASK-018, TASK-020, TASK-022 | P1 | NOT_STARTED |
| <a name="task-026"></a>TASK-026 | [Доставка тестовой рекомендации](tasks/BACKLOG.md#task-026) | TASK-022, TASK-023 | P1 | NOT_STARTED |
| <a name="task-027"></a>TASK-027 | [Приёмка защищённого пилотного контура](tasks/BACKLOG.md#task-027) | TASK-024, TASK-025, TASK-026 | P0 | NOT_STARTED |

## Phase 2 — Market Analytics

Дать семантически корректное представление рынка, агрегацию, статистику и признаки. Общая аналитика технически независима от личной синхронизации после Phase 1.

| ID | Задача | Зависимости | Приоритет | Статус |
| --- | --- | --- | --- | --- | --- |
| <a name="task-028"></a>TASK-028 | [Market Representation Layer](tasks/BACKLOG.md#task-028) | TASK-013, TASK-014 | P0 | NOT_STARTED |
| <a name="task-029"></a>TASK-029 | [Агрегация MarketBar](tasks/BACKLOG.md#task-029) | TASK-028 | P0 | NOT_STARTED |
| <a name="task-030"></a>TASK-030 | [Статистика и аномалии](tasks/BACKLOG.md#task-030) | TASK-028, TASK-029 | P1 | NOT_STARTED |
| <a name="task-031"></a>TASK-031 | [Feature Engine и качество признаков](tasks/BACKLOG.md#task-031) | TASK-029, TASK-030 | P0 | NOT_STARTED |

TASK-029 опирается на контракт TASK-014 через TASK-028. TASK-031 использует ряды TASK-029 и проверки TASK-030. Смешивание торговых цен и цен предложения, подстановка объёма и чтение будущих ревизий исключаются из совместимых входов.

## Phase 3 — Strategy Engine & Backtesting

Оценивать базовые стратегии после издержек и допустить финансовый paper trading.

| ID | Задача | Зависимости | Приоритет | Статус |
| --- | --- | --- | --- | --- | --- |
| <a name="task-032"></a>TASK-032 | [Контракты и статистические стратегии](tasks/BACKLOG.md#task-032) | TASK-031 | P0 | NOT_STARTED |
| <a name="task-033"></a>TASK-033 | [Исполнение и бэктестинг](tasks/BACKLOG.md#task-033) | TASK-032 | P0 | NOT_STARTED |
| <a name="task-034"></a>TASK-034 | [Paper trading](tasks/BACKLOG.md#task-034) | TASK-033 | P1 | NOT_STARTED |

## Phase 4 — Machine Learning

Проверить полезность моделей на одинаковых временных периодах и обеспечить версионированную общую выдачу.

| ID | Задача | Зависимости | Приоритет | Статус |
| --- | --- | --- | --- | --- | --- |
| <a name="task-035"></a>TASK-035 | [Dataset Builder и временные разбиения](tasks/BACKLOG.md#task-035) | TASK-031, TASK-033 | P0 | NOT_STARTED |
| <a name="task-036"></a>TASK-036 | [Обучение CPU и baseline](tasks/BACKLOG.md#task-036) | TASK-035 | P1 | NOT_STARTED |
| <a name="task-037"></a>TASK-037 | [Сравнение моделей](tasks/BACKLOG.md#task-037) | TASK-036 | P1 | NOT_STARTED |
| <a name="task-038"></a>TASK-038 | [Model Registry, прогнозы и мониторинг](tasks/BACKLOG.md#task-038) | TASK-037 | P1 | NOT_STARTED |

## Phase 5 — Portfolio & Risk Management

Рассчитывать личный портфель, риск и рекомендации на клиенте. Эта ветка может идти после журнала и бэктеста параллельно ML.

| ID | Задача | Зависимости | Приоритет | Статус |
| --- | --- | --- | --- | --- | --- |
| <a name="task-039"></a>TASK-039 | [Портфель и персональный учёт](tasks/BACKLOG.md#task-039) | TASK-024, TASK-033 | P0 | NOT_STARTED |
| <a name="task-040"></a>TASK-040 | [Локальный риск и персонализация](tasks/BACKLOG.md#task-040) | TASK-039, TASK-032 | P0 | NOT_STARTED |

## Phase 6 — User Products

Поставить первый WoW-продукт, desktop и последующие интерфейсы. Первые интерфейсы аддона и клиента появляются раньше в Phase 1.5.

| ID | Задача | Зависимости | Приоритет | Статус |
| --- | --- | --- | --- | --- | --- |
| <a name="task-041"></a>TASK-041 | [Полный поддерживаемый WoW Addon](tasks/BACKLOG.md#task-041) | TASK-027, TASK-040 | P1 | NOT_STARTED |
| <a name="task-042"></a>TASK-042 | [Desktop Client, установка и обновления](tasks/BACKLOG.md#task-042) | TASK-027, TASK-040 | P1 | NOT_STARTED |
| <a name="task-043"></a>TASK-043 | [Web Terminal](tasks/BACKLOG.md#task-043) | TASK-027, TASK-040 | P2 | NOT_STARTED |
| <a name="task-044"></a>TASK-044 | [Уведомления и Telegram](tasks/BACKLOG.md#task-044) | TASK-041, TASK-042 | P2 | NOT_STARTED |

## Phase 7 — Expansion & Production Scaling

Запустить управляемый пилот, измерить ёмкость и добавлять рынки на существующих контрактах. Базовые эксплуатационные меры входят в предыдущие фазы.

| ID | Задача | Зависимости | Приоритет | Статус |
| --- | --- | --- | --- | --- | --- |
| <a name="task-045"></a>TASK-045 | [Закрытый пилот и эксплуатация](tasks/BACKLOG.md#task-045) | TASK-027, TASK-041, TASK-042 | P0 | NOT_STARTED |
| <a name="task-046"></a>TASK-046 | [Производственная масштабируемость](tasks/BACKLOG.md#task-046) | TASK-045 | P1 | NOT_STARTED |
| <a name="task-047"></a>TASK-047 | [Расширение рынков](tasks/BACKLOG.md#task-047) | TASK-028, TASK-034, TASK-045 | P2 | NOT_STARTED |

## Граф основных зависимостей

В таблицах выше перечислены все рёбра. Здесь показаны пути к приёмке фаз и допускаемые параллельные ветки.

```mermaid
flowchart TD
  A["TASK-007 + артефакт 012"] --> B["008 + 009"]
  B --> C["010 → 011"]
  C --> D["Проверка расписаний → закрытие 012"]
  A --> E["014 · контракт MarketBar"]
  R["TASK-006 + 007"] --> S["015 · контроль TTL"]
  S --> F
  C --> F["013 · приёмка Phase 1"]
  D --> F
  E --> F
  F --> G["017 + 018 · отдельный запуск Phase 1.5"]
  G --> H["019–024 · защищённый вертикальный срез"]
  H --> I["025–027 · Push, доставка и приёмка"]
  F --> J["028–031 · рыночная аналитика"]
  J --> K["032–034 · стратегии, backtest и paper trading"]
  K --> L["035–038 · ML и прогноз"]
  H --> M["039–040 · портфель и риск"]
  K --> M
  I --> N["041–044 · продукты"]
  M --> N
  N --> O["045–047 · пилот, замеры и новые рынки"]
```

## Рекомендуемый порядок

1. Рассмотреть результаты TASK-015. Следующая рекомендуемая задача — TASK-008, исторический импорт на разрешённых или синтетических данных. TASK-009 может идти параллельно по отдельному заданию.
2. После TASK-008 и TASK-009 выполнить TASK-010. Подключить периодическую очистку и подтвердить независимые расписания и представить TASK-012 к закрытию. Завершить TASK-011, затем пройти приёмку TASK-013 с учётом TASK-014 и TASK-015. TASK-016 можно выполнить независимо после существующего артефакта TASK-012 до TASK-020.
3. После отдельного разрешения на Phase 1.5 начать TASK-017 и TASK-018. Зафиксировать модель угроз, освоить минимальный срез с изоляцией и провести приёмку TASK-027 до допуска пользователей.
4. После TASK-013 ветка аналитики 028–031 технически независима от личных данных. Приоритет исполнения после Phase 1 у первой WoW-интеграции. После аналитики провести backtest. Портфель и локальный риск могут развиваться параллельно ML после своих зависимостей.
5. После TASK-027 и TASK-040 подготовить первый WoW-продукт в TASK-041 и TASK-042. Допуск к пилоту проходит в TASK-045. Выдачу ML-прогнозов добавлять после TASK-038 и проверки прав. После закрытого пилота измерять производственную ёмкость и подключать новые рынки по готовности условий.

## Ограничения запуска

TASK-001 остаётся BLOCKED. Дополнительные разрешения у Umbral Market запрашивать по текущему решению не планируется. Права на постоянную запись, архив, экспорт, использование для ML и выдачу результатов проверяются отдельно по источнику. Реальный Push требует подтверждённого API и условий использования. Обязательный TTL требует управляемой очистки до включения регулярного сбора таких данных. Синтетические тесты позволяют двигать внутренние контракты, не меняя этих решений. [Политика данных](data/DATA_USAGE_POLICY.md)
