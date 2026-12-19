# Карта QuantCore

Выберите область работы и читайте связанный раздел или карточку.
Режим работы описан в [AGENTS.md](AGENTS.md).

| Область | Код и входы | Где проверять |
| --- | --- | --- |
| Домен и конфигурация | [core](src/quantcore/core/), [config.py](src/quantcore/config.py), [шаблоны](configs/) | [unit](tests/unit/), [схема](docs/DATA_SCHEMA.md), [настройки](docs/data/CONFIGURATION.md) |
| Сбор и обработка | [adapters](src/quantcore/adapters/), [connectors](src/quantcore/connectors/), [collector](src/quantcore/collector/), [backfill](src/quantcore/backfill/), [quality](src/quantcore/quality/), [storage](src/quantcore/storage/) | [unit](tests/unit/), [integration](tests/integration/), [политика данных](docs/data/DATA_USAGE_POLICY.md) |
| Запуск и диагностика | `quantcore`, [cli](src/quantcore/cli/), [scheduler](src/quantcore/scheduler/), [observability](src/quantcore/observability/), [развёртывание](deploy/), [скрипты](scripts/) | [README](README.md), [инструкции эксплуатации](docs/operations/) |
| API, клиент и WoW | `quantcore-api`, [api](src/quantcore/api/), [personal](src/quantcore/personal/), [client](src/quantcore/client/), [аддон](addons/QuantCoreForever/) | [client](tests/client/), [contract](tests/contract/), [integration](tests/integration/), [архитектура API](docs/ARCHITECTURE.md#api-безопасность-и-синхронизация) |
| Аналитика, события и ML | [библиотека](src/quantcore/research/), [исследовательские команды](scripts/research/), [подготовка полей GDELT](scripts/prepare_event_identity.py), [снимок событий](scripts/process_event_archive.py), [идентификация](src/quantcore/research/event_identity.py) | [локальные правила](src/quantcore/research/AGENTS.md), [тесты](tests/research/), [протоколы и отчёты](docs/research/) |

| Публичная точка входа | Внутренние границы |
| --- | --- |
| [DuckDBStorage](src/quantcore/storage/duckdb.py) | Транзакции и запись в классе, as-of выборки снимков и предложений в [snapshots](src/quantcore/storage/snapshots.py). |
| [QualityEngine](src/quantcore/quality/engine.py) | Координация проверок и история в движке, [сбор результатов](src/quantcore/quality/assessment.py), [покрытие и свежесть](src/quantcore/quality/coverage.py). |
| [PostgresPersonalStore](src/quantcore/personal/postgres.py) | Пул и установка контекста в хранилище, операции и страницы синхронизации в [репозитории](src/quantcore/personal/postgres_repository.py). |
| [Inspector](src/quantcore/observability/inspection.py) | Отчёты и диагностика в инспекторе, [read-only чтение источников](src/quantcore/observability/inspection_sources.py). |
| [Collector](src/quantcore/collector/collector.py) | Оркестрация, авторизация и запись в сборщике, [получение и проверка ответов](src/quantcore/collector/responses.py). |
| [Scheduler](src/quantcore/scheduler/engine.py) | Координатор расписания и состояния, [исполнение заданий и лимиты запросов](src/quantcore/scheduler/worker.py). |
| [LocalStore](src/quantcore/client/sqlite.py) | Транзакции, привязка профиля и очередь в хранилище, [кэш, tombstone и курсор](src/quantcore/client/sqlite_cache.py). |
| [BackfillEngine](src/quantcore/backfill/engine.py) | Обход страниц и контрольные точки в движке, [интервалы покрытия и итоговый отчёт](src/quantcore/backfill/reporting.py). |

| Группа скриптов | Назначение |
| --- | --- |
| Operational · [scripts/](scripts/) | Сборщики, импорт, обработка архива и диагностика по прежним путям. Здесь же находятся совместимые точки входа для перенесённых действующих команд и локального сценария завершения импорта GDELT. |
| Research · [scripts/research/](scripts/research/) | Построение наборов ECB, сравнение baseline, контроль признаков и проверка кандидата. |
| Archive · [scripts/archive/](scripts/archive/) | Завершённые пилоты, исследования и прогоны обучения. Команды воспроизведения приведены в соответствующих отчётах. |
| Shared · [scripts/shared/](scripts/shared/) | Проверяемое чтение предшествующего holdout снимка ECB для baseline и построителя наборов. |

Команды из вложенных каталогов запускайте из корня через
`python -m scripts.<группа>.<модуль>`. Исследовательские и служебные
реализации используют общие компоненты. Архив использует их для
воспроизведения прежних результатов.

| Что нужно узнать | Авторитетный источник |
| --- | --- |
| Назначение проекта | [PROJECT.md](PROJECT.md) |
| Действующая архитектура и принятые решения | [Архитектура](docs/ARCHITECTURE.md), конкретное решение в [ADR](docs/decisions/) |
| Планирование, зависимости и допуск | Соответствующий раздел [дорожной карты](docs/ROADMAP.md) |
| Объём и приёмка | Конкретная [карточка](docs/tasks/) или раздел [BACKLOG](docs/tasks/BACKLOG.md), исходные требования фазы в [PHASE_1](docs/PHASE_1.md) |
| Обязательные инструкции, Git и перенос работы | [AGENTS.md](AGENTS.md), [WORKFLOW.md](docs/WORKFLOW.md) для работы между ПК |
| Версии и проверки | [pyproject.toml](pyproject.toml), [uv.lock](uv.lock), [CI](.github/workflows/ci.yml) |
| История и фактические результаты | [Журнал](docs/CHANGELOG.md), карточка, отчёт и связанный коммит |

REVIEW в ADR означает предложение до приёмки. Исторический отчёт
описывает свой этап. Актуальный статус берите из документа,
отвечающего за соответствующий уровень планирования.
