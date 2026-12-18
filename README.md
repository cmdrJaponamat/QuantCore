# QuantCore

Многопользовательская платформа количественного анализа, рекомендаций и портфелей. Первый пользовательский продукт запланирован для World of Warcraft Forever. В текущей реализации доступны рыночные модели, SyntheticAdapter, Umbral Market, Kraken Spot через CCXT, разовый Collector, DuckDB, разрешённые JSON.gz и Parquet, идемпотентность, ревизии и чтение as-of. Базовый персональный домен и PostgreSQL-репозиторий доступны через серверный extra personal. Доступны тестовый Central API, локальный клиент, аддон и персональная синхронизация на синтетических данных. Статистический фундамент работает с ценовыми рядами и доступными на каждый момент версиями наблюдений.

Статус задач и допуск к следующим этапам указаны в [дорожной карте](docs/ROADMAP.md). Карта проектного контекста и порядок передачи работы между компьютерами описаны в [рабочем процессе](docs/WORKFLOW.md).

## Установка и запуск

Из корня клонированного репозитория выполните команды. Требуется [uv](https://docs.astral.sh/uv/getting-started/installation/) версии 0.13.16 или новее. Точная версия Python задана в `.python-version`.

```bash
uv python install 3.12.16
uv sync --locked
uv run python -m quantcore
```

Приложение выведет версию и сообщение об успешной инициализации. Установка Python и зависимостей требует доступа к соответствующим репозиториям при пустом кэше. Запуск и тесты после установки работают офлайн.

## Персональный PostgreSQL

Для серверного контура используется `uv sync --locked --extra personal`. Изолированный запуск, миграция, роли и интеграционные тесты описаны в [TASK-019](docs/tasks/TASK-019.md).

## Central API

```bash
uv sync --locked --extra server
uv run --extra server quantcore-api
```

Для запуска нужен runtime DSN одноразовой PostgreSQL из `QUANTCORE_PERSONAL_POSTGRES__DSN`. Сервер разработки слушает только loopback. `GET /api/v1/health` и `GET /api/v1/readiness` доступны для локальной диагностики. Личные запросы используют тестовую сессию из доверенной фикстуры. `quantcore-api --openapi` выводит контракт без открытия соединения. [Параметры и маршруты](docs/data/CENTRAL_API_V1.md)

## Локальный клиент

```bash
uv sync --locked --extra client
uv run --offline --locked --extra client pytest tests/client
```

Используйте `QuantCoreClient` с выданной на тестовом стенде сессией. Клиент хранит секрет в системном vault, а привязку, кэш и очередь изменений — в отдельной SQLite. [Интеграция и настройки](docs/data/LOCAL_CLIENT.md)

## WoW Forever Addon и Bridge

Аддон вручную готовит снимок персонажа, сумок и золота. Клиент читает собственные SavedVariables как данные и сохраняет подтверждённый снимок в локальную очередь. [Установка аддона и протокол для Forever EU](docs/tasks/TASK-022.md#установка-и-ручная-проверка-в-forever-eu)

## Персональная синхронизация

Тестовый контур поддерживает bootstrap, дельты и пакетные квитанции для выбранных личных сущностей. Для сквозного теста используются Lua 5.1, доверенно допущенная синтетическая фикстура и временная PostgreSQL. Реальные игровые снимки остаются локальными. [Контракт и проверка TASK-023](docs/tasks/TASK-023.md)

## Конфигурация

Размер распакованного Bronze-конверта ограничен настройкой `QUANTCORE_RAW_MAX_UNCOMPRESSED_BYTES`. Значение по умолчанию — 67 108 864 байта. [Контракт архивов и результаты ревью](docs/PHASE_1_INDEPENDENT_REVIEW.md)

Порядок от низшего приоритета к высшему — defaults → JSON через `--config` → `.env` → переменные процесса → CLI. Скопируйте `.env.example` в `.env` и раскомментируйте нужные настройки. Относительные пути и `.env` разрешаются из рабочей директории. [Справочник конфигурации и миграция](docs/data/CONFIGURATION.md)

| Переменная | По умолчанию | Допустимые значения |
| --- | --- | --- |
| `QUANTCORE_ENVIRONMENT` | `development` | `development`, `test`, `synthetic`, `production` |
| `QUANTCORE_LOG_LEVEL` | `INFO` | `DEBUG`, `INFO`, `WARNING`, `ERROR`, `CRITICAL` |
| `QUANTCORE_DATA_DIR` | `data` | Непустой путь |
| `QUANTCORE_CONFIG_DIR` | `configs` | Непустой путь |
| `QUANTCORE_TIMEZONE` | `UTC` | `UTC` |

При ошибке конфигурации приложение сообщает имя настройки и завершает работу с кодом 2. Журнал QuantCore пишет в stderr и указывает UTC-время, уровень, имя модуля и сообщение. Локальные данные храните в игнорируемом Git каталоге `data/`, синтетические образцы — в `tests/fixtures/`.

## Проверки

```bash
uv run pytest
uv run ruff check .
uv run ruff format --check .
uv run python -m quantcore
git diff --check
```

Для подтверждения офлайн-запуска в уже установленном окружении выполните `uv run --offline --locked pytest`.

## Исторические источники

H.10 поддерживает шесть справочных валютных рядов. Локальный адаптер Kraken OHLCVT принимает синтетические CSV. Подключение выполняется программно через Backfill, а аналитика читает доступные редакции справочных курсов с проверкой политики. [Исторические адаптеры и пример проверки](docs/research/HISTORICAL_ADAPTERS.md)

## Синтетический адаптер

В установленном окружении можно выполнить этот пример без сети и API-ключей.

```python
from quantcore.adapters.base import SnapshotRequest
from quantcore.adapters.synthetic import SyntheticAdapter

adapter = SyntheticAdapter()
result = adapter.fetch_snapshot(SnapshotRequest(market=adapter.market_mapping))
print(result.source_type, result.status, len(result.observations))
```

Вывод — `SYNTHETIC NEW 3`. Варианты результата, контракт и классификация ошибок описаны в [TASK-004](docs/tasks/TASK-004.md).

## Umbral Market

Текущий источник WoW Forever — Umbral Market. Настройки читаются из `.env` и переменных процесса. По умолчанию выбран EU PvE Alliance, дом 111, set B.

| Настройка после `QUANTCORE_UMBRAL_` | Значение по умолчанию |
| --- | --- |
| `BASE_URL` | `https://umbralmarket.com/api/forever/v1/` |
| `REGION`, `SOURCE_SET`, `FACTION`, `HOUSE_ID`, `RULESET` | `eu`, `B`, `alliance`, `111`, `normal` |
| `CONNECT_TIMEOUT`, `READ_TIMEOUT` | 8 и 20 секунд |
| `USER_AGENT` | `QuantCore/0.1 (Umbral Market integration)` |

Один тестовый запрос с нормализацией в памяти запускается вручную:

```bash
uv run python scripts/inspect_umbral.py
```

Команда требует сеть. Запускайте её с учётом часовой частоты обновления дома и рекомендаций источника. Скрипт выводит статистику и атрибутированные цены. История, долгосрочный архив и использование в ML не входят в этот сценарий. [Карточка TASK-005 и результаты](docs/tasks/TASK-005.md) · [Data by Umbral Market](https://umbralmarket.com/forever)

## Локальное хранилище

Этот пример использует временную базу и синтетический источник.

```python
from datetime import UTC, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory

from quantcore.adapters.base import SnapshotRequest
from quantcore.adapters.synthetic import SyntheticAdapter
from quantcore.storage.duckdb import DuckDBStorage

adapter = SyntheticAdapter(observed_at=datetime.now(UTC) - timedelta(seconds=5))
result = adapter.fetch_snapshot(SnapshotRequest(market=adapter.market_mapping))
with TemporaryDirectory() as directory:
    with DuckDBStorage(Path(directory) / "market.duckdb") as storage:
        saved = storage.save_snapshot(result)
        print(saved.status, len(storage.read_observations()))
```

Вывод — `SAVED 3`. Нагрузочная проверка запускается отдельно командой `uv run --offline --locked python scripts/benchmark_storage.py`. Доступ к сети и реальные рыночные данные ей не нужны. [Схема, политика и результаты](docs/tasks/TASK-006.md)

## Разовый сбор данных

```bash
uv run python scripts/collect_once.py --source synthetic --mode persist --db /tmp/quantcore-collector.duckdb
uv run python scripts/collect_once.py --source umbral --mode dry-run
```

Первая команда выполняет полный цикл на синтетических данных. Для `persist` путь `--db` можно задать явно, по умолчанию используется `<source>.duckdb` в каталоге данных из конфигурации. Вторая команда обращается к Umbral Market один раз, обрабатывает данные в памяти и выводит только статистику с атрибуцией источника. `dry-run` используется по умолчанию для обоих источников.

Скрипт выводит JSON-отчёт. Коды завершения — `0` для `SUCCESS`, `EMPTY` и `NO_UPDATE`, `1` при ошибке сбора или записи, `2` при запрете политики или ошибке запуска, `3` для `PARTIAL`. [Режимы, отчёты и восстановление](docs/tasks/TASK-007.md)

## Публичные свечи Kraken

```bash
uv run python scripts/collect_once.py --source ccxt --mode dry-run
```

Команда запрашивает по пять часовых свечей для BTC/USD и ETH/USD и выводит JSON-отчёт для каждого ряда. Настройки `QUANTCORE_CCXT_*` перечислены в [примере окружения](.env.example). Для инструментов и таймфреймов используются JSON-массивы. `--db` задаёт путь для записи, если политика источника её разрешает. Для Kraken права на архив, экспорт и ML остаются неподтверждёнными. Публичный запуск обрабатывает данные в памяти. [Модель, ограничения и проверка](docs/tasks/TASK-012.md)

## Исторический импорт

Окна задаются как `[start, end)` в UTC, с границами по выбранному разрешению. Пример записывает только синтетические данные. Для возобновления повторите тот же запрос и путь к базе с `--resume-id` из JSON-отчёта. Бюджет применяется к одному запуску, накопительный счётчик сохраняется по заданию.

```bash
uv run --offline --locked python scripts/backfill.py --source synthetic --mode persist \
  --start 2026-12-15T00:00:00Z --end 2026-12-15T06:00:00Z --resolution 1h \
  --batch-size 2 --request-budget 3 --db /tmp/quantcore-backfill.duckdb
```

По умолчанию действует `dry-run`. В этом режиме `--checkpoint-dir` нужен только для продолжения задания и хранит технические метаданные. Для CCXT `--instrument` принимает настроенный символ, для Umbral — ID предмета или `ID:bkey`. Параметры можно повторять. При ограничении частоты или временной ошибке отчёт показывает следующий шаг и, при наличии, `retry_at`. Код 0 обозначает завершённый импорт или отсутствие данных, 1 — ошибку импорта, 2 — ошибку ввода или блокировку политики, 3 — частичное покрытие, 4 — прерывание. Права на постоянную запись реальной истории Umbral и Kraken по-прежнему не подтверждены. [Отчёт и ограничения TASK-008](docs/tasks/TASK-008.md)

## Оценка качества данных

Collector и Backfill используют общие проверки. В отчёте раздельно отражаются отклонённые записи, предупреждения, полнота, свежесть, дубли и ревизии. В режиме PERSIST разрешённые аннотации сохраняются в DuckDB v6. Статистическое предупреждение сохраняет приемлемую запись и её исходную цену.

Настройки качества задаются полями `QUANTCORE_QUALITY__*`. Например, `STALE_AFTER=PT2H`, `MINIMUM_RETURNS`, `MAX_FINDINGS`. Для воспроизводимого профилирования используйте `uv run --offline --locked python scripts/benchmark_quality.py`. [Результаты TASK-009](docs/tasks/TASK-009.md) · [Контракт и ограничения](docs/decisions/ADR-009-market-data-quality.md)

## Диагностика срока хранения

PLAN открывает существующую базу актуальной версии только для чтения. EXECUTE удаляет просроченные данные и завершает прерванные файловые операции. Передавайте каталоги, которые использовались для записи. По умолчанию каталог управляемых Parquet совпадает с каталогом базы.

```bash
uv run --offline --locked python scripts/retention.py --db data/market.duckdb
uv run --offline --locked python scripts/retention.py --mode execute --db data/market.duckdb --raw-dir data/bronze
uv run --offline --locked python scripts/benchmark_retention.py
```

Настройки `QUANTCORE_RETENTION_BATCH_SIZE`, `QUANTCORE_RETENTION_RAW_DIR` и `QUANTCORE_RETENTION_EXPORTS_DIR` можно задать в `.env`. Параметры команды имеют приоритет. Отчёт возвращает JSON с числом операций и кодами ошибок. Код 0 обозначает завершённую операцию, 1 — частичный результат или оставшуюся очередь, 2 — ошибку входных данных или открытия базы. Продолжайте EXECUTE на том же каталоге, если в отчёте остались операции. Для периодического применения используется Scheduler. [Миграция, файловые границы и физическое удаление](docs/decisions/ADR-015-retention-lifecycle.md)

## Планировщик сбора и очистки

```bash
uv run --offline --locked python scripts/run_scheduler.py --config configs/scheduler.example.json --duration 6
```

Пример запускает только синтетический сбор и очистку, пишет временные для разработки данные в `data/scheduler-demo.*` и выводит JSON-отчёты. Пути задаются в конфигурации и считаются относительно рабочего каталога. Для ограничения диагностического прогона доступны `--duration` и `--max-iterations`. Сетевые привязки требуют явного `--allow-network`. Для планового сохранения нужен включённый job очистки. Умбрал и Kraken сохраняют текущие ограничения PERSIST.

Расписание, смещение и задержка публикации задаются для каждой задачи. Общий бюджет поставщика действует на его задания и повторы. `--trigger JOB_ID` запускает настроенный разовый Backfill, `--resume JOB_ID` снимает приостановку после исправления постоянной ошибки. [Пример конфигурации](configs/scheduler.example.json) · [Отчёты и эксплуатационные ограничения](docs/tasks/TASK-010.md)

## Единый CLI и диагностика

```bash
uv run --offline --locked quantcore --help
uv run --offline --locked quantcore --locale ru --config configs/scheduler.example.json config validate
uv run --offline --locked quantcore --config configs/scheduler.example.json scheduler run --duration 6
uv run --offline --locked quantcore --config configs/scheduler.example.json status --format json
uv run --offline --locked quantcore collect --source synthetic
```

Команды `health`, `metrics` и `doctor` читают локальное состояние. `retention plan` показывает объём запланированной очистки, `retention execute` выполняет её явно. Сетевой режим единого CLI включается флагом `--allow-network`. Для разового сбора и Backfill по умолчанию действует `dry-run`. JSON-результаты выводятся в stdout, операционные логи — в stderr. [Команды, параметры и коды](docs/tasks/TASK-011.md)

## План межрыночных исследований

TASK-051 проверила воспроизводимый статистический протокол на ограниченной допущенной истории H.10 до финальной выборки. [Результаты и ограничения](docs/research/TASK-051-REPORT.md) · [План отдельного расширения истории](docs/research/TASK-051-HISTORY-PLAN.md).

Feature Engine v1 рассчитывает версионируемые признаки одной однородной `PriceSeries` по заданным cutoff. Пакетный вызов — `quantcore.research.compute_features`, последовательный — `FeatureEngine.advance`. [Формулы, ограничения и измерения](docs/research/FEATURE_ENGINE_V1.md). Окончательный выбор признаков для ML пока не сделан.

Ревизия II предлагает раннее исследовательское подключение финансовых классов, событийный контур и сравнение моделей на совместимых временных окнах. Первым кандидатом после Crypto рассматривается Forex. Первый пользовательский продукт остаётся ориентирован на WoW Forever. Новые адаптеры и сценарии включаются по проверенным возможностям источников, правам и измеренной стоимости. [Дорожная карта](docs/ROADMAP.md) · [Протокол исследования](docs/research/CROSS_MARKET_PROTOCOL.md) · [План сравнения событийных источников](docs/research/EVENT_SOURCE_RESEARCH_PLAN.md)

## Документация проекта

- [Карта модулей, тестов и документации](PROJECT_MAP.md)
- [Описание и цели](PROJECT.md)
- [Целевая архитектура](docs/ARCHITECTURE.md)
- [Результаты ревизии и проверки TASK-012](docs/ARCHITECTURE_REVIEW.md)
- [План развития и статусы задач](docs/ROADMAP.md)
- [Детальный план Phase 1](docs/PHASE_1.md)
- [Схема и требования к данным](docs/DATA_SCHEMA.md)
- [Журнал изменений](docs/CHANGELOG.md)
- [Правила для ассистента](AGENTS.md)
