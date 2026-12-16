# QuantCore

Модульная платформа алгоритмической торговли. Первый рынок — европейский аукцион World of Warcraft: Forever. Сейчас доступны инициализация приложения, модели предложения и синтетический адаптер.

## Установка и запуск

Из корня клонированного репозитория выполните команды. Требуется [uv](https://docs.astral.sh/uv/getting-started/installation/) версии 0.13.16 или новее. Точная версия Python задана в `.python-version`.

```bash
uv python install 3.12.16
uv sync --locked
uv run python -m quantcore
```

Приложение выведет версию и сообщение об успешной инициализации. Установка Python и зависимостей требует доступа к соответствующим репозиториям при пустом кэше. Запуск и тесты после установки работают офлайн.

## Конфигурация

Значения по умолчанию подходят для первого запуска. Для локальных настроек можно скопировать `.env.example` в `.env`. Переменные процесса имеют приоритет над `.env`. Файл читается из рабочей директории. Относительные пути задаются относительно неё.

| Переменная | По умолчанию | Допустимые значения |
| --- | --- | --- |
| `QUANTCORE_ENVIRONMENT` | `development` | `development`, `test`, `production` |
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

## Документация проекта

- [Описание и цели](PROJECT.md)
- [Архитектура](docs/ARCHITECTURE.md)
- [План развития и статусы задач](docs/ROADMAP.md)
- [Детальный план Phase 1](docs/PHASE_1.md)
- [Схема и требования к данным](docs/DATA_SCHEMA.md)
- [Журнал изменений](docs/CHANGELOG.md)
- [Правила для ассистента](AGENTS.md)
