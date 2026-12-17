# TASK-019 — PostgreSQL Personal Domain & Tenant Isolation

**Статус — DONE.** TASK-018 принята. Дорожная карта и ограничения на рыночные данные сохраняются. [Дорожная карта](../ROADMAP.md#task-019) · [ADR-019](../decisions/ADR-019-postgres-personal-domain.md)

## Реализация

- Платформонезависимые Pydantic-модели включают пользователя, игровые профили, персонажей, клиентские установки, портфели и позиции, кошельки и балансы, инвентарь, транзакции, лоты, настройки и согласия. Активы используют namespace, ID и необязательный вариант. Игровые и финансовые записи используют один репозиторий. Общая история рынка остаётся в DuckDB.
- PostgreSQL хранит личные объекты по `(tenant_id, id)`. Все связи между ними составные. Идентификатор аккаунта, тенант и установка назначаются доверенным сервером. В MVP один владелец на тенант, несколько профилей, персонажей, портфелей и устройств. Отдельные группы участников и делегирование отложены.
- Суммы и количества сохраняются точно. PostgreSQL domain использует numeric с проверками до 20 целых и 18 дробных разрядов. Избыточная дробная точность отклоняется без округления. Pydantic отклоняет float. UTC timestamps передаются в timestamptz. Неизвестные цена и время события остаются NULL. Единица котировки хранится явно, включая copper для игрового золота.
- `PostgresPersonalStore.transaction(TrustedTenantContext)` выдаёт ограниченный по времени жизни репозиторий. Он читает, записывает, проверяет версии и формирует квитанции. Дальнейший API должен отправлять подтверждение только после успешного выхода из транзакции. `provision_user` создаёт область и первую установку локальным оператором. Это не публичный способ регистрации.
- `put/delete/revoke_installation` принимают base_revision и mutation_id. Точный повтор возвращает исходную квитанцию. Повтор с другим содержимым и устаревшие версии отклоняются. Повтор удаления идемпотентен, удалённый ID не создаётся заново через устаревшее изменение. Личные сделки append-only, исправление хранится отдельной записью со ссылкой в той же области. Для подтверждённых source_event_ref использовать версионированное пространство источника. Неподтверждённые операции могут сосуществовать для последующей сверки.
- `changes(after, through, limit)` возвращает упорядоченные метаданные изменения, включая tombstones и верхнюю границу. Это основа delta sync. Журнал и квитанция фиксируются в той же транзакции, что объект. Payload старых версий, срок хранения журнала, клиентские подписанные курсоры, bootstrap и сетевой обмен относятся к TASK-023.

## Роли и изоляция

| Роль | Возможности |
| --- | --- |
| Администратор PostgreSQL | Создаёт отдельную БД и роли. Управляет резервированием и восстановлением вне runtime. |
| quantcore_personal_owner | Владелец схемы, запускает миграции и операторскую первичную регистрацию. FORCE RLS действует и для владельца при обычных запросах. Мигратор не обслуживает приложение. |
| quantcore_personal_runtime | Разрешённый DML в схеме personal при действующем контексте. Роль без SUPERUSER, BYPASSRLS, DDL, TRUNCATE, чтения миграционного журнала и доступа к произвольной схеме рынка. Обновление личных событий и журналов недоступно. |

Runtime-пул отклоняет административные, обходящие и переключённые роли. Транзакция включает RLS, фиксирует поисковый путь и передаёт tenant через `set_config(..., true)`. Без контекста RLS закрывает строки. Проверка membership реализована как одно активное владение и соответствие установки. При неверном аккаунте, чужой или отозванной установке транзакция не выдаёт репозиторий. GUC задаётся доверенным приложением. PostgreSQL не удостоверяет личность конечного пользователя, поэтому runtime DSN и произвольный SQL остаются внутри доверенного серверного процесса. Нельзя конструировать TrustedTenantContext из переданного клиентом user_id. [Политики RLS](https://www.postgresql.org/docs/18/ddl-rowsecurity.html)

Транзакции одного тенанта последовательно удерживают блокировку строки tenant_streams, включая чтение и проверки устройства. Чтения и записи другого тенанта используют отдельное соединение. Не держать транзакцию во время сетевых операций и ожидания пользователя. Ограничения пула передаются конструктору, задержки на одном активном тенанте измеряются перед пилотом. Runtime не имеет доступа к схемам DuckDB или роли мигратора.

## Отзыв и удаление

Отзыв установки записывает необратимую отметку, ревизию, событие и аудит. После её коммита следующая операция с этой установкой отклоняется. Согласие и отказ фиксируются версией и аудитом с назначением, версией и значением. Эти записи описывают пользовательское решение. Они не выдают право на общую аналитику, ML, рыночный Push или архив. TASK-001 BLOCKED, TTL-restricted PERSIST по-прежнему закрыт.

Проверка намерения владельца предшествует `purge_user` в будущей границе авторизации. Операция очищает активную БД, включая проекции, устройства, аудит и квитанции целевого тенанта. Контексты удалённого тенанта перестают работать. SQL DELETE не гарантирует удаления байтов из WAL, снимков и резервных копий. Для реального запуска нужен независимо сохраняемый минимальный журнал актуальных удалений и отзывов, изоляция восстановленной базы до их применения, ограничения срока хранения копий и проверка RPO/RTO. Офлайн-устройство очищает локальные данные по контракту клиента после восстановления связи. Ранее скопированные данные недоверенного устройства удалённо не контролируются. [Модель пилота](../data/PILOT_SECURITY_AND_CAPACITY.md)

## Локальный запуск

Для Linux нужны утилиты PostgreSQL 18 и uv. Серверный extra устанавливается отдельно. Обычный запуск QuantCore остаётся без PostgreSQL. Следующий пример поднимает изолированную тестовую базу без TCP. Режим trust ограничен Unix socket в каталоге текущего пользователя с правами 0700. Для общего хоста требуется отдельная настройка аутентификации. Команды рассчитаны на пустой временный каталог.

```bash
uv sync --locked --extra personal
qc_pg_dir=$(mktemp -d)
initdb -D "$qc_pg_dir/cluster" --username=postgres --no-locale --encoding=UTF8 \
  --auth-local=trust --auth-host=reject
pg_ctl -D "$qc_pg_dir/cluster" -l "$qc_pg_dir/postgres.log" \
  -o "-c listen_addresses='' -k $qc_pg_dir" -w start

psql -h "$qc_pg_dir" -U postgres -d postgres -v ON_ERROR_STOP=1 <<'SQL'
CREATE ROLE quantcore_personal_owner LOGIN NOSUPERUSER NOBYPASSRLS NOCREATEROLE NOCREATEDB;
CREATE ROLE quantcore_personal_runtime LOGIN NOSUPERUSER NOBYPASSRLS NOCREATEROLE NOCREATEDB;
CREATE DATABASE quantcore_personal OWNER quantcore_personal_owner;
SQL

export QUANTCORE_LOCAL_OWNER_DSN="host=$qc_pg_dir dbname=quantcore_personal user=quantcore_personal_owner"
export QUANTCORE_LOCAL_RUNTIME_DSN="host=$qc_pg_dir dbname=quantcore_personal user=quantcore_personal_runtime"
uv run --offline --locked --extra personal python - <<'PY'
from os import environ
from uuid import uuid4

from quantcore.personal.admin import apply_migrations, provision_user
from quantcore.personal.models import UserPreferences
from quantcore.personal.postgres import PostgresPersonalStore

owner = environ["QUANTCORE_LOCAL_OWNER_DSN"]
runtime = environ["QUANTCORE_LOCAL_RUNTIME_DSN"]
apply_migrations(owner)
actor = provision_user(owner, issuer="synthetic", subject=str(uuid4()), installation_name="Local fixture")
with PostgresPersonalStore(runtime) as store:
    with store.transaction(actor) as repo:
        preferences = UserPreferences(id=uuid4(), locale="ru")
        repo.put(preferences, base_revision=0, mutation_id=uuid4())
        assert repo.get(UserPreferences, preferences.id).value == preferences
PY

pg_ctl -D "$qc_pg_dir/cluster" -m fast -w stop
```

Pytest поднимает другой одноразовый кластер, если initdb/pg_ctl доступны в PATH или задан QUANTCORE_TEST_PG_BINDIR. Для CI предусмотрен отдельный сервис PostgreSQL 18.7 с QUANTCORE_TEST_POSTGRES_ADMIN_DSN. Это адрес одноразового сервиса с правами создания ролей и БД. Тесты не должны использовать существующую персональную базу. QUANTCORE_REQUIRE_POSTGRES_TESTS=1 делает отсутствие среды ошибкой.

```bash
QUANTCORE_REQUIRE_POSTGRES_TESTS=1 uv run --offline --locked --extra personal pytest
uv run --offline --locked ruff check .
uv run --offline --locked ruff format --check .
```

## Фактические проверки

На PostgreSQL 18.7 выполнен локальный прогон 13 интеграционных проверок с двумя тенантами, только синтетическими записями, отдельными ролями и переиспользованием одного соединения. Отдельно проверены `pg_dump` и `pg_restore` в разных одноразовых базах. В восстановленной базе старая запись видима до повторного применения удаления. После изолированного повторного удаления старый контекст отозван, данные второго тенанта сохранены. Автоматический журнал восстановления в этой задаче отсутствует.

## Границы TASK-019

Готовы персональное ядро, миграция, RLS и транзакционные операции. HTTPS и OIDC, процесс регистрации устройств, долговременная эксплуатация резервных копий и публичный обмен дельтами остаются отдельными задачами. Нагрузочные замеры на 100, 1 000 и 10 000 пользователей отсутствуют. Профили и измерения запланированы в [TASK-027](TASK-027-LOAD-TEST-PLAN.md). [Выравнивание конфигурации](TASK-016.md) — отдельная зависимость TASK-020.
