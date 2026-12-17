# Регулярный сбор справочных курсов ECB

Статус: действующая локальная конфигурация, 17.12.2026.
[ADR-065](../decisions/ADR-065-ecb-prospective-collector.md) ·
[шаблон Scheduler](../config/ECB_PROSPECTIVE_SCHEDULER.json) ·
[политика данных](../data/DATA_USAGE_POLICY.md).

Источник: официальный ECB EXR API, восемь прямых курсов валюты за 1 EUR.
**Source: ECB statistics.** Один запрос за слот, не чаще одного запроса в минуту;
ежедневный слот 17:00 UTC. Ручной начальный сбор и ежедневный сбор проходят через
существующий Scheduler. Повторный запуск использует его SQLite-состояние и последний
допустимый слот; 7-дневное окно повторно проверяет недавние значения.

## Запуск в новом клоне

Установите `uv`, выполните `uv sync --locked` в клоне, убедитесь в доступе к ECB и
проверенной действующей политике. Пути ниже локальны и находятся вне Git:

```bash
cd ~/QuantCore
uv run --offline --locked python scripts/run_ecb_prospective.py \
  --config docs/config/ECB_PROSPECTIVE_SCHEDULER.json \
  --workspace ~/.local/share/quantcore/ecb-prospective \
  --allow-network --once --duration 180
```

Для постоянного процесса на Linux с systemd пользовательский сервис:

```bash
mkdir -p ~/.config/systemd/user
cp deploy/systemd/quantcore-ecb-prospective.service ~/.config/systemd/user/
systemctl --user daemon-reload
systemctl --user enable --now quantcore-ecb-prospective.service
systemctl --user status quantcore-ecb-prospective.service
```

Шаблон предполагает клон в `~/QuantCore` и `uv` в `~/.local/bin/uv`. При других
путях измените `WorkingDirectory` и `ExecStart` в **локальной** копии сервиса.
Для работы после выхода из сеанса нужен `loginctl enable-linger <пользователь>` при
наличии системного допуска. Для остановки:
`systemctl --user disable --now quantcore-ecb-prospective.service`.

Проверка локального результата:

```bash
journalctl --user -u quantcore-ecb-prospective.service -n 30 --no-pager
sqlite3 ~/.local/share/quantcore/ecb-prospective/prospective/prospective.sqlite3 \
  'SELECT count(*), max(first_received_at) FROM observations;'
```

В `prospective/raw/` лежат неизменяемые CSV по SHA-256. В
`prospective/prospective.sqlite3` хранятся snapshot, события каждого получения,
текущие и прежние локально
увиденные версии с `first_received_at`, `raw_sha256` и policy ID. Повтор одинакового
значения не меняет его дату доступности. Эти данные **не** объединяются с
ретроспективной DuckDB 2010–2025. Семидневное окно не обнаружит позднюю ревизию
более старой даты; для неё потребуется отдельный аудит. Не переносите работающую
SQLite и raw-каталог через Git или неуправляемую синхронизацию.
Ранее добавленный `scripts/capture_ecb_current.py` остаётся отдельной ручной
диагностикой; для регулярного накопления и ревизий используйте Scheduler выше.

На исходном ПК начальный запрос 17.12.2026 сохранил 48 строк (по 6 дат на валюту),
первое получение `2026-12-17T19:09:07.987965+00:00`, 0 локальных ревизий,
43 531 B workspace. Пользовательский сервис включён и активен, `Linger=yes`;
следующий автоматический слот — `2026-12-18T17:00:00Z`. Это подтверждает
доступность **не позднее** времени получения
этого снимка. Первоначальную публикацию более ранних значений такой сбор не
восстанавливает.
