# Р8.3–Р8.4 · Сверка и применение конфигурации

База `origin/main` — `5bca4c60a9330a0173648965582e2e26f85fe8a8`.
Каждому шагу соответствует свой коммит этой ветки. Для повторения Р8.3
возьмите коммит, добавивший этот файл. ТЗ и прежние протоколы сохранены.

## Окружение и команды

Python 3.11.9, оптимизация 0, IANA Europe/Moscow, PyYAML 6.0.5,
croniter 6.2.4, psycopg2 2.9.13. В исходной .venv отсутствовал драйвер.
Первая установка в песочнице не нашла пакет. После установки с доступом
к индексу `pip check` не выявил конфликтов. Для каждого шага из корня

```bash
source .venv/bin/activate
python3 -m pip install -r etl/scripts/requirements-db.txt
python3 -m unittest discover -s tests/unit -v
```

Oracle 19c **пропущен**. Локального образа нет, запрос манифеста Enterprise
19.3.0.0 в Oracle Container Registry вернул `unauthorized`. Все следующие
результаты БД относятся только к **XE 21.3.0.0.0**, PostgreSQL 17.5
(170005), oracle_fdw 2.7.0, клиенту 21.13 и Airflow 2.9.3.
Docker 20.10.23, Compose 2.15.1. В обоих проектах новые тома,
порядок портов в таблице — PostgreSQL, Oracle, Airflow.

| Проект | Порты | Настройки |
|---|---|---|
| r8cfg5bca15 | 49182, 49183, 49184 | штатные |
| r8cfg5bca15alt | 49185, 49186, 49187 | ETL_OWNER=cfg_owner, ETL_RUNNER=cfg_run, APP_OWNER=cfg_app_owner, APP_SCHEMA=cfg_app, FILTER_SCHEMA=cfg_views, READ_SCHEMA=cfg_read, WRITE_SCHEMA=cfg_write, READ_SERVER=cfg_read_srv, WRITE_SERVER=cfg_write_srv |

Из `docker/` после экспорта переменных проекта и портов

```bash
set -a
source ./xe.env.example
set +a
docker compose config -q
docker compose up -d --no-build --wait
docker compose ps
docker compose exec -T airflow airflow version
```

Ожидались и получены три healthy и версия 2.9.3. При попытке создать
вторую сеть одновременно Docker исчерпал пул подсетей. Запуск servers
не дошёл до SQL. После `docker compose down --timeout 30` первого проекта
с сохранением томов второй стартовал успешно. Дальнейшие наборы идут
последовательно. Административное подключение и порядок Р8.8 описаны
в [инструкции](../README.md#проверки-конфигурации-р8).

## Р8.3 · Объекты

```bash
python3 -u ../tests/integration/servers.py --xe
python3 -u ../tests/integration/keys.py --xe
python3 -u ../tests/integration/access.py --xe
python3 -u ../tests/integration/retention_calendar.py --xe
python3 -u ../tests/integration/history_core.py --xe
python3 -u ../tests/integration/config_objects.py --xe
```

В штатном проекте пройдены 57/57 модульных тестов из корня без пропусков
и все шесть наборов. Каталог Oracle подтвердил выдачи, позиции полей,
части PK и уникальность бизнес-ключей. Неверные привязки, ограничения
и лишние права обнаружены. Календарные границы, отказы и восстановление
фикстур, оба вида истории, commit и rollback прошли после обновления SQL.

Ожидались совпадение с 12 строками init по десяти сочетаниям, проверка
нового id, адресные отказы без расхода run_id и согласованная смена
правила общей цели. Первая проба несовместимого соседа остановилась раньше
на пропущенном обязательном region_id. После замены источника выявлено
недостаточное право блокировки в пробе отзыва UPDATE. После добавления
MAINTAIN только на временную таблицу обе проверки достигли нужного отказа.
Повтор успешен. READ ONLY, 14 раздельных ошибок в одном наборе, месяц
и 30 дней различаются. Совпали снимки источников, целей, конфигурации,
обеих таблиц состояния, журнала и последовательности (`27|t` до и после).

На r8cfg5bca15alt успешно повторены servers, keys, access. После добавления
проверки serial первый config_objects вернул SQLSTATE 42809. План запроса
допускал вызов has_sequence_privilege до фильтра по relkind. Ограничили
вызов через CASE. Повтор прошёл, включая новую проверку отсутствующего
права на последовательность, отзыв SELECT, совместный перенос generation,
кавычки, техническую метку, типы, DEFAULT, identity, generated, INCLUDE,
DEFERRABLE, отсутствие mapping и отказ при неверном WRITE_SERVER.
Снимки совпали, последовательность осталась `15|t`. Повтор unittest 57/57.

### Повтор после независимой проверки Р8.3

На втором стенде при отзыве SELECT на нижней foreign table разбор запроса
представления прошёл, но чтение с LIMIT 0 вернуло 42501. Отдельный вызов
`etl.lock_relation` без SELECT на foreign event_dst также вернул 42501,
как и блокировка локального источника с правами только на колонки.
После уточнения проверок все три отказа обнаружены до загрузки.
Добавлены отдельная проба отключения key для replace на catalog_dst
и проверки ожидаемых и фактических типов watermark, колонок истории
и retention, отсутствующего DELETE. Повтор config_objects на втором
стенде прошёл с `15|t` до и после, unittest 57/57, history_core прошёл.
Дополнительно `python3 -u ../tests/integration/retention_batch.py --xe`
и повтор access прошли. Подтверждены отказы для неверных типов и прав,
сохранность при откате и прежний контракт runner.
