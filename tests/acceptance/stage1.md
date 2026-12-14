# Первый этап · 14 декабря 2026

[Чек-лист](../../docs/implementation-plan.md) · [Интеграционный тест](../integration/replace.py)

Docker Compose 2.15.1, PostgreSQL 17.5, oracle_fdw 2.7.0, Instant Client 21.13 basiclite,
Oracle XE 21.3, Airflow 2.9.3 с LocalExecutor, Python 3.11.9. Все три сервиса достигли
`healthy`. Образ Oracle 19c недоступен из-за `unauthorized: authentication required`
в Oracle Container Registry. Ниже приведены результаты дополнительного прогона на XE.
Приёмка на 19c остаётся открытой.

## Сверка после фиксации или отката

Значения `deleted` и `inserted` взяты из `etl.run_log`. Во всех восьми записях
`profile=State-replace`, `updated=0`, `new_versions=0`. Каждая пара в последнем столбце
содержит `id` и `label`. Во всех строках фактический набор совпал с ожидаемым.

| Направление | Опыт | run_id | Статус | deleted | inserted | Весь приёмник |
|---|---|---:|---|---:|---:|---|
| Oracle → PG | Замена (80, old) | 13 | ok | 1 | 2 | (11, birch), (12, NULL) |
| Oracle → PG | Повтор | 14 | ok | 2 | 2 | (11, birch), (12, NULL) |
| Oracle → PG | 03 · откат | 16 | error | 0 | 0 | (11, birch), (12, NULL) |
| Oracle → PG | 02 · пустой снимок | 17 | ok | 2 | 0 | ∅ |
| PG → Oracle | 20 · замена (90, old) | 18 | ok | 1 | 2 | (21, pine), (22, NULL) |
| PG → Oracle | 20 · повтор | 19 | ok | 2 | 2 | (21, pine), (22, NULL) |
| PG → Oracle | 23 · откат | 21 | error | 0 | 0 | (21, pine), (22, NULL) |
| PG → Oracle | 20 · пустой снимок | 22 | ok | 2 | 0 | ∅ |

После каждого успеха `last_run_id` соответствовал новой записи журнала.
Входящие потоки использовали пересечение колонок, исходящие — явный список
`[label, id]`. Для Oracle тест каждый раз открывал отдельное прямое соединение SQL*Plus.

Тестовый DAG запускался через `airflow tasks test`. Обе задачи вернули ненулевой код.
В журнале сохранились исходные ошибки с контекстом `INSERT INTO` после удаления.

- `in_bad` получил `new row for relation "catalog_dst" violates check constraint "positive_id"`.
- `out_bad` получил `ORA-02290: check constraint (DEMO_DATA.POSITIVE_ID) violated`.

Транзакции загрузок 15 и 20 откатились. Вызывающая задача после подтверждённого
отката записала ошибки 16 и 21 отдельными транзакциями. Сверка полных строк
`table_state` до и после ошибки показала одинаковые значения.

| Поток | last_watermark | last_load_id | last_run_id | updated_at (UTC) |
|---|---|---:|---|---|
| in_bad | 2025-01-01 00:00:00 | 7 | NULL | 2026-12-14 10:28:03.293283 |
| out_bad | 2025-01-01 00:00:00 | 8 | NULL | 2026-12-14 10:28:03.293283 |

## Дополнительные проверки

- [x] `docker compose config -q` и `podman-compose -f docker-compose.yml config` разобрали конфигурацию. Проверялся синтаксис. Движок Podman внутри контейнера не запустился (`cannot clone: Operation not permitted`).
- [x] Оба `state_src` вернули по 10 000 строк и по 10 000 разных меток времени.
- [x] По каталогам Oracle у DEMO_READER только SELECT на пяти источниках, у DEMO_WRITER — SELECT, INSERT, DELETE на трёх приёмниках. Оба PK таблиц STATE_DST и CATALOG_DST состоят из ID. В обеих foreign tables для id задано `key=true`.
- [x] Серверы demo_read и demo_write имеют отдельные mappings для etl_owner. У etl_runner в etl исполнимы только load и log_load_error. Прямое чтение конфигурации и обеих foreign tables отклонено.
- [x] Отклонены неизвестный и отключённый потоки, неверные режимы, обратное направление на несовместимых объектах, повтор и неизвестное имя в load_cols, запись статуса ok процедурой ошибок.
- [x] Повторены оба init, включая DDL ядра. Содержимое table_config, table_state, run_log и источников catalog сохранилось. Оба очищенных приёмника остались пустыми.
