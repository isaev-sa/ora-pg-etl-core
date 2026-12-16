# Установка ядра и подключение потоков

Поставка состоит из [четырёх скриптов PostgreSQL](sql/) и [каталога Airflow](airflow_dags/).
При переносе между средами сохраняйте структуру этих каталогов. SQL устанавливают
в каждой целевой БД. Данные и состояние двух БД независимы.

## Установка и обновление SQL

Нужны PostgreSQL 17.5 с `oracle_fdw`, Oracle 19c и административное подключение
psql к нужной PostgreSQL-БД. Заранее подготовьте резервную копию при обновлении,
приостановите служебные DAG и загрузки, дождитесь завершения операций, включая
внешние вызовы. В одном сеансе из корня репозитория выполните все четыре файла.
Параметры подключения задайте штатным способом psql вне репозитория.

```bash
psql -X --single-transaction -v ON_ERROR_STOP=1 -d dwh \
  -v etl_owner=etl_owner -v etl_runner=etl_runner \
  -v read_servers='["crm_read","billing_read"]' \
  -v write_servers='["crm_write","billing_write"]' \
  -v filter_schemas='["filter_crm","filter_billing"]' \
  -f etl/sql/01_schema.sql -f etl/sql/02_load_oracle2pg.sql \
  -f etl/sql/03_load_pg2oracle.sql -f etl/sql/04_retention.sql
```

Для одной пары серверов передайте в той же команде следующие три параметра.

```bash
-v read_servers='["crm_read"]' \
-v write_servers='["crm_write"]' \
-v filter_schemas='["filter_crm"]'
```

Списки задают полную разрешённую конфигурацию конкретной БД. `[]` выключает
категорию. Скалярные параметры `rs`, `ws`, `filt` отклоняются и при смешанной
передаче. Используйте постоянные имена владельца и runner. Первичная установка
создаёт отсутствующие групповые роли без входа. Установка сохраняет состояние,
журнал, последовательности, права штатных ролей и подтверждённые маршруты.
Служебное поле `project_mode` сохранено. Удаление сервера из разрешённого
списка блокирует его использование даже при существующей привязке.

До обновления завершите ручную сверку всех попыток с неизвестным исходом
в прежней установке. При обновлении сверяйте объекты и привязки по
[протоколу обновления](../tests/acceptance/r11-upgrade.md).
Замените старую поставку DAG целиком, исключите одновременную работу двух версий.
Сохраните полный ID, физическую БД и состояние потока. Установите политику,
проверьте переменную среды и подключения до первого sync. Перед возобновлением
вызовов дождитесь подтверждения регистрации и снимите паузы вручную.

### Объекты и минимальные права

1. Разделите роли как в [настройке кластера](../docker/postgres/init/sql/cluster.psql).
   Дайте логинам `CONNECT` только в нужную БД. Runner наследует `etl_runner`
   с `USAGE` схемы `etl` и `EXECUTE` только на `etl.load`, `etl.retention`,
   `etl.retention_batch` и `etl.log_load_error`. Закройте прямой доступ
   runner к таблицам, FDW и внутренним функциям. У admin отдельно `USAGE`
   схемы `etl` и право `SET LOCAL ROLE` на владельца без наследования.
   Исключите выдачи `PUBLIC`, прикладным ролям доступ к FDW не давайте.
2. В [Oracle](../docker/oracle/init/projects.sql.in) подготовьте таблицы, ключи
   и отдельные учётные записи по направлениям. Для чтения нужен `SELECT`
   на источники, для записи `SELECT`, `INSERT`, `DELETE` на свои приёмники.
   В PostgreSQL установите `oracle_fdw`, создайте серверы, явные user mappings
   и foreign tables с соответствующей проекцией и типами. Исключите `dblink`
   и подмену схемы или таблицы. Не помещайте реквизиты в YAML и журналы.
3. Для `oracle2pg` подготовьте прямую foreign table или доверенное
   фильтрующее представление из разрешённой схемы. Проверьте SQL фильтра
   и зависимости. `USAGE` сервера, mapping и чтение таблицы нужны владельцу
   обычного view, при `security_invoker` или прямом чтении — владельцу ядра.
   Заранее создайте локальную цель по [профилю](#профили-и-параметры-yaml).
   Можно получить заготовку через `generate_ddl` в admin после подготовки
   источника. Проверьте типы, ключи и служебные поля до выполнения DDL.
4. Для `pg2oracle` подготовьте локальную таблицу источника и общую foreign
   table на единственном разрешённом маршруте к Oracle-приёмнику.
   По `ALL_CONSTRAINTS` и `ALL_CONS_COLUMNS` фактической PDB сверьте
   все колонки действующего первичного ключа. Для upsert и replace укажите
   на каждой из них `OPTIONS (key 'true')`. Отдельно для upsert проверьте
   доступность `key_cols` с обеих сторон и уникальность именно этих полей
   по PK или UNIQUE Oracle. Локальная проверка FDW не устанавливает состав
   реального PK. Запись построчная, крупные объёмы вне области ядра.
5. Владелец ядра получает `TEMPORARY` в БД, доступ к используемым схемам,
   `public.oracle_close_connections()`, чтение источников и права на цели
   по профилю. Например, для локального upsert нужны `SELECT, INSERT, UPDATE`,
   для очистки дополнительно `DELETE`. Для локальной замены нужны `SELECT, INSERT`
   и `DELETE`. Для локальных Event-append и History дайте `INSERT` и
   `MAINTAIN`, чтобы владелец мог взять блокировку `SHARE ROW EXCLUSIVE`.
   Для записи в Oracle дайте `USAGE` сервера,
   собственный mapping, `SELECT` и `INSERT` на foreign table. Для upsert
   и replace добавьте `DELETE`. Сверьте
   [политику и подключения](../docs/airflow-dags.md#доступ-к-подключениям).
   При регистрации через sync или ручной apply в `etl.oracle_bindings` подтверждается
   назначение `pg2oracle`. Без подтверждения запись отклоняется.
   После `check` независимо проверьте данные первой загрузки.

## Новый поток

Убедитесь, что разрешены проект, БД и маршрут и подготовлены таблицы с правами.
На стенде уже есть `oracle_crm.orders` и пустая `crm.orders`. Добавьте в конец
[базового YAML CRM](airflow_dags/crm/etl/config/integrations.base.yaml) запись.

```yaml
- id: crm__orders
  postgres: dwh
  direction: oracle2pg
  source: oracle_crm.orders
  target: crm.orders
  profile: State-incremental
  key_cols: [id]
  watermark_col: updated_at
  schedule: "0 * * * *"
  timezone: Europe/Moscow
  enabled: true
```

Проверьте все среды из корня репозитория с установленными
[зависимостями](airflow_dags/ora_pg_etl/core/requirements.txt).

```bash
PYTHONPATH=etl/airflow_dags python -m ora_pg_etl.core.scripts.check --offline
```

Доставьте только YAML. После разбора `dag_crm_etl.py` появится `crm_load_orders`.
Проверьте журнал `ora_pg_etl_sync` по `crm__orders` и результат ручного
`check` при необходимости. Дождитесь обновления определения DAG после допуска.
Только оператор включает проверенный DAG. Проверьте результат первой загрузки
в `crm.orders`, `etl.run_log` и `etl.table_state`.

## Профили и параметры YAML

| Профиль | `load_mode` | `write_mode` | `delete_check_mode` | Направления |
|---|---|---|---|---|
| State-incremental | incremental | upsert | none | оба |
| State-full | full | upsert | none | оба |
| State-replace | full | replace | none | оба |
| Event-append | incremental | append_only | none | оба |
| History-diff | full | diff_append | by_hash | oracle2pg |
| History-generation | full | generation | generation | oracle2pg |

Профиль определяет три режима и признак `row_hash`. Если они заданы явно,
они должны совпасть с профилем. Для upsert нужны `key_cols`, для incremental
нужна `watermark_col`. Обычный `safety_lag` равен пяти минутам. Не меняйте
ключ, источник, цель, профиль, направление или watermark при существующем
состоянии. Такая смена требует отдельно спланированной миграции.
При первой загрузке incremental используется нижняя граница 1970-01-01.
Event-append допускает дубли при повторной доставке. State-replace заменяет
снимок целиком, включая пустой. History-diff хранит состояние хешей по строкам,
History-generation добавляет снимки с `load_id` и требует отдельной цели.

Для локальной цели State-upsert можно задать вместе `retention_col` и
`retention_interval`. Размер порции `retention_batch` по умолчанию 10000.
Режим `rolling` отсчитывает интервал от момента очистки, `calendar_month` и
`calendar_year` используют границы календарных периодов. Один владелец очистки
на общую цель, включая отключённые записи. Подробный контракт профилей,
сохранения данных и фиксации порций определён в [ТЗ](../specs/ЯДРО-ETL-ТЗ.md).

## Запуск

Для локальной проверки в чистом проекте Compose с подготовленными
[образами](../docker/README.md#запуск) выполните из корня репозитория
в новой оболочке Bash следующие команды. Пример рассчитан на XE.

```bash
cd docker
export COMPOSE_PROJECT_NAME=etl11demo PG_PORT=15438 ORA_PORT=11538 AF_PORT=18088
export LAB_SUBNET=10.241.118.0/24
set -a
. ./xe.env.example
set +a
docker compose up -d --no-build --wait
python3.11 ../tests/integration/lab.py --xe
```

При первом запуске с пустыми томами стенд сам создаёт тестовые объекты
и устанавливает SQL в обе БД. Дождитесь первой успешной синхронизации.
Для [повторной инициализации](../docker/README.md#повторный-init-и-остановка)
и остановки используйте ту же оболочку.

[Эксплуатация Airflow](../docs/airflow-dags.md) включает установку Python,
добавление проекта, семь административных операций, очистку и сверку unknown.
[Локальный контур](../docker/README.md) использует обе БД и готовые демонстрационные
объекты. [Проверки](../tests/README.md) выполняются на выделенном стенде.
