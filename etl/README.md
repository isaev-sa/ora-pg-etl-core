# Ядро ETL · State-replace и State-full для PostgreSQL

Реализованы `State-replace` в двух направлениях и `State-full` из Oracle в PostgreSQL.
[Чек-лист](../docs/implementation-plan.md)
и протоколы [первого этапа](../tests/acceptance/stage1.md), [диспетчера](../tests/acceptance/dispatch.md),
[фикстур State и Event](../tests/acceptance/fixtures.md),
[ключей](../tests/acceptance/keys.md) и [полного upsert](../tests/acceptance/full_pg.md)
описывают результаты проверки на Oracle XE.

## Запуск

Команды выполняются из корня проекта в Bash. Для штатного варианта нужен доступ
к образу Enterprise 19c в Oracle Container Registry. Вход выполняется интерактивно.
На этой машине реестр потребовал авторизацию, поэтому запуск на 19c пока не проверен.

```bash
cd docker
docker login container-registry.oracle.com
export COMPOSE_PROJECT_NAME=etl19
export LAB_IMAGE=container-registry.oracle.com/database/enterprise:19.3.0.0
export LAB_PDB=ORCLPDB1 LAB_SETUP=/opt/oracle/scripts/setup
docker compose config -q
docker compose up -d --build
docker compose ps
```

Для отдельного прогона на XE 21c используйте другой проект и тома. Ниже приведён
проверенный вариант из корня проекта. Откройте отдельную оболочку Bash для XE
и закройте её после проверки. Одновременно запускать проекты можно только с разными портами.

```bash
bash
cd docker
set -a
. ./xe.env.example
set +a
export COMPOSE_PROJECT_NAME=etlstage1
docker build -t ora-pg-etl-postgres:17.5 -f Dockerfile.pg .
docker compose up -d --no-build
docker compose ps
```

Дождитесь `healthy` у трёх сервисов. Журналы доступны через `docker compose logs`.
Для проверки синтаксиса Podman используйте `podman-compose -f docker-compose.yml config`.
Порты на localhost задаются через ORA_PORT (1521), PG_PORT (5432), AF_PORT (18080).
Тестовая учётная запись Airflow — `lab`, тестовый пароль — `TestWeb421`.

Задавайте имена до первого запуска в [Compose](../docker/docker-compose.yml)
или через переменные окружения. LAB_PDB, LAB_OWNER, LAB_READER и LAB_WRITER —
простые имена Oracle в верхнем регистре. Для PostgreSQL предусмотрены PG_ADMIN,
ETL_OWNER, ETL_RUNNER, APP_OWNER, APP_SCHEMA, FILTER_SCHEMA, READ_SCHEMA, WRITE_SCHEMA,
READ_SERVER и WRITE_SERVER. AF_USER и WEB_USER задают пользователей Airflow.
Используйте разные роли, схемы и имена серверов чтения и записи.
При повторном init несовпадение привязок foreign tables и пользователей Oracle
прерывает установку. Проверить отказы можно из `docker/` командой
`python3 -u ../tests/integration/servers.py` (на XE добавьте `--xe`). Смена имён на существующем томе потребует миграции.

## Проверка и повторная инициализация

Из каталога `docker/` на выделенном тестовом контуре выполните команду ниже.
Нужен Python без оптимизации, дополнительные пакеты на хосте не требуются.
До первого вызова тест проверяет версии Oracle и PostgreSQL, сверяет SHA-256 смонтированных файлов
с рабочей копией и применяет оба init. Тест перезаписывает
оба демонстрационных `catalog_dst` и оставляет их пустыми. Он сверяет полный набор
после каждого вызова, запускает две ожидаемо падающие задачи через `airflow tasks test`,
повторяет init обеих баз и проверяет сохранность результатов. Тестовый DAG находится
в `tests/integration` и не планируется scheduler.

```bash
# Для Oracle 19c
python3 -u ../tests/integration/replace.py
# Для XE 21c в отдельной оболочке
python3 -u ../tests/integration/replace.py --xe
```

Для ручного повтора init выполните команду Oracle для выбранной версии и затем команду
PostgreSQL. Параметры Oracle передаёт скрипт `01_lab.sh`. Расширение `.sql.in` исключает
повторный автоматический запуск шаблона без параметров.

```bash
# Oracle 19c
docker compose exec -T oracle bash /opt/oracle/scripts/setup/01_lab.sh
# Либо Oracle XE
docker compose exec -T oracle bash /container-entrypoint-initdb.d/01_lab.sh
# PostgreSQL
docker compose exec -T postgres bash /docker-entrypoint-initdb.d/01_lab.sh
```

Остановить контур с сохранением данных можно через `docker compose stop`.
Возобновить работу — через `docker compose start`.

## Контракт загрузки

`CALL etl.load('in')` переносит справочник из Oracle, `CALL etl.load('out')` — в Oracle.
Суффиксы `_empty` и `_bad` задают отдельные потоки с пустым и ошибочным снимками.
У каждого направления общий приёмник для этих трёх вариантов замены.

Разовые параметры `p_load_mode`, `p_delete_check` и `p_direction` заменяют соответствующие
значения только на время вызова. Профиль остаётся заданным в конфигурации. Диспетчер
проверяет итоговые параметры до блокировки и создания записи `running`. Например,
`CALL etl.load('in', p_load_mode => 'incremental')` завершится ошибкой, поскольку
`State-replace` допускает только `full`, `replace` и `none`.

Внутренние процедуры `etl.begin_load` и `etl.finish_load` отвечают за подготовку
и завершение попытки в одной транзакции. Ветка передаёт четыре счётчика и
необязательный кандидат watermark через `etl.load_result`. При замене
`updated` и `new_versions` равны нулю, `last_watermark` и `last_load_id` сохраняются.
Для проверки диспетчера из `docker/` выполните `python3 -u ../tests/integration/dispatch.py`
(для XE добавьте `--xe`). Используйте выделенный контур без параллельных загрузок,
так как тест проверяет, выделялся ли номер запуска при отказе.

[Метаданные](sql/01_schema.sql), [общий вход, замена и upsert](sql/02_load_oracle2pg.sql)
и [проверки pg2oracle](sql/03_load_pg2oracle.sql) применяются одной сессией psql
в порядке номеров. Процедура под транзакционной блокировкой приёмника читает один
снимок во временную таблицу. При замене затем выполняются DELETE и INSERT.
Вызывающая сторона фиксирует
транзакцию при успехе. После подтверждённого отката она отдельно вызывает
`etl.log_load_error(id, started_at, 'error', сообщение)`.

Запись через oracle_fdw построчная и рассчитана на небольшие объёмы. Все потоки
на один Oracle-приёмник используют одну foreign table с `key 'true'` на каждом поле PK.
В oracle_fdw 2.7.0 значения `true`, `yes` и `on` равнозначны в любом регистре.
Oracle фиксируется раньше PostgreSQL. При неопределённом результате коммита запишите
`unknown` вместо `error` и сверьте фактический набор Oracle, `etl.run_log` и
`etl.table_state` до повтора. Автоматическая обработка таких сбоев относится к Р9.

Для установки через psql передайте также переменные `rs` и `filt` с именами
сервера чтения и доверенной схемы фильтров. В контуре их задаёт init.
Для `oracle2pg` допустимы foreign tables этого сервера с `oracle_fdw`
и представления доверенной схемы, зависящие непосредственно от таких таблиц.
SQL фильтра проверяет администратор при настройке. Ядро отклоняет приёмники
с потомками. На время загрузки отложите переименование схем и изменение
настроек серверов. Обычный SELECT приёмника доступен во время замены.

Для проверки конкурентного DDL и границ приёмника из `docker/` запустите
`python3 -u ../tests/integration/relations.py`. На XE добавьте `--xe`.

Политики RLS, применимые к владельцу процедуры, приводят к отказу без обхода
политик. Перед отправкой в Oracle загрузка отклоняет пустые строки среди
переносимых текстовых полей. NULL и пробел различаются. Для `State-replace` исключите
правила INSERT/DELETE и пользовательские откладываемые триггеры. При замене ядро проверяет
очистку, число вставок и равенство полных наборов по переносимым полям с учётом
повторов и NULL. Для сверки нужны сопоставимые типы с поддержкой `EXCEPT ALL`.
Это добавляет чтение приёмника, включая обратное чтение через FDW.
Проверка из `docker/` выполняется командой `python3 -u ../tests/integration/integrity.py`
(на XE добавьте `--xe`).

Каждый `CALL etl.load(...)` запускайте в отдельной транзакции READ COMMITTED
без предварительного обращения к FDW. После ошибки нужен полный ROLLBACK.
Пространство двухкомпонентных advisory-ключей с первым ключом 4543564
зарезервировано для ядра. Повторный вызов под такой блокировкой отклоняется.
Чтобы не использовать старый снимок после частичного отката, перед работой
с Oracle процедура закрывает соединения oracle_fdw текущего сеанса. Открытая
запись может привести к отказу расширения. При отдельной установке дайте
владельцу ядра EXECUTE на `public.oracle_close_connections()`, как в init.
Проверка из `docker/` выполняется командой `python3 -u ../tests/integration/transactions.py`
(на XE добавьте `--xe`).

На выделенном контуре `replace.py` также переустанавливает тестовое состояние
шести потоков, добавляет маркер в `row_state` и временную строку 23 в локальный
источник. Контрольные данные приёмника для ошибок и очистки создаются заново
перед каждой попыткой. Оба init повторяются при заполненных и при пустых целях.
Из корня репозитория без Docker можно проверить сам тест командой
`python3 -m unittest discover -s tests/unit -v`.

## Фикстуры State и Event · Р5.2

Выполняйте команды в каталоге `docker/` на отдельном стенде после старта трёх
сервисов. В примере используется XE. Для 19c уберите `--xe`. Не запускайте другие
тесты параллельно на тех же томах.

```bash
python3 -u ../tests/integration/servers.py --xe
python3 -u ../tests/integration/fixtures.py --xe
```

`servers.py` временно меняет привязку, порядок колонок и часть ключа FDW,
проверяет отказ init и восстанавливает определения. Затем сверяет колонки,
ключи и выдачи прав с каталогами Oracle через SQL*Plus.

**`fixtures.py` перезаписывает обе `case_src` и по три цели в каждой БД**
(`state_dst`, `keyed_dst`, `event_dst`). После успеха они пусты. Временные маркеры
в метаданных удаляются, лаг `out_case` возвращается к пяти минутам.
Администратор стенда меняет источник Oracle и очищает локальные цели.
Для блокировки `SHARE ROW EXCLUSIVE` владельцу ядра на локальной `event_dst`
даны `INSERT` и [`MAINTAIN` в PostgreSQL 17](https://www.postgresql.org/docs/17/sql-lock.html).
Вставку и захват блокировки тест выполняет от владельца ядра.

Конфигурации ниже изначально отключены. Префикс `in_` задаёт Oracle → PostgreSQL,
`out_` задаёт PostgreSQL → Oracle. В Р5.4 можно включить `in_full` и `in_case_full`.

| Суффикс | Профиль | Источник | Цель |
|---|---|---|---|
| `state` | State-incremental | `active_state` в Oracle → PG, `state_src` в PG → Oracle | `state_dst` |
| `full` | State-full | `state_src` | `state_dst` |
| `versions` | State-incremental | `versions_src` | `state_dst` |
| `case`, `peer` | State-incremental | `case_src` | одна `keyed_dst` на направление |
| `case_full` | State-full | `case_src` | `keyed_dst` |
| `event` | Event-append | `event_src` | `event_dst` |

В [fixtures.py](../tests/integration/fixtures.py) функция `seed_case(name)`
устанавливает в обеих БД один набор из `CASES`. Для поздних строк сначала
вызовите `seed_case("anchor")`, затем `seed_case("late", append=True)`.
Каждая БД фиксирует изменения отдельно. Оба `state_src` сохраняют 10 000 строк.

В `keyed_dst` за уникальность логического ключа отвечает `UNIQUE (region_id, id)`.
При записи через FDW опция `key` привязана к физическому PK Oracle
`(batch_no, record_no)`. Для новой строки Oracle задаёт пакет 7, генерирует номер,
подставляет `note='auto'` и `priority=17`. Чтобы сохранить значения при последующей
замене изменённой строки через DELETE и INSERT, нужно прочитать эти четыре поля
до удаления и передать их явно. Тест проверяет это отдельными операциями FDW.

## Ключи и переносимые колонки · Р5.3

Внутри `etl.begin_load` проверка выполняется до ожидания и повторяется под
блокировками до чтения состояния. Для upsert каждый элемент `key_cols` должен
входить в переносимые колонки. Укажите непустой одномерный список точных имён
без NULL и повторов. Явный `load_cols` задаёт порядок полей. При NULL используется
пересечение по именам в порядке приёмника без `load_id`, `loaded_at`, `row_hash`.

- Для PostgreSQL нужен допускающий `ON CONFLICT` первичный ключ или ограничение
  UNIQUE ровно по этим колонкам. Порядок ключей свободный, поля INCLUDE не учитываются.
  Самостоятельного уникального индекса недостаточно. Даже при наличии подходящего
  ограничения второй DEFERRABLE UNIQUE на том же наборе делает запись невозможной.
- Для Oracle ядро ищет хотя бы одну активную опцию `key` у цели для `replace`
  и `upsert`. Для `append_only` она необязательна. При настройке стенда init Oracle
  сверяет физические PK и уникальность бизнес-ключа по каталогу, init PostgreSQL
  проверяет позиции колонок и отметки всех частей PK. После изменения схемы или
  настроек повторите сверку через `servers.py`.

Из `docker/` выполните по очереди на выделенном контуре XE (для 19c уберите `--xe`).

```bash
python3 -u ../tests/integration/servers.py --xe
python3 -u ../tests/integration/keys.py --xe
```

`keys.py` вызывает внутренние операции от владельца с откатом, расходует номера
запусков и временно создаёт `etl.wait_key` для двух сессий. Если Oracle-цель
`catalog_dst` пуста, тест добавляет контрольную строку и удаляет её после опытов.

## State-full из Oracle в PostgreSQL · Р5.4

Для полного upsert укажите `oracle2pg`, `State-full`, `full`, `upsert`, `none`.
Оверрайд `full` для `State-incremental` отклоняется. На выделенном стенде можно
проверить поток из 10 000 строк без сохранения данных и настроек. Выполните
в psql от администратора с переменной `etl_runner`, заданной как в init.

```sql
BEGIN;
UPDATE etl.table_config SET enabled=true WHERE id='in_full';
SET LOCAL ROLE :"etl_runner";
CALL etl.load('in_full');
RESET ROLE;
SELECT * FROM etl.run_log WHERE id='in_full' ORDER BY run_id DESC LIMIT 1;
ROLLBACK;
```

Ядро читает источник одним SELECT. Любой NULL в ключе и повтор ключа даже
у идентичных строк вызывают ошибку с именем потока и значениями ключа.
Снимок и набор изменений хранятся в отдельных временных таблицах до конца
транзакции. Для сравнения нужны сопоставимые типы с поддержкой `IS DISTINCT FROM`
и `EXCEPT ALL`. Учитывайте ограничения INSERT и значения по умолчанию для
пропущенных полей. Исключите правила INSERT/UPDATE, отложенные триггеры
и побочные изменения данных приёмника триггерами.

Новые строки вставляются с проверкой конфликта. Для существующих строк
в SET попадают только изменённые неключевые поля. Каждому набору изменённых
полей соответствует отдельный оператор. При переносе одних ключей возможны
только вставки. Отсутствующие строки остаются в таблице. Ядро сверяет число
записей и значения изменений после DML. Журнал содержит логические `inserted`
и `updated`, два остальных счётчика равны нулю. При успехе меняются только
`last_run_id` и `updated_at` в состоянии потока.

Из `docker/` запустите `python3 -u ../tests/integration/full_pg.py --xe`
(для 19c уберите `--xe`). Запускайте отдельно от других тестов. Тест временно
включает `in_case_full`, перезаписывает его состояние и локальную `keyed_dst`,
заменяет и затем очищает обе `case_src`. Для трассировки в тестовом сеансе
используется `auto_explain`. Процедуру вызывает runner.
