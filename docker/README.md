# Локальный стенд ETL

В [Compose](docker-compose.yml) входят Oracle, PostgreSQL 17.5 с oracle_fdw и
Airflow 2.9.3 с Python 3.12.4 и LocalExecutor. Данные вымышленные. Все пароли
тестовые, порты опубликованы только на `127.0.0.1`.

| БД PostgreSQL | Назначение | Подключения DEV при штатном init |
|---|---|---|
| `dwh` | CRM и Billing в обоих направлениях, отдельные схемы для SQL-тестов | `pg_crm_dev`, `pg_billing_dev` и их варианты с суффиксом `_admin` |
| `analytics` | Платежи Billing из Oracle | `pg_analytics_dev` и `pg_analytics_dev_admin` |
| `airflow` | Метаданные и Variable | Отдельный логин без доступа к ETL |

[Тестовый backend](lab_secrets.py) предоставляет подключения только DEV.
Вызовы загрузки и очистки используют runner. Служебные DAG работают в том же
Python с `psycopg2-binary==2.9.9` и `pglast==7.25`. Роли и подключения проверяются
отдельно. Только тестовому backend нужен `/opt/airflow` в `PYTHONPATH`.
SQL смонтирован в PostgreSQL из `../etl/sql` в `/etl`, готовое дерево DAG
в Airflow из `../etl/airflow_dags` в `/opt/airflow/dags`. Исходные файлы
доступны контейнерам только для чтения.

При первом запуске PostgreSQL сохраняет свой `system_identifier` в отдельном
томе `lab-identity`. Проверка готовности и повторный init сверяют его с ID
кластера на томе `pg-data`. До запуска scheduler стенд подставляет этот ID
в правила DEV для обеих БД в копии `policy.json` на `tmpfs`. Значения STAGE
и PROD остаются демонстрационными. Комментарии к БД не нужны.

Если вы изменили тестовые маршруты в исходной демополитике при работающем
стенде, обновите её копию командой
`docker compose exec -T airflow bash /opt/airflow/lab.sh --policy-only`.
Вне Docker доверенная команда [заполняет политику](../docs/airflow-dags.md#доступ-к-подключениям)
до размещения в Airflow.

## Копия для демонстрации

Для опыта с новым потоком создайте копию **до запуска Compose**. Пример
`crm__orders` добавляет седьмой поток, а регрессионные проверки ожидают
исходные шесть. Из корня репозитория в новой оболочке Bash выполните

```bash
R11_DISPOSABLE="$(mktemp -d)" &&
  mkdir "$R11_DISPOSABLE/tests" &&
  cp -R etl docker "$R11_DISPOSABLE/" &&
  cp -R tests/integration "$R11_DISPOSABLE/tests/" &&
  cd "$R11_DISPOSABLE" &&
  export R11_DISPOSABLE
pwd
```

Убедитесь, что `pwd` показывает каталог копии. Сохраните путь до остановки
проекта. Для каждой независимой проверки создавайте новую копию
из исходного репозитория.

## Запуск

Нужны Docker Compose V2 с поддержкой `--wait` и Python 3.12 на Linux x86_64
для загрузки [колеса pglast](admin/requirements.txt). Из корня подготовленной
копии или репозитория задайте новое имя проекта, свободные порты и подсеть.
Для 19c начните в оболочке без настроек XE.

```bash
cd docker
export COMPOSE_PROJECT_NAME=etl19lab ORA_PORT=11521 PG_PORT=15432 AF_PORT=18080
export LAB_SUBNET=10.241.110.0/24
lab_args=()
```

По умолчанию используется Oracle Enterprise 19.3.0.0 с тестовой PDB `XEPDB1`.
Если образ ещё не подготовлен, получите доступ в Oracle Container Registry,
выполните `docker login container-registry.oracle.com` и `docker compose pull oracle`.

Для **отдельного** прогона на Oracle XE 21c вместо этого выберите новый проект
с собственными томами и подключите [настройки XE](xe.env.example).

```bash
export COMPOSE_PROJECT_NAME=etlxe21lab ORA_PORT=11522 PG_PORT=15433 AF_PORT=18081
export LAB_SUBNET=10.241.111.0/24
set -a
. ./xe.env.example
set +a
lab_args=(--xe)
docker compose pull oracle
```

Если готовых образов PostgreSQL и Airflow нет, подготовьте их один раз.
Используйте новый тег `ora-pg-etl-airflow:2.9.3-py312` для общего Python.
Сборка без сети проверяет версию Python, хеш колеса, `pip check` и
неизменность всех ранее установленных пакетов по `pip freeze --all`.

```bash
docker pull apache/airflow:2.9.3-python3.12
python3.12 -m pip download --require-hashes --only-binary=:all: --no-deps \
  --dest admin/dist -r admin/requirements.txt
docker compose build airflow
docker compose build postgres
```

Запустите сервисы из этой же оболочки. При первом запуске на пустых томах
init создаёт объекты Oracle и устанавливает SQL в обе БД ETL.
Дождитесь `healthy` у всех трёх сервисов.

```bash
docker compose config -q
docker compose up -d --no-build --wait
docker compose ps
docker compose exec -T airflow airflow variables get environment
docker compose exec -T airflow airflow dags list-import-errors
python3.12 -u ../tests/integration/lab.py "${lab_args[@]}"
```

[Проверка](../tests/integration/lab.py) сверяет версии, монтирования,
чтение источников через FDW и доступ к обеим БД для runner и admin.
Официальный образ соответствует [обязательным версиям](../docs/airflow-dags.md#проверка-перед-переносом).
Для проверки также всех сторонних пакетов используйте
[копию окружения из снимка](../tests/README.md#полный-снимок-airflow).
Сценарии, изменяющие данные, выполняйте по [инструкции тестов](../tests/README.md)
в выделенном проекте. Результаты XE фиксируйте отдельно от приёмки на 19c.

## Подготовка БД для проверки режимов установки

Перед созданием копии [подготовьте окружение для проверок](../tests/README.md#быстрая-проверка)
в корне репозитория. Оставьте его активным в оболочке с командами ниже.
Проверьте зависимости на хосте командой
`python -c 'import psycopg2, yaml, croniter, pglast'`.

Обычный запуск выше оставляет обе БД в `split`. Для проверки установки
обычным пользователем используйте [дополнительный файл Compose](r12.yml)
на **новой одноразовой копии**. Он разделяет подготовку БД и запуск ядра.
В `dwh` схема `etl` сначала отсутствует. В `analytics` её заранее получает
`etl_owner` без права `CREATE` на БД.

| `R12_MODE` | Назначение `dwh` |
|---|---|
| `single` | Логин `airflow_fdw` с четырьмя готовыми mappings |
| `split` | Вход `r10_crm_admin` с правом перейти в `etl_owner`, отдельный runner |
| `upgrade` | Заполненная 0.3.0 в `split`, mappings для обоих владельцев, снимок и `pg_dump` |

Для `upgrade` заранее выгрузите файл из тега. Выполните команду из Git-репозитория
после создания [копии](#копия-для-демонстрации) с переменной `R11_DISPOSABLE`.

```bash
git show v0.3.0:etl/sql/install.sql > "${R11_DISPOSABLE:?}/0.3.0.sql"
```

Пример подготовки для XE. Используйте отдельные каталоги, тома, свободные
порты, подсеть и новое имя проекта с префиксом `r12` для каждой проверки.
Для 19c начните в чистой оболочке без настроек XE, пропустите подключение
`xe.env.example` и оставьте `lab_args=()`.

```bash
cd "${R11_DISPOSABLE:?}/docker"
export COMPOSE_PROJECT_NAME=r12single PG_PORT=15451 ORA_PORT=11551 AF_PORT=18051
export LAB_SUBNET=10.241.151.0/24
export COMPOSE_FILE=docker-compose.yml:r12.yml R12_MODE=single
set -a
. ./xe.env.example
set +a
lab_args=(--xe)
seed_args=()
if [[ "$R12_MODE" = upgrade ]]; then seed_args=(--seed ../0.3.0.sql); fi
docker compose config -q
docker compose up -d --no-build --wait postgres
python -u ../tests/integration/r12_lab.py "${lab_args[@]}" \
  --report ../test-results/r12/prepare "${seed_args[@]}"
```

[Подготовка](../tests/integration/r12_lab.py) проверяет версии и монтирования,
входит под обычными логинами, обращается к Oracle и сравнивает снимки
до и после повторного init. В режиме `upgrade` она также проверяет исходный
файл по SHA-256 и заполняет тестовые потоки. До установки ядра и настройки
подключений оставьте scheduler остановленным. Храните архив с тестовыми
настройками только в закрытом каталоге прогона.

Для `single` и `split` продолжите в том же каталоге и с теми же переменными.

```bash
python -u ../tests/integration/r12_checkpoint.py "${lab_args[@]}" \
  --snapshot ../test-results/r12/prepare/snapshot.json
```

[Проверка первого запуска](../tests/integration/r12_checkpoint.py) изменяет
только одноразовую копию. В `single` оба проекта для `dwh` получают
`pg_dwh_dev`. В `analytics` сохраняется пара подключений. Сценарий дважды
применяет установщик в каждой БД, запускает scheduler, дожидается регистрации
и проверяет оба проекта. Затем снимает паузу с `crm_load_clients`, сверяет
две строки в `crm.clients`, журнал и метку времени, возвращает паузу.

Для `upgrade` на отдельной копии после подготовки выполните

```bash
python -u ../tests/integration/r12_transition.py "${lab_args[@]}" \
  --snapshot ../test-results/r12/prepare/snapshot.json \
  --report ../test-results/r12/transition
```

[Проверка переходов](../tests/integration/r12_transition.py) обновляет
заполненную `dwh` до 0.5.1 в `split`, переключает в `single` и возвращает
в `split`. В обоих направлениях она проверяет откат при ошибке DDL и
продолжение загрузки с прежней позиции. Сценарий изменяет тестовые данные
Oracle и роли кластера PostgreSQL. Запускайте его только в одноразовом
проекте, у которого ещё не запущен scheduler.

## Серверы для SQL-тестов

До первого запуска Compose выберите имена FDW-серверов для SQL-тестов в `dwh`.
По умолчанию это `READ_SERVER=demo_read` и `WRITE_SERVER=demo_write` с разными
пользователями Oracle. Для общего сервера на свежем проекте выполните

```bash
export READ_SERVER=demo_shared WRITE_SERVER=demo_shared
```

Оба сервиса используют эти переменные. При равных именах init создаёт одного
тестового пользователя `LAB_SHARED` (по умолчанию `DEMO_SHARED`) и один
mapping владельца ядра. В Oracle ему доступны `SELECT` на источниках и
`SELECT`, `INSERT`, `DELETE` на приёмниках. Сохраните выбранные параметры
для повторного init. Если существующие привязки отличаются, init выдаст ошибку.
Для проверки другого режима используйте отдельный проект с новыми томами.

Маршруты CRM и Billing остаются прежними. Имена их серверов зарезервированы.
В смешанном варианте `demo_shared` работает в обоих направлениях наряду
с раздельными серверами проектов. Для проверки общего сервера через Airflow
используйте [сценарий shared](../tests/README.md#scheduler-и-100-потоков).

## Работа с YAML

Откройте Airflow по адресу `http://127.0.0.1:$AF_PORT`, пользователь `lab`,
тестовый пароль `TestR10Web`. На свежей БД метаданных создаётся Variable
`environment=DEV`. Если удалить или изменить её, перезапуск сохранит этот выбор.
Для возврата на DEV выполните
`docker compose exec -T airflow airflow variables set environment DEV`.

В журнале `ora_pg_etl_sync` проверьте [статус каждой группы](../docs/airflow-dags.md#синхронизация-и-допуск).
До добавления заказов у CRM и Billing вместе должно быть пять потоков
в `dwh` и один в `analytics`. Считайте в `etl.table_config` только ID
с префиксами `crm__` и `billing__`. В `dwh` есть также [записи для SQL-тестов](postgres/init/sql/lab.sql).
Все шесть DAG загрузки остаются на паузе до ручного включения.

На [демонстрационной копии](#копия-для-демонстрации) добавьте
[`crm__orders`](../etl/README.md#новый-поток) в файл
`$R11_DISPOSABLE/etl/airflow_dags/crm/etl/config/integrations.base.yaml`
на хосте. Проверку `--offline` выполняйте из `$R11_DISPOSABLE`.
После следующего цикла sync из `$R11_DISPOSABLE/docker` проверьте
запись в БД и состояние допуска в метаданных Airflow.

```bash
docker compose exec -T postgres psql -X -U postgres -d dwh \
  -c "SELECT id, enabled FROM etl.table_config WHERE id='crm__orders'"
docker compose exec -T airflow python - <<'PY'
from ora_pg_etl.core.runtime import records

for flow_id, record in sorted(records("DEV").items()):
    print(flow_id, record.dag_id, record.phase)
PY
```

Для заказов ожидается `enabled = t` и строка `crm__orders crm_load_orders ready`.
После обновления определения DAG включите его вручную в Airflow.
Перезапуск контейнеров не требуется.

## Повторный init и остановка

При запуске на заполненных томах init автоматически не повторяется.
Приостановите планирование и внешние вызовы, дождитесь завершения операций
и выполните оба скрипта в той же оболочке с исходными параметрами проекта.
Они сохраняют [разные списки серверов и схем](postgres/init/sql/database.psql)
для `dwh` и `analytics`.

```bash
docker compose exec -T oracle bash "${LAB_SETUP:-/opt/oracle/scripts/setup}/01_lab.sh"
docker compose exec -T postgres bash /docker-entrypoint-initdb.d/01_lab.sh
```

Если на старом стенде есть допуски с метками из комментариев, сначала
подготовьте [миграцию допусков](../docs/airflow-dags.md#первый-запуск-и-смена-режима).
При обновлении старого проектного стенда запускайте сервисы по очереди
через `docker compose up -d --no-build oracle`, затем
`docker compose up -d --no-build --no-deps postgres`.
Как только доступен SQL-клиент соответствующей БД, выполните её команду init
выше, чтобы добавить новые тестовые объекты до проверки готовности.
После этого запустите весь проект через `docker compose up -d --no-build --wait`.
Сохраняйте имя проекта, обе исходные БД ETL, PDB и тома.

Остановка через `docker compose down` сохраняет именованные тома Oracle,
PostgreSQL и `lab-identity`. Для нового кластера используйте отдельный проект.

## Завершение одноразовой проверки

Сохраните результаты и убедитесь, что повтор или диагностика уже не нужны.
В [серии SQL](../tests/acceptance/r11-sql.md#повторная-выгрузка-и-остановка-стенда)
сначала сверьте контейнеры и удалите слот репликации. При [проверке обновления](../tests/acceptance/r11-upgrade.md)
между фазами используйте только `docker compose down`. Вторая фаза работает
с данными первой.

После последней фазы в том же каталоге, с теми же переменными окружения и
файлами Compose проверьте имя проекта, его контейнеры и тома.

```bash
echo "${COMPOSE_PROJECT_NAME:?Задайте имя одноразового проекта}"
docker compose ps -a
docker volume ls --filter "label=com.docker.compose.project=$COMPOSE_PROJECT_NAME"
```

Если имя и все три тома (`ora-data`, `pg-data`, `lab-identity`) соответствуют завершённой проверке,
выполните `docker compose down --volumes`. Данные обеих БД и метаданные Airflow
будут удалены безвозвратно. Для стенда разработки сохраняйте тома.
