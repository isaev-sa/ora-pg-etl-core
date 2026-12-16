# Локальный стенд ETL

В [Compose](docker-compose.yml) входят Oracle, PostgreSQL 17.5 с oracle_fdw и
Airflow 2.9.3 с Python 3.11 и LocalExecutor. Данные вымышленные. Все пароли
тестовые, порты опубликованы только на `127.0.0.1`.

| БД PostgreSQL | Назначение | Пара подключений DEV |
|---|---|---|
| `dwh` | CRM и Billing в обоих направлениях, отдельные схемы для SQL-тестов | `pg_crm_dev`, `pg_billing_dev` и их варианты с суффиксом `_admin` |
| `analytics` | Платежи Billing из Oracle | `pg_analytics_dev` и `pg_analytics_dev_admin` |
| `airflow` | Метаданные и Variable | Отдельный логин без доступа к ETL |

[Тестовый backend](lab_secrets.py) предоставляет подключения только DEV.
Вызовы загрузки и очистки используют runner. Для административных операций
в образе есть выделенный Python `/opt/airflow/admin/bin/python` с pglast.
SQL смонтирован в PostgreSQL из `../etl/sql` в `/etl`, готовое дерево DAG
в Airflow из `../etl/airflow_dags` в `/opt/airflow/dags`. Оба каталога доступны
контейнерам только для чтения.

## Запуск

Нужны Docker Compose V2 с поддержкой `--wait` и Python 3.11 Linux x86_64
для загрузки [колёс admin](admin/requirements.txt). В новой оболочке из корня
репозитория задайте отдельное имя проекта, свободные порты и подсеть.

```bash
cd docker
export COMPOSE_PROJECT_NAME=etl19lab ORA_PORT=11521 PG_PORT=15432 AF_PORT=18080
export LAB_SUBNET=10.241.110.0/24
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
docker compose pull oracle
```

Если готовых образов PostgreSQL и Airflow нет, подготовьте их один раз.

```bash
python3.11 -m pip download --require-hashes --only-binary=:all: --no-deps \
  --dest admin/dist -r admin/requirements.txt
docker compose build airflow
docker compose build postgres
```

Запустите сервисы из этой же оболочки. Дождитесь `healthy` у всех трёх.

```bash
docker compose config -q
docker compose up -d --no-build --wait
docker compose ps
docker compose exec -T airflow airflow variables get environment
docker compose exec -T airflow airflow dags list-import-errors
python3.11 -u ../tests/integration/lab.py  # на XE добавьте --xe
```

[Проверка](../tests/integration/lab.py) сверяет версии, монтирования,
чтение источников через FDW и доступ к обеим БД из двух окружений Python.
Сценарии, изменяющие данные, выполняйте по [инструкции тестов](../tests/README.md)
в выделенном проекте. Результаты XE фиксируйте отдельно от приёмки на 19c.

## Работа с YAML

Откройте Airflow по адресу `http://127.0.0.1:$AF_PORT`, пользователь `lab`,
тестовый пароль `TestR10Web`. На свежей БД метаданных создаётся Variable
`environment=DEV`. Если удалить или изменить её, перезапуск сохранит этот выбор.
Для возврата на DEV выполните
`docker compose exec -T airflow airflow variables set environment DEV`.

Дождитесь успешного `ora_pg_etl_sync` и проверьте регистрацию пяти потоков
в `dwh` и одного в `analytics`. Загрузки остаются на паузе до ручного включения.
Для проверки подхвата YAML добавьте `crm__orders` из [инструкции ETL](../etl/README.md)
в [базовый файл CRM](../etl/airflow_dags/crm/etl/config/integrations.base.yaml)
на хосте. Объекты `oracle_crm.orders` и `crm.orders` подготовлены при init.
После разбора фабрики и очередного цикла sync проверьте `crm_load_orders` в UI,
статус задачи синхронизации и запись в БД. Перезапуск контейнеров не требуется.

```bash
docker compose exec -T postgres psql -X -U postgres -d dwh \
  -c "SELECT id, enabled FROM etl.table_config WHERE id='crm__orders'"
```

## Повторный init и остановка

При запуске на заполненных томах init автоматически не повторяется.
Дождитесь завершения операций, приостановите планирование на время работ
и выполните оба скрипта в той же оболочке с исходными параметрами проекта.

```bash
docker compose exec -T oracle bash "${LAB_SETUP:-/opt/oracle/scripts/setup}/01_lab.sh"
docker compose exec -T postgres bash /docker-entrypoint-initdb.d/01_lab.sh
```

При обновлении старого проектного стенда запускайте сервисы по очереди
через `docker compose up -d --no-build oracle`, затем аналогично `postgres`.
Как только доступен SQL-клиент соответствующей БД, выполните её команду init
выше, чтобы добавить новые тестовые объекты до проверки готовности.
После этого запустите весь проект через `docker compose up -d --no-build --wait`.
Сохраняйте имя проекта, обе исходные БД ETL, PDB и тома.

Остановка через `docker compose down` сохраняет именованные тома Oracle и PostgreSQL.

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

Если имя и оба тома (`ora-data`, `pg-data`) соответствуют завершённой проверке,
выполните `docker compose down --volumes`. Данные обеих БД и метаданные Airflow
будут удалены безвозвратно. Для стенда разработки сохраняйте тома.
