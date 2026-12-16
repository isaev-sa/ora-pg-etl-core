# Локальный тестовый контур

[Запуск, повторная инициализация и тесты](../etl/README.md).

## Стенд Р10

[Отдельный Compose](r10/docker-compose.yml) обслуживает две БД PostgreSQL
`dwh` и `analytics`, отдельные метаданные Airflow и одну PDB. В `dwh`
две независимые пары серверов чтения и записи, по одной для CRM и Billing,
в `analytics` только `billing_read`. [Таблицы и роли](../tests/acceptance/r10-04.md#объекты-и-права)
вымышленные. Все пароли тестовые.

Из корня проекта в новой оболочке с Python 3.11 Linux x86_64 подготовьте
[сборку](../docs/airflow-dags.md#сборка-и-проверка-версии) и сохраните
`OUTPUT`. Выберите свободные порты и подсеть, отдельное имя и оба новых тома.
Здесь показан вариант DEV на **XE 21c**.

```bash
export COMPOSE_PROJECT_NAME=orar1014 PG_PORT=15414 ORA_PORT=11514 AF_PORT=18014
export R10_SUBNET=10.241.14.0/24 R10_ENV=dev R10_SQL=multi
export COMPOSE_FILE="$PWD/docker/r10/docker-compose.yml"
set -a
. ./docker/xe.env.example
set +a
docker compose config -q
python3 -m pip download --require-hashes --only-binary=:all: --no-deps \
  --dest docker/r10/admin/dist -r docker/r10/admin/requirements.txt
docker compose build airflow
```

Если нет образа `ora-pg-etl-postgres:17.5`, выполните `docker compose build postgres`.
До подключения дерева Р10 дождитесь трёх healthy и проверьте стенд.

```bash
docker compose up -d --no-build --wait
docker compose ps
python3 -u tests/integration/r10_04_lab.py --xe
docker compose exec -T airflow airflow variables set environment DEV
docker compose exec -T airflow airflow variables get environment
export R10_DAGS="$OUTPUT/dags"
docker compose up -d --no-build --no-deps --force-recreate --wait airflow
docker compose exec -T airflow airflow jobs check --job-type SchedulerJob --local
python3 -u tests/integration/r10_04_airflow.py --xe
```

[Проверка БД](../tests/integration/r10_04_lab.py) сверяет версии, пути и
контрольные суммы монтирований, повторяет init дважды, сравнивает снимки
и проверяет откат записи. Перезапуск с прежними томами сам init не повторяет.
[Проверка Airflow](../tests/integration/r10_04_airflow.py) использует отдельный
диагностический DAG. Проверьте хэш из `/opt/airflow/dags/release`, оставьте
рабочие DAG на паузе до [регистрации](../docs/airflow-dags.md#порядок-выкладки).
`R10_ENV` выбирает тестовые роли и метки БД, среду DAG задаёт только Variable.
Для остановки с сохранением томов выполните `docker compose down`.
[Полный протокол](../tests/acceptance/r10-04.md) описывает очистку тестового проекта.

Для 19c потребуется доступ к Enterprise 19.3.0.0, другой проект на чистых томах,
новая оболочка без `xe.env.example` и команды без `--xe`. Для проектной
поставки заранее согласуйте изменения тестовой политики и проверочных
хэшей под фактическую систему и PDB, см. [открытые проверки](../tests/acceptance/stage10.md#открытые-проверки).

Следующие разделы относятся к отдельному режиму Р9 с одной парой серверов.
Не смешивайте проекты, тома и фабрики.

## Запуск отдельного стенда

Из корня проекта войдите в [Oracle Container Registry](https://docs.oracle.com/cd/G30554_01/books/DeployCont/c-Setting-Up-Oracle-Database.html)
после получения доступа к образу Enterprise 19c. Выберите свободные порты
и новое имя проекта. Все пароли в Compose тестовые.

```bash
cd docker
export COMPOSE_PROJECT_NAME="etl19-$(date +%s)" ORA_PORT=32198 PG_PORT=35198 AF_PORT=38198
docker login container-registry.oracle.com
docker compose config -q
docker compose up -d
docker compose up -d --no-build --wait
docker compose ps
docker compose exec -T airflow curl -fsS localhost:8080/health
docker compose exec -T airflow airflow jobs check --job-type SchedulerJob --local
docker compose exec -T airflow python /opt/airflow/tests/airflow_probe.py
```

После `up` дождитесь трёх `healthy` в `ps` перед проверками Airflow.
Проба рассчитана на демонстрационный комплект. Для [XE](../etl/README.md#запуск)
откройте отдельную оболочку в `docker/`, выберите другой проект и перед
`config` вместо входа в реестр выполните `set -a`, `. ./xe.env.example`, `set +a`.
При нехватке подсетей завершайте свой тестовый проект через
`docker compose down` перед следующим. Это сохраняет именованные тома.
При [обновлении с Р8](../etl/README.md#обновление-с-р8) нужны оба исходных тома.

## Airflow

По умолчанию `ETL_ENV=dev`, `ETL_CONFIG_DIR=../etl/config` относительно
этого каталога. Скрипты, YAML и рабочие DAG доступны контейнеру только
для чтения. [Тестовый backend](lab_secrets.py) передаёт Connection `lab`
от runner. Для метаданных Airflow используется отдельный вход.
До [сверки конфигурации и расписаний](../etl/README.md#фабрика-dag-загрузки-р95)
оставьте DAG на паузе. Запуск контейнера не применяет YAML в PostgreSQL.
Для регрессии используйте [порядок Р9](../tests/README.md#итоговая-проверка-р9).

## Состав

- `docker-compose.yml` — Oracle 19c (`container-registry.oracle.com/database/enterprise:19.3.0.0`),
  PostgreSQL 17.5 и Airflow 2.9 с Python 3.11 и LocalExecutor.
- `Dockerfile.pg` — многостадийная сборка PostgreSQL с `oracle_fdw` и Oracle Instant Client 21 basiclite.
- `oracle/init/` — идемпотентные скрипты тестовых пользователей, таблиц и выдуманных данных.
  Каталог монтируется в `/opt/oracle/scripts/setup`.
- `postgres/init/` — роли, схемы, FDW, user mappings, foreign tables, фильтрующие view и тестовые источники.

Имена серверов, схем и пользователей задаются параметрами. Для чтения Oracle используется отдельный
FDW-сервер с `SELECT` на источники. Для записи на втором сервере Oracle-пользователь получает `SELECT`,
`INSERT` и `DELETE` на приёмники. У тестовых Oracle-приёмников `upsert` и `replace` есть первичный ключ.
В их foreign tables опция `key` ставится на каждую колонку этого ключа.
Тестовые пароли должны быть явно помечены, реальные секреты в репозитории не хранятся.
