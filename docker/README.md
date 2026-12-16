# Локальный тестовый контур

[Запуск, повторная инициализация и тесты](../etl/README.md).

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
