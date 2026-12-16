# ora-pg-etl-core

Ядро переносит таблицы между Oracle и PostgreSQL в обоих направлениях.
PostgreSQL выполняет загрузку и очистку, обращается к Oracle через
`oracle_fdw` и хранит состояние каждого потока. Airflow читает YAML,
регистрирует изменения и планирует отдельный DAG на каждый включённый поток.

## С чего начать

- [Установка SQL и добавление потока](etl/README.md) описывает объекты,
  разрешённые маршруты и пример `crm__orders`.
- [Фабрики и эксплуатация Airflow](docs/airflow-dags.md) описывают паузы,
  версионирование, диагностику и ручную сверку.
- [Стенд Docker](docker/README.md) содержит вымышленные CRM и Billing,
  две БД для ETL и отдельную БД метаданных Airflow.
- [Проверки](tests/README.md) и [протокол Р11](tests/acceptance/stage11.md)
  разделяют результаты Oracle XE и Oracle 19c. Приёмка §13 на 19c открыта.

## Быстрый старт

Из корня чистой рабочей копии с Python 3.11 создайте окружение и проверьте
YAML проектов для всех трёх сред. Для этой проверки не нужны подключения.

```bash
python3.11 -m venv .venv
. .venv/bin/activate
python -m pip install -r etl/airflow_dags/ora_pg_etl/core/requirements-db.txt
PYTHONPATH=etl/airflow_dags python -m ora_pg_etl.core.scripts.check --offline
python -m unittest discover -s tests/unit
```

После [подготовки образов](docker/README.md#запуск) разверните отдельный
демонстрационный стенд XE в новой оболочке со свободными портами и подсетью.

```bash
cd docker
export COMPOSE_PROJECT_NAME=etlxe21lab ORA_PORT=11522 PG_PORT=15433 AF_PORT=18081
export LAB_SUBNET=10.241.111.0/24
set -a
. ./xe.env.example
set +a
docker compose up -d --no-build --wait
python3.11 ../tests/integration/lab.py --xe
```

В Airflow на [локальном порту 18081](http://127.0.0.1:18081) дождитесь
успешного `ora_pg_etl_sync`. Убедитесь, что шесть загрузок стоят на паузе.
Добавьте [заказы CRM](etl/README.md#новый-поток) в базовый YAML на хосте,
дождитесь сообщения о проверке и вручную включите `crm_load_orders`.

## Состав поставки

В [etl/](etl/) входят [SQL](etl/sql/), [готовое дерево DAG](etl/airflow_dags/)
и инструкция. В рабочей среде содержимое дерева размещают прямо в
`dags/`. Демонстрационную [политику](etl/airflow_dags/ora_pg_etl/policy.json)
заменяет доверенная команда. Один раз для проекта добавляют фабрику, объекты,
политику и подключения. Дальше на подготовленных маршрутах достаточно YAML.

[ТЗ](specs/ЯДРО-ETL-ТЗ.md) · [План](docs/implementation-plan.md) ·
[Исторические результаты](tests/README.md#исторические-проверки)
