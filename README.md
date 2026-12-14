# ora-pg-etl-core

Конфигурируемое ядро ETL для переноса таблиц между Oracle и PostgreSQL в обоих направлениях.
Вычисления выполняются в PostgreSQL, чтение и запись Oracle — через `oracle_fdw`,
а Airflow оркестрирует загрузки и retention. Поведение таблиц задаётся YAML-конфигурацией.

Требования к проекту: [ТЗ ядра ETL](specs/ЯДРО-ETL-ТЗ.md).
Реальные интеграции и данные конкретных проектов не входят в тестовый контур.

## Текущий статус

Подготовлен каркас репозитория. SQL-ядро, Python-обвязка, DAG, Docker-контур
и автоматические тесты ещё не реализованы. Команд запуска пока нет.

## Стек по ТЗ

PostgreSQL 17.5, Oracle 19c, `oracle_fdw` со сборкой из исходников и Oracle Instant Client 21 basiclite,
Airflow 2.9 с LocalExecutor, Python 3.11+, PL/pgSQL, YAML, Docker Compose с совместимостью с Podman.

## Структура

| Каталог | Назначение |
| --- | --- |
| `specs/` | Техническое задание |
| [etl/](etl/README.md) | SQL-ядро, Python-скрипты, конфигурация и DAG |
| [docker/](docker/README.md) | Будущий локальный тестовый контур |
| [tests/](tests/README.md) | Будущие модульные, интеграционные и приёмочные проверки |
| `docs/rules/` | Правила GitHub Flow и создания PR |
| `docs/templates/` | Шаблоны задач и ошибок |

Правила работы агента: [AGENTS.md](AGENTS.md).
