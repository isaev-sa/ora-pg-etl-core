# ora-pg-etl-core

Конфигурируемое ядро ETL для переноса таблиц между Oracle и PostgreSQL в обоих направлениях.
Вычисления выполняются в PostgreSQL, чтение и запись Oracle идут через `oracle_fdw`.
YAML задаёт профиль, расписание и часовой пояс каждого потока. Airflow запускает потоки по их расписаниям.

Профиль `State-replace` атомарно заменяет все строки в существующем приёмнике полным снимком источника.
Физическая очистка по сроку хранения доступна как отдельная опциональная операция для локальных
PostgreSQL-приёмников с профилем upsert.

Требования к проекту: [ТЗ ядра ETL](specs/ЯДРО-ETL-ТЗ.md).
Реальные интеграции и данные конкретных проектов не входят в тестовый контур.

## Текущий статус

Первый этап включает [тестовый контур и команды запуска](etl/README.md), метаданные
и `State-replace` в обоих направлениях. Р5.4–Р5.5 добавили двусторонний `State-full`.
Результаты [замены](tests/acceptance/stage1.md) и полного upsert
[в PostgreSQL](tests/acceptance/full_pg.md) и [в Oracle](tests/acceptance/full_oracle.md)
на Oracle XE записаны отдельно от приёмки на 19c. В Р5.6 проверены
[внутреннее чтение дельты и pushdown](tests/acceptance/delta.md).
В Р5.7 доступен [Event-append](tests/acceptance/events.md) в обоих направлениях.
Он переносит события из источников, которые только добавляют строки.
Повторная доставка в пределах лага создаёт дубли.
В Р5.8 [State-incremental](tests/acceptance/incremental.md) выбирает свежую версию
каждого ключа в дельте и применяет upsert в PostgreSQL или Oracle. Разные данные
на одной максимальной метке ключа прерывают загрузку до записи в приёмник.
В Р5.9 на XE проверены [конкурентные загрузки, откаты и счётчики](tests/acceptance/transactions.md).
История, retention, YAML и DAG factory
относятся к следующим этапам [плана](docs/implementation-plan.md).

## Стек по ТЗ

PostgreSQL 17.5, Oracle 19c, `oracle_fdw` со сборкой из исходников и Oracle Instant Client 21 basiclite,
Airflow 2.9 с LocalExecutor, Python 3.11+, PL/pgSQL, YAML, Docker Compose с совместимостью с Podman.

## Структура

| Каталог | Назначение |
| --- | --- |
| `specs/` | Техническое задание |
| [etl/](etl/README.md) | SQL-ядро, Python-скрипты, конфигурация и DAG |
| [docker/](docker/README.md) | Локальный тестовый контур |
| [tests/](tests/README.md) | Интеграционные проверки и приёмка |
| `docs/rules/` | Правила GitHub Flow и создания PR |
| `docs/templates/` | Шаблоны задач и ошибок |

Правила работы агента: [AGENTS.md](AGENTS.md).
