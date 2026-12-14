# Локальный тестовый контур

Каталоги подготовлены по разделам 10–11 [ТЗ](../specs/ЯДРО-ETL-ТЗ.md).
Compose, Dockerfile и init-скрипты пока не реализованы; запустить контур сейчас нельзя.

## Будущий состав

- `docker-compose.yml` — Oracle 19c (`container-registry.oracle.com/database/enterprise:19.3.0.0`),
  PostgreSQL 17.5 и Airflow 2.9 с Python 3.11 и LocalExecutor.
- `Dockerfile.pg` — многостадийная сборка PostgreSQL с `oracle_fdw` и Oracle Instant Client 21 basiclite.
- `oracle/init/` — идемпотентные скрипты тестовых пользователей, таблиц и выдуманных данных.
  Каталог монтируется в `/opt/oracle/scripts/setup`.
- `postgres/init/` — роли, схемы, FDW, user mappings, foreign tables, фильтрующие view и тестовые источники.

До первого скачивания образа Oracle нужно подготовить доступ к Oracle Container Registry и войти в реестр.
[Инструкция Oracle](https://docs.oracle.com/cd/G30554_01/books/DeployCont/c-Setting-Up-Oracle-Database.html)

Имена серверов, схем и пользователей задаются параметрами. Для чтения Oracle используется отдельный
FDW-сервер с `SELECT` на источники. Для записи на втором сервере Oracle-пользователь получает `SELECT`,
`INSERT` и `DELETE` на приёмники. У тестовых Oracle-приёмников `upsert` и `replace` есть первичный ключ.
В их foreign tables опция `key` ставится на каждую колонку этого ключа.
Тестовые пароли должны быть явно помечены, реальные секреты в репозитории не хранятся.

При реализации добавить проверенные команды Docker Compose и Podman Compose,
настройку окружения, порядок инициализации, проверки готовности и остановки контура.
