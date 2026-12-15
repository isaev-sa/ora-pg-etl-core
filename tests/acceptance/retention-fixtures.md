# Р7.1 · Фикстуры и права · 15 декабря 2026

[План](../../docs/implementation-plan.md#чек-лист-р7--retention-в-postgresql) ·
[Условия запуска и восстановление](../../etl/README.md#фикстуры-retention--р71) ·
[Проверки](../integration/retention_fixtures.py)

База Р6.6 — `c396574eb2041a1107b916f4b49b236e71570e32`. Изменения стенда и
тестов идентифицируются по SHA-256 ниже. Из [20 сценариев на XE в Р6.6](stage6.md)
здесь повторены отдельные проверки. Публичный API и таблицы ядра не менялись.
Сценарий 12, прямой вызов порции и конкуренция с очисткой остаются в Р7.2–Р7.4.
Обновление с Р6 и полная регрессия запланированы в Р7.5.

## Окружение и воспроизведение

Docker Engine 20.10.23, Compose 2.15.1. Оба варианта прошли `docker compose config -q`.
Локального образа 19c нет. Команда
`docker pull container-registry.oracle.com/database/enterprise:19.3.0.0`
вернула код 1 при запросе манифеста, `unauthorized: authentication required`.
**Запуск и интеграции на Oracle 19c пропущены.** После получения доступа
нужен отдельный [стенд 19c](../../etl/README.md#запуск) и те же наборы без `--xe`.

На XE использованы готовые образы, без пересборки. До старта проверены порты,
отсутствие контейнеров проекта и его томов. Созданы `etlr71q4z_ora-data` и
`etlr71q4z_pg-data`. До интеграций все три сервиса стали healthy. SQL*Plus
показал Oracle 21.3.0.0.0. PostgreSQL 17.5 через `oracle_diag()` подтвердил
oracle_fdw 2.7.0 и Oracle client 21.13.0.0.0. Airflow 2.9.3, Python 3.11.9,
LocalExecutor. У scheduler и metadatabase статус healthy, один живой SchedulerJob.

Для повтора в Bash из корня выберите свободные порты и новое имя проекта.
Тесты меняют вымышленные данные и запускаются строго по одному.

```bash
set -e
python3 -m unittest discover -s tests/unit -v
docker run --rm --network none --entrypoint python3 -w /check \
  -v "$PWD/tests:/check/tests:ro" -v "$PWD/docker:/check/docker:ro" \
  -v "$PWD/etl/sql:/check/etl/sql:ro" apache/airflow:2.9.3-python3.11 \
  -m unittest discover -s tests/unit -v
cd docker
export COMPOSE_PROJECT_NAME=etlr71q4z ORA_PORT=21571 PG_PORT=25471 AF_PORT=28071
export APP_SCHEMA=lab71 READ_SCHEMA=src71 WRITE_SCHEMA=dst71 FILTER_SCHEMA=flt71
export READ_SERVER=read71 WRITE_SERVER=write71
export LAB_OWNER=DEMO71 LAB_READER=READER71 LAB_WRITER=WRITER71
export ETL_RUNNER=run71 ETL_OWNER=core71 APP_OWNER=app71 AF_USER=flow71 WEB_USER=web71
docker compose config -q
set -a
. ./xe.env.example
set +a
export TMPDIR="$(mktemp -d)"
docker compose config -q
docker compose up -d --no-build --wait
docker compose ps
docker compose exec -T airflow python --version
docker compose exec -T airflow airflow version
docker compose exec -T airflow airflow config get-value core executor
docker compose exec -T airflow curl -fsS localhost:8080/health
docker compose exec -T airflow airflow jobs check --job-type SchedulerJob --local
docker compose exec -T postgres psql -XqAt -U postgres -d lab -c "
  SELECT version(),oracle_diag();
  SELECT count(*),count(*) FILTER (WHERE enabled) FROM etl.table_config;
  SELECT id,enabled,target::oid,retention_batch FROM etl.table_config WHERE id LIKE 'in_retention%';
  SELECT count(*) FROM lab71.retention_dst;"
docker compose exec -T oracle bash -ec 'echo "select version_full from product_component_version where product like '\''Oracle Database%'\'';" | sqlplus -s -L "$LAB_READER/$READ_PASS@//localhost:1521/$LAB_PDB"'
for suite in servers fixtures access concurrency history_fixtures retention_fixtures
do
    python3 -u "../tests/integration/$suite.py" --xe
done
```

## Ожидания и результаты

Модульные проверки прошли на хосте с Python 3.10.12 и в отдельном контейнере
с Python 3.11.9, по 26 тестов, без оптимизации. Включены независимые значения
для полуночи UTC на границе февраля и марта, отказ при T без зоны и обнаружение
подмены либо потери данных при init. Вывод версий Oracle в модульных тестах
получен с заглушками.

Перед первым повторным init ожидались пустая цель, две новые отключённые
записи и прежние шесть включённых. Получены 0 строк цели и 24 конфигурации,
из них 6 включённых. У обоих новых потоков `enabled=false`, OID 16585 и лимит 10000.

| Набор XE | Ожидание | Фактически |
|---|---|---|
| servers | Выявить неверные привязки FDW | Отклонены совпадение серверов, подмена таблицы, порядка полей, пропуск и отключение key. Проверены права и ключи Oracle |
| fixtures | Сохранить проверки State и Event | 11 наборов источника, физический и логический ключи, блокировка Event и 18 снимков при каждом из двух init |
| access | Сохранить интерфейс и права | Сигнатура load прежняя. Обнаружены пробные EXECUTE для PUBLIC и USAGE сервера для APP_OWNER, после отката и init лишних прав нет |
| concurrency | Сериализация загрузок и сохранение запрета DELETE на state_dst | 32 пары в обоих направлениях, 16 COMMIT и 16 ROLLBACK первой сессии. OID 16578 и 16501, номера попыток 2–65. Временные настройки убраны |
| history_fixtures | Сохранность History и прежних прав | INSERT и MAINTAIN, две ожидаемые ошибки CHECK, при init в целях по 2 строки, затем по 0. Снимки §7 совпали |
| retention_fixtures | Проверить общую цель, права, наборы и повторный init | Обе конфигурации, проекции и блокировка подтверждены, семь снимков совпали в каждом опыте. Исходное состояние восстановлено |

Все шесть наборов завершились с кодом 0 с первой попытки. Ожидаемые отказы
внутри наборов проверены самими тестами. Ошибок интеграций на XE не было.

### Фикстуры Р7.1

У `lab71.retention_dst` владелец `app71`, PK `(region_id, id)` из двух
обязательных integer. Остальные поля допускают NULL. Обе конфигурации читают
`src71.case_src` через `read71`, на одном OID используют upsert и none.
Автоматическая проекция вернула `region_id, id, label, changed_at` с типами
цели integer, integer, text, timestamp. Локальные date и timestamptz исключены.
У `in_retention` получены State-incremental, incremental и watermark changed_at,
у `in_retention_full` — State-full, full и NULL. Правило в обоих случаях
использует changed_at и 30 дней.

У `core71` до и после опытов на цели ровно SELECT, INSERT, UPDATE и DELETE.
Вызов `etl.lock_relation` от этой роли дал выданную ShareRowExclusiveLock
в `pg_locks`. На state_dst DELETE отсутствует. Сверка API и прав runner,
PUBLIC, APP_OWNER и привязок FDW прошла до и после повторных установок.

Для T = 1 марта 2025 00:00 UTC сверены все поля девяти строк. В changed_at
ключи (1,1)–(1,5) дали T минус 4, 3, 2, 1 сутки и 1 мкс соответственно.
Ключи (2,1)–(2,4) дали T, T + 1 мкс, T + 90 дней и NULL. В observed_at
при вводе со смещениями +03 и −07 по возрасту первыми идут (1,2) и (1,1),
на T − 1 мкс попадает (2,2). У business_date пять предыдущих дат, дата T,
следующая дата, 30 мая и NULL. Дважды получены одинаковые две строки
набора repeat. Проверка касается наполнения, SQL удаления строк в Р7.1 нет.

Перед init оба правила изменены на observed_at и 45 дней. Первый поток
включён с лимитом 2, второй оставлен отключённым с лимитом 3. В каждой из
трёх таблиц состояния и журнала проверено наличие контрольной записи.
Сравнение полных строк до и после обоих init показало следующие результаты.

| Опыт | retention_dst | case_src PG / Oracle через FDW | table_config | table_state | row_state | run_log |
|---|---:|---:|---:|---:|---:|---:|
| Заполненные таблицы | 9 | 3 / 3 | 24 | 1 | 1 | 49 |
| Пустые таблицы | 0 | 0 / 0 | 24 | 1 | 1 | 49 |
| После восстановления | 0 | 0 / 0 | 24 | 0 | 0 | 48 |

Дополнительно из `docker/` проверен выход по исключению. Изменены правило
второго потока, оба источника, цель и состояние. Получено исходное исключение
и `exception cleanup OK`. Все семь снимков совпали с исходными. В конце
остались 6 активных конфигураций из 24 и 48 записей прежних загрузок.

```bash
PYTHONPATH=../tests/integration python3 - <<'PY'
from datetime import datetime
import retention_fixtures as r
before = r.snapshot(r.TABLES)
try:
    with r.experiment() as marker:
        r.configure(r.FLOWS[1], column="business_date")
        r.seed_case("anchor")
        r.seed_target(datetime.fromisoformat("2025-03-01T12:34:56.123456-07:00"))
        r.pg(f"INSERT INTO etl.table_state(id) VALUES ('{marker}');")
        raise RuntimeError("r71 test")
except RuntimeError as exc:
    assert str(exc) == "r71 test"
else:
    raise AssertionError("lost error")
assert r.snapshot(r.TABLES) == before
print("exception cleanup OK")
PY
```

## Проверяемая версия

```text
0e005875960a6ea70694fad7de09df0902b9c91ee15017031040c84c6adce256  docker/postgres/init/sql/lab.sql
9db3e02dc88706fe99bbb779599400f6d50a90c234ff696235efc6946a1ade61  tests/integration/retention_fixtures.py
a220a941d24c0b5018f18b0864782e3853d0e1caa510b40524431eda5b9aa9a5  tests/unit/test_retention_fixtures.py
```
