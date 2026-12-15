# Р7.2а · Календарный retention · 15 декабря 2026

[Контракт](../../etl/README.md#календарный-retention--р72а) ·
[Прямые пробы](../integration/retention_calendar.py) ·
[План](../../docs/implementation-plan.md#чек-лист-р7--retention-в-postgresql)

База `d345ae0af61a10fc1a12128ad762c9faded42198` включает PR #18.
Дерево совпадает с `40670a8`. В [Р6](stage6.md) на XE пройдены 20 сценариев.
Здесь проверялась функция одной порции. Процедура и сценарий 12 остаются в Р7.3.

## Контуры и воспроизведение

Docker Engine 20.10.23 и Compose 2.15.1. Проверка `docker compose config -q`
прошла для 19c и XE. Локального образа 19c нет. Из `docker/` команда
`docker pull container-registry.oracle.com/database/enterprise:19.3.0.0`
вернула `unauthorized: authentication required` при запросе манифеста, код 1.
**Интеграции на 19c пропущены** до получения доступа. Для повтора на 19c
нужны отдельные [проекты](../../etl/README.md#запуск) без настроек XE и флага `--xe`.

На обоих стендах XE использованы готовые образы. Перед стартом проверены
свободные порты, отсутствие контейнеров и томов проектов. На каждом созданы
свои `ora-data` и `pg-data`. До проверок все три сервиса healthy.
SQL*Plus показал Oracle 21.3.0.0.0, PostgreSQL 17.5 через `oracle_diag()`
подтвердил oracle_fdw 2.7.0 и Oracle client 21.13.0.0.0. Airflow 2.9.3,
Python 3.11.9, LocalExecutor, scheduler и metadatabase healthy, один живой SchedulerJob.
Оба потока отключены, лимиты 10000, общая цель пустая.

Команды для Bash из корня. Для повтора выберите новые имена проектов,
свободные порты и подсеть. Модульные тесты прошли без оптимизации на хосте
с Python 3.10.12 и в контейнере с 3.11.9, по 28 тестов. Версии Oracle в
модульных тестах имитируются.

```bash
set -e
python3 -m unittest discover -s tests/unit -v
docker run --rm --network none --entrypoint python3 -w /check \
  -v "$PWD/tests:/check/tests:ro" -v "$PWD/docker:/check/docker:ro" \
  -v "$PWD/etl/sql:/check/etl/sql:ro" apache/airflow:2.9.3-python3.11 \
  -m unittest discover -s tests/unit -v
export ROOT="$PWD" TMPDIR="$(mktemp -d)"
export APP_SCHEMA=lab72a READ_SCHEMA=src72a WRITE_SCHEMA=dst72a FILTER_SCHEMA=flt72a
export READ_SERVER=read72a WRITE_SERVER=write72a
export LAB_OWNER=DEMO72A LAB_READER=READER72A LAB_WRITER=WRITER72A
export ETL_RUNNER=run72a ETL_OWNER=core72a APP_OWNER=app72a AF_USER=flow72a WEB_USER=web72a
export PYTHONPATH=../tests/integration
cd docker
docker compose config -q
set -a
. ./xe.env.example
set +a
```

После выбора проекта из его каталога `docker/` выполните следующие команды.

```bash
docker compose config -q
docker compose up -d --no-build oracle
docker compose up -d --no-build --wait
docker compose ps
docker compose exec -T airflow python --version
docker compose exec -T airflow airflow version
docker compose exec -T airflow airflow config get-value core executor
docker compose exec -T airflow curl -fsS localhost:8080/health
docker compose exec -T airflow airflow jobs check --job-type SchedulerJob --local
python3 - <<'PY'
from lab import pg, oracle
print(oracle("select version_full from product_component_version where product like 'Oracle Database%';"))
print(pg("""SELECT version(),oracle_diag(),statement_timestamp();
SELECT id,enabled,target::oid,retention_batch FROM etl.table_config WHERE id LIKE 'in_retention%';
SELECT count(*) FROM :"app".retention_dst;"""))
PY
```

### Обновление с Р7.2

```bash
cd "$ROOT"
mkdir "$TMPDIR/old"
git archive d345ae0 docker etl tests | tar -x -C "$TMPDIR/old"
cd "$TMPDIR/old/docker"
export COMPOSE_PROJECT_NAME=etlr72aup9fz ORA_PORT=21574 PG_PORT=25474 AF_PORT=28074
# Запустите сервисы и проверьте версии по блоку выше.
```

OID цели 16591. До миграции колонки `retention_mode` не было. Для повтора
из каталога старого стенда используйте его тестовые помощники. Скрипт
заменяет два файла в смонтированной временной копии на тех же томах.
Внутри старой фикстуры только сверка восстановления учитывает появление
колонки. Для проверки самой миграции `saved()` читает исходные снимки
напрямую, ожидаемый режим добавляется только к записям до обновления.

```bash
python3 - <<'PY'
import json
import os
from pathlib import Path
import shutil
import retention_fixtures as rf
from access import check_contract
from fixtures import seed_case, snapshot
from lab import initialize, pg, prepare, verify_mounts
from retention_batch import FLOW, PEER, T, batch, saved

setup = prepare(True)
assert pg("""SELECT count(*) FROM pg_attribute
             WHERE attrelid='etl.table_config'::regclass AND attname='retention_mode';""") == "0"

def by_id(rows):
    return sorted(rows, key=lambda row: row["id"])

def baseline(tables):
    data = snapshot(tables)
    configs = json.loads(data["etl.table_config"])
    data["etl.table_config"] = by_id([{"retention_mode": "rolling", **row} for row in configs])
    return data

rf.snapshot = baseline
with rf.experiment() as marker:
    rf.configure(FLOW, days=45)
    rf.configure(PEER, days=45, batch=3, enabled=False)
    seed_case("composite")
    rows = rf.seed_target(T)
    pg(f"""
        INSERT INTO etl.table_state VALUES ('{marker}','2025-01-01',3,-1,now());
        INSERT INTO etl.row_state VALUES ('{marker}','preserve',1,3);
        CALL etl.log_load_error('{marker}',now(),'error','upgrade marker');
    """)
    before = saved()
    for name in ("01_schema.sql", "04_retention.sql"):
        shutil.copyfile(Path(os.environ["ROOT"], "etl/sql", name), Path("../etl/sql", name))
    verify_mounts(setup)
    initialize(setup)
    after = saved()
    for table in before:
        if table == "etl.table_config":
            expected = [dict(r, retention_mode="rolling") for r in json.loads(before[table])]
            assert by_id(json.loads(after[table])) == by_id(expected)
        else:
            assert before[table] == after[table]
    print(pg("""SELECT attnum,attnotnull,pg_get_expr(adbin,adrelid)
                FROM pg_attribute JOIN pg_attrdef ON attrelid=adrelid AND attnum=adnum
                WHERE attrelid='etl.table_config'::regclass AND attname='retention_mode';"""))
    check_contract()
    batch(FLOW, T, None, rows[2:], 2)
    try:
        pg("""UPDATE etl.table_config SET retention_mode='calendar_year', retention_interval='2 years'
              WHERE id IN ('in_retention','in_retention_full');""")
        before = saved()
        initialize(setup)
        assert before == saved()
        check_contract()
    finally:
        pg("""UPDATE etl.table_config SET retention_mode=DEFAULT
              WHERE id IN ('in_retention','in_retention_full');""")
PY
```

| Что проверялось | Ожидание и результат |
|---|---|
| Новая колонка | №18, NOT NULL, DEFAULT 'rolling'::text. Все 24 записи получили rolling, остальные поля совпали |
| Цель и обе case_src | 9, 3 и 3 строки, совпали все поля |
| table_state, row_state, run_log и последовательность | По одной записи, last_value = 1, is_called = true. Без изменений |
| Прямой вызов после обновления | Удалены 2 старейшие строки, остальные 7 совпали с эталоном |
| Второй init после смены обоих режимов на calendar_year и срока на 2 года | Сохранились все 7 строк, источники, настройки, состояния, журнал и последовательность. Сверка прав прошла после обоих init |

Перед выходом режимы возвращены в DEFAULT. Фикстуры восстановлены, код 0.

### Чистая установка

При первом старте этого проекта Docker не смог выделить сеть из стандартного
пула, код 1. До создания томов и контейнеров выбран свободный диапазон
10.227.72.0/24. С временным дополнением Compose повторный старт прошёл,
OID цели 16593. Для повтора на машине со свободным пулом дополнение не нужно.

```bash
cd "$ROOT/docker"
export COMPOSE_PROJECT_NAME=etlr72a9fz ORA_PORT=21573 PG_PORT=25473 AF_PORT=28073
cat > "$TMPDIR/network.yml" <<'YAML'
networks:
  default:
    ipam:
      config:
        - subnet: 10.227.72.0/24
YAML
export COMPOSE_FILE="docker-compose.yml:$TMPDIR/network.yml"
# Запустите сервисы и проверьте версии по общему блоку выше.
for suite in retention_fixtures retention_batch retention_calendar access keys replace relations integrity concurrency
do
    python3 -u "../tests/integration/$suite.py" --xe
done
```

## Расчёт владельца

Ожидания заданы вручную по московскому календарю. Сеанс America/Los_Angeles.
В таблице начала команд и полуночи границ указаны по Москве. Во всех 17
пробах сопоставлены моменты с точностью до микросекунды.

| Начало команды | Сроки по порядку | Ожидаемые и фактические даты включительно |
|---|---|---|
| 15.12.2026 00:05 | 1, 2, 3, 12, 24 месяца | 01.12.2026, 01.11.2026, 01.10.2026, 01.01.2026, 01.01.2025 |
| 15.12.2026 00:05 | 1, 2, 3 года | 01.01.2026, 01.01.2025, 01.01.2024 |
| 15.06.2026 00:05 | 24 месяца, 2 года | 01.07.2024, 01.01.2025 |
| 01.01.2026 00:00 | 1 месяц, 1 год | обе 01.01.2026, равны началу команды |
| 01.01.2026 00:05 | 2 месяца, 1 год | 01.12.2025, 01.01.2026. В UTC ещё 31.12.2025 |
| 29.02.2024 23:59:59.999999 и 01.03.2024 00:00 | 1 и 2 месяца соответственно | обе 01.02.2024 |
| 01.06.2012 00:05 | 1 месяц | 01.06.2012 со смещением +04 |

## Прямой вызов от runner

В Pacific/Honolulu при двух NULL тест сравнил границу с вычисленной в Python
по времени той же команды. Для `in_retention` 15.12.2026 13:24:21.406076
по Москве при двух месяцах ожидалась и получена полночь 01.11.2026.
Для `in_retention_full` в 13:24:50.716838 при двух годах получена ожидаемая
полночь 01.01.2025. В каждом случае откат порции из двух строк сохранил
снимок. Повтор с той же парой порога и маркера удалил две старейшие строки.

Для каждого режима и поля заново записаны девять строк. При лимите 2
и лимите отключённого соседа 3 результаты совпали с ожидаемыми ниже.
Сеансы America/Los_Angeles и Asia/Tokyo чередовались для основных границ.
Сверены полные строки после каждой порции, оба источника, §7 и последовательность.
В каждой серии порог и маркер сохранились.

| Поле | Граница | Удалено | Оставшиеся ключи (region_id, id) |
|---|---|---|---|
| changed_at | Московская полночь ±1 мкс и равенство | 2, 2, 1, 0 | (2,1), (2,2), (2,3), (2,4) |
| observed_at | Тот же момент ±1 мкс и равенство | 2, 2, 1, 0 | (1,5), (2,1), (2,3), (2,4) |
| business_date | Соседние даты и равенство | 2, 2, 1, 0 | (2,1), (2,2), (2,3), (2,4) |
| business_date | 01.01.2024 00:00:00.000001 по Москве | 2, 2, 2, 0 | (2,2), (2,3), (2,4) |

NULL сохранён во всех сериях. Повторный init с каждым календарным режимом
сохранил семь снимков. Вызов закрытого расчёта от runner отклонён.
Прямые пробы с ошибочным регистром режима, разным режимом отключённого соседа,
маркером без порога, поздним или бесконечным порогом завершились ожидаемым отказом.
Отклонены ноль, отрицательный и бесконечные сроки, 30 дней, примеси дня
или микросекунды, взаимно компенсирующиеся день и −24 часа, 1,5 месяца
и 13 месяцев для годового режима. После фиксации первой порции у обоих
потоков режим изменён с месячного на годовой при сроке 2 года и том же
допустимом T. Старый маркер дал ошибку «изменилось правило хранения».
Снимки при отказах сохранились. Без маркера новый запуск удалил ещё две строки.

## Результаты наборов XE

| Набор | Фактический результат |
|---|---|
| retention_fixtures | Семь снимков совпали при init с заполненными и пустыми таблицами, исходное состояние восстановлено |
| retention_batch | Для rolling в UTC подтверждены три типа, 2/2/1/0, порог внутри суток, откат, повторы, перечитывание после ожидания и защита цели |
| retention_calendar | Совпали границы, порции и отказы выше, обе фикстуры восстановлены |
| access | Ровно три сигнатуры, нет новых прав. Пробные выдачи обнаружены, после init сверка прошла |
| keys | Приватность внутренних функций, ключи, проекция и повторная проверка после ожидания подтверждены |
| replace | Успехи 22–25, ожидаемые ошибки Airflow 27 и 29 сохранили по две старые строки. После 30 и 31 цели пусты, повторный init прошёл |
| relations | Отказы при неверном источнике и наследовании, конкурентная DDL прошла, run_id 32 |
| integrity | Подтверждены отказы при RLS, нарушении снимка, правиле, отложенном триггере и пустой строке для Oracle. Проверка читателя прошла, run_id 44 |
| concurrency | Первая попытка прервана в паре 29. Полный повтор прошёл 32 пары на OID 16586 и 16509, 16 COMMIT и 16 ROLLBACK первой сессии, номера попыток 103–166 |

Первые восемь наборов завершились с кодом 0 с первой попытки.
Для concurrency код 0 получен при полном повторе. Из оставшихся записей
журнала только у 101 нарушен порядок времени.

### Порядок времени в журнале

Первый запуск `concurrency` завершился с кодом 1 после 28 полностью
проверенных пар. На 29-й паре в `lab.check_log` нарушено условие
`started_at <= finished_at`. У `r59_out_15_case` (pg2oracle, State-incremental)
в записи 101 статус ok, счётчики 1/1/0/0. Начало 10:30:21.539148 UTC,
окончание 10:30:21.518287 UTC, разность −20,861 мс. Запрос к журналу
подтвердил расхождение. Временных конфигураций и состояний r59, блокировок
с classid 4543564 перед повтором не осталось. Команда повтора на тех же
томах — `python3 -u ../tests/integration/concurrency.py --xe`. Код и проверки
не менялись. Первый прогон не засчитан.

Во время повтора три независимых наблюдателя сравнили по 5000 соседних
показаний с паузой 10 мс. На хосте `time.time_ns()` дал один шаг назад
(−86,919 мс), в контейнере postgres Bash `$EPOCHREALTIME` дал два
(минимум −85,608 мс). Для `clock_timestamp()` между вызовами `pg_sleep(0.01)`
в PostgreSQL шагов назад не обнаружено. Выборка начата после записи 101,
причину нарушения в этой записи установить нельзя.
[Похожие наблюдения](../../docs/technical-debt.md#повторное-наблюдение-на-xe-в-р65)
есть в Р5 и Р6. Загрузка и журналирование в Р7.2а не менялись.

### Дополнительные пробы

После регрессии внутри `experiment()` настроен календарный год со сроком
2 года, заполнены обе case_src, цель и контрольная запись table_state.
Принудительный RuntimeError дошёл до вызывающего кода. Снимок `saved()`
после выхода совпал с исходным, включая режимы и последовательность.

Для каждого из трёх полей в отдельной транзакции создан индекс по полю
и от владельца выполнен EXPLAIN подготовленного SELECT из выборки порции
с сортировкой по полю и ctid, LIMIT $2. При `enable_seqscan=off` и
`plan_cache_mode=force_generic_plan` получен Index Scan с Index Cond
`changed_at < ($1 AT TIME ZONE 'Europe/Moscow')`, аналогичным условием
для business_date и `observed_at < $1`. Индексы откатили. Это проверка
применимости индекса, фактический выбор плана зависит от данных и статистики.

## Проверяемая версия

SHA-256 изменённых SQL и тестов относительно базы Р7.2.

```text
2c01c50b481f077a39d1deb4e74fdc2d41dd37a81aafa5824b546ee98edb9185  etl/sql/01_schema.sql
ae9494543d8a192b381e72943bf64aab42c1cd2fce5a05560accefb32f8e8fc6  etl/sql/04_retention.sql
0fa391bbf15b8817e91a846f458df94c5862dfac185f4bde5bef9f5e8ae3d96a  tests/integration/retention_fixtures.py
2e037ea90fbbf3a5a5969dff3f598bea3d644e4bbc2cef310d3ecc1f847031b9  tests/integration/retention_calendar.py
47611a9f30e4e214414465ad50f185f801b5a2ae2e35b0558c011994039da449  tests/unit/test_retention_fixtures.py
```
