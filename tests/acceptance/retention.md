# Р7.3 · Процедура очистки и сценарий 12 · 15 декабря 2026

[Контракт и запуск](../../etl/README.md#очистка-по-сроку-хранения--р73) ·
[Интеграционный тест](../integration/retention.py) ·
[Чек-лист](../../docs/implementation-plan.md#чек-лист-р7--retention-в-postgresql)

База `1d8969124113a371186302aac4d89badd38315d6` включает [Р7.1](retention-fixtures.md),
[Р7.2](retention-batch.md) и [Р7.2а](retention-calendar.md).
В [Р6](stage6.md) на XE прошли 20 применимых сценариев. Здесь отдельно
проверяется сценарий 12. Полный цикл с Р6 и совокупную приёмку оставляем Р7.5.
Для Д5 ещё нужна конкуренция с загрузкой. Проверки ошибки между коммитами
и межсессионные опыты Р7.4 в этот прогон не входят.

## Контуры

Docker Engine 20.10.23, Compose 2.15.1. Из `docker/` обе конфигурации
прошли `docker compose config -q`. Локального образа 19c нет.
`docker pull container-registry.oracle.com/database/enterprise:19.3.0.0`
завершился на запросе манифеста с кодом 1, `unauthorized: authentication required`.
**Все интеграции на 19c пропущены**. Для повтора после получения доступа
нужен [отдельный проект](../../etl/README.md#запуск) без настроек и флага XE.

Для XE проверены свободные порты, отсутствие контейнеров и томов проекта.
Созданы `etlr73fsl6_ora-data` и `etlr73fsl6_pg-data`. Все три сервиса
healthy до интеграций. Через SQL*Plus получена версия 21.3.0.0.0,
через `version()` и `oracle_diag()` — PostgreSQL 17.5, oracle_fdw 2.7.0,
клиент Oracle 21.13.0.0.0. Airflow 2.9.3, Python 3.11.9, LocalExecutor.
Scheduler и metadatabase healthy, один живой SchedulerJob.

## Обновление с Р7.2а и повтор

Исходный стенд поднят до изменения SQL. Для воспроизведения из корня
готовой ветки используйте временную копию базы. Выберите незанятые порты
и новое имя проекта. Нужны готовые образы, Bash и Python 3.11+ с данными IANA.

```bash
set -e
python3 -m unittest discover -s tests/unit -v
export ROOT="$PWD" TMPDIR="$(mktemp -d)"
git archive 1d89691 docker etl tests | tar -x -C "$TMPDIR"
cd "$TMPDIR/docker"
export COMPOSE_PROJECT_NAME=etlr73fsl6 ORA_PORT=31573 PG_PORT=35473 AF_PORT=38073
export LAB_OWNER=DATA73 LAB_READER=READ73 LAB_WRITER=WRITE73
export PG_ADMIN=admin73 ETL_OWNER=owner73 ETL_RUNNER=runner73 APP_OWNER=appowner73 APP_SCHEMA=app73
export READ_SCHEMA=read73 WRITE_SCHEMA=write73 FILTER_SCHEMA=filt73
export READ_SERVER=rs73 WRITE_SERVER=ws73 AF_USER=air73 WEB_USER=web73
set -a
. ./xe.env.example
set +a
docker compose config -q
docker compose up -d --no-build
docker compose up -d --no-build --wait
docker compose ps
docker compose exec -T airflow python --version
docker compose exec -T airflow airflow version
docker compose exec -T airflow airflow config get-value core executor
docker compose exec -T airflow curl -fsS localhost:8080/health
docker compose exec -T airflow airflow jobs check --job-type SchedulerJob --local
PYTHONPATH=../tests/integration python3 - <<'PY'
from lab import pg,oracle
print(oracle("select version_full from product_component_version where product like 'Oracle Database%';"))
print(pg("""SELECT version(),oracle_diag(),statement_timestamp();
SELECT id,enabled,target::oid,retention_batch,retention_mode FROM etl.table_config WHERE id LIKE 'in_retention%';
SELECT count(*) FROM :"app".retention_dst;
SELECT proname,pg_get_function_arguments(oid),prosecdef,proconfig FROM pg_proc
WHERE pronamespace='etl'::regnamespace AND has_function_privilege(:'runner',oid,'EXECUTE') ORDER BY proname;"""))
PY
```

До обновления runner доступны три операции SECURITY DEFINER.
Входы `etl.load(text,text,text,text)`, `etl.log_load_error(text,timestamptz,text,text,text)`,
`etl.retention_batch(text,timestamptz,text)`. У функции параметры
`p_id text, INOUT p_cutoff timestamptz, INOUT p_rule text DEFAULT NULL, OUT p_deleted bigint`.
Оба потока отключены, режим rolling, лимит 10000. Цель с OID 16593 пуста.

Далее на тех же томах смонтированы обновлённые файлы. Для воспроизведения
замените их в копии командой ниже. Процедура появится в БД только при init.

```bash
cp "$ROOT/etl/sql/04_retention.sql" ../etl/sql/
cp "$ROOT"/tests/integration/{access,keys,relations,replace,retention}.py ../tests/integration/
PYTHONPATH=../tests/integration python3 -u - <<'PY'
from lab import pg,prepare
from access import check_contract
from retention_fixtures import experiment, seed_target, seed_case
from retention_calendar import configure_pair,MONTH,T,MOSCOW
from retention_batch import saved
assert pg("SELECT to_regprocedure('etl.retention(text)') IS NULL;")=='t'
with experiment() as marker:
    configure_pair(MONTH, '2 months')
    seed_case("composite")
    seed_target(T, local_zone=MOSCOW)
    pg(f"""INSERT INTO etl.table_state VALUES ('{marker}','2025-01-01',3,-1,now());
           INSERT INTO etl.row_state VALUES ('{marker}','preserve',1,3);
           CALL etl.log_load_error('{marker}',now(),'error','upgrade marker');""")
    before=saved()
    prepare(True)
    check_contract()
    assert saved()==before
    print('upgrade OK')
PY
```

До установки процедуры сохранён снимок обеих `case_src`, девяти строк
цели, четырёх таблиц §7 и последовательности журнала. После init совпали
все поля, включая настройки на два месяца и лимиты 2 и 3. Добавилась
четвёртая операция `etl.retention(IN p_id text)` с правами вызывающего
и без процедурного SET. Проверка сигнатур и прав прошла, код 0.

## Воспроизведение тестов

На хосте с Python 3.10.12 прошли 28 модульных тестов, проверка обновления,
`retention_fixtures` и `retention_batch`. Первый `retention_calendar`
завершился с кодом 1. Метод `datetime.fromisoformat` отклонил строку
`2026-12-15T00:45:41.7352-10:00` с четырьмя знаками дробной части.
Для повторного прогона использован Python 3.11.9 из образа Airflow
во временном каталоге на хосте. Обе версии Python без оптимизации.
На 3.11.9 те же 28 модульных тестов прошли. После добавления проверок
московского Нового года и сравнения полуночи с точным T на обеих версиях
прошли все 30 тестов. Версии Oracle в модульных тестах имитируются.

```bash
# Из docker/ на том же проекте с восстановленными фикстурами
for suite in retention_calendar retention access keys replace dispatch incremental full_pg \
             retention_fixtures retention_batch
do
    python3 -u "../tests/integration/$suite.py" --xe
done
```

## Сценарий 12 на XE

Вызов выполняется в отдельном соединении runner. При первом ожидании
на ключе (4543564, 16593) тест проверяет пару PID через `wait_for_target`.
Время начала берётся из `pg_stat_activity.query_start` для PID вызывающего.
В Python вычисляется T. Пока ключ занят, другая транзакция записывает
и фиксирует девять строк. Во всех опытах у вызывающего лимит 2,
у отключённого соседа 3.

Две сессии удерживают третью и пятую старые строки через FOR KEY SHARE.
Ожидания конкретных держателей подтверждены через `pg_blocking_pids`.
В новых снимках видны сначала семь, затем пять полных строк.
Во время третьего удаления наблюдатель встаёт в очередь за ключом цели.
После COMMIT он получает ключ, и уже тот же PID runner ждёт за ним.
До освобождения ключа и после завершения CALL остаток одинаков.
Числа ниже — разности размеров проверенных наборов, включая нулевую
четвёртую порцию. Триггеры на цель не устанавливались.

Для первого `in_retention` (PID 6926) начало CALL 15.12.2026
10:47:54.461024 UTC, T = 15.11.2026 10:47:54.461024 UTC.
При сравнении `changed_at` исчезли ключи (1,1)–(1,5), включая T − 1 мкс.
Остались (2,1) на T, (2,2) на T + 1 мкс, (2,3) свежая и (2,4) NULL.
Для `observed_at` смещения ±1 мкс поменяны местами между (1,5) и (2,2).
При сравнении `business_date` с точным T полночь дня T в UTC уже прошла,
а в календарных опытах московская полночь равна T.

Ниже указаны PID и время начала CALL 15.12.2026 в UTC.
У `in_retention` зона сеанса America/Los_Angeles, у `in_retention_full`
Asia/Tokyo. В последней строке у вызывающего нет записи в `table_state`,
в остальных случаях задан watermark 01.01.2025.

| Режим | Колонка | State-incremental | State-full |
|---|---|---|---|
| rolling | changed_at | 6926 · 10:47:54.461024 | 9416 · 10:49:00.288016 |
| rolling | observed_at | 7170 · 10:48:00.806987 | 9660 · 10:49:06.584789 |
| rolling | business_date | 7405 · 10:48:07.000807 | 9895 · 10:49:12.868847 |
| calendar_month | changed_at | 7639 · 10:48:13.314440 | 10129 · 10:49:18.978094 |
| calendar_month | observed_at | 7875 · 10:48:19.448768 | 10364 · 10:49:25.099975 |
| calendar_month | business_date | 8119 · 10:48:25.829489 | 10601 · 10:49:31.293368 |
| calendar_year | changed_at | 8354 · 10:48:32.049389 | 10845 · 10:49:37.636914 |
| calendar_year | observed_at | 8589 · 10:48:38.229340 | 11079 · 10:49:43.897184 |
| calendar_year | business_date | 8824 · 10:48:44.510004 | 11314 · 10:49:50.091745 |
| rolling | changed_at | 9173 · 10:48:53.847973 | 11663 · 10:49:59.662005 |

| Ожидание | Фактический результат у обоих профилей |
|---|---|
| rolling, 30 дней | T 15.11.2026 в то же время UTC, что в таблице выше |
| calendar_month, 2 месяца | T 01.11.2026 00:00 по Москве |
| calendar_year, 2 года | T 01.01.2025 00:00 по Москве |
| changed_at во всех режимах и business_date в календарных | 2, 2, 1, 0. Остались (2,1), (2,2), (2,3), (2,4) |
| observed_at во всех режимах | 2, 2, 1, 0. Остались (1,5), (2,1), (2,3), (2,4) |
| business_date в rolling, число удалений кратно лимиту | 2, 2, 2, 0. Остались (2,2), (2,3), (2,4) |

После каждого опыта повторный вызов на свежей строке и NULL оставил обе,
вызов на пустой цели завершился успешно. Все четыре таблицы §7, включая
watermark, обе `case_src` и последовательность номеров запусков совпали
со снимками до очистки. Номер расходует подготовительный маркер журнала.
После каждого профиля повторный init сохранил девять заново записанных строк,
состояние, правила и API. При прямом вызове для `date` с допустимым порогом
01.03.2025 00:00 UTC порции 2, 2, 1, 0 сохранили дату 01.03.2025.

### Отказы

| Условие | Ожидаемый и полученный отказ |
|---|---|
| Явный BEGIN, пустая цель и девять строк | invalid transaction termination в обоих случаях |
| REPEATABLE READ и SERIALIZABLE | требуется READ COMMITTED |
| Лимит 0 | требуется положительный retention_batch |
| У владельца ядра отозван DELETE | нужны SELECT и DELETE |
| У runner отозван EXECUTE функции порции | permission denied for function retention_batch |
| Вызов от APP_OWNER | permission denied |

После каждой ошибки снимок из другого соединения совпал с исходным,
включая полную цель и последовательность. Успешное восстановление
фикстур и повторная сверка API завершили сценарий 12 с кодом 0.

## Регрессия

| Набор | Проверенный результат на XE |
|---|---|
| retention_calendar | 17 заданных примеров. При автоматическом расчёте получены 01.11.2026 и 01.01.2025 в 00:00 по Москве. Смена режима и ошибочные сроки отклонены |
| retention | 20 опытов с барьерами, 20 повторов на свежих данных и 20 пустых целей. Сценарий 12 пройден |
| access | До и после повторного init доступны только четыре сигнатуры. Нет доступа runner к таблицам и FDW, нет EXECUTE у PUBLIC и APP_OWNER. Обнаружены временные лишние выдачи и перегрузка |
| keys | Внутренние функции закрыты, проекция и ключи проверены, потеря ключа за время ожидания обнаружена |
| replace | Запуски 25–28 успешны. Две ожидаемые ошибки задач Airflow (30 и 32) сохранили прежние строки, все четыре счётчика равны нулю. Запуски 33 и 34 удалили по две строки. Обе цели пусты после init |
| dispatch | Именованные и позиционные параметры, 33 отказа до running, проверка четырёх счётчиков и watermark. Запись unknown №48 с четырьмя NULL откатилась |
| incremental | Запуски 52 и 53 дали по одной вставке и обновлению, 54 и 55 — четыре нуля. Ошибки 90 и 92 сохранили watermark 01.02.2025 10:12 |
| full_pg | Запуск 93 дал (1, 1, 0, 0), повтор 94 — (0, 0, 0, 0). Watermark остался 01.03.2025 00:00 |
| retention_fixtures | Сохранены 9 строк цели и по 3 в case_src, затем пустые наборы. При обоих init совпали 24 конфигурации, 10 состояний, 2 строки row_state и 47 записей журнала |
| retention_batch | Прямой вызов, откат, повтор и пустая цель. Автоматический порог 15.11.2026 10:54:51.059482 UTC. Явный порог в полдень дал 2, 2, 2, 0 для date |

Все десять наборов в указанном цикле на Python 3.11.9 завершились
последовательно с кодом 0. Номера запусков, OID, PID и время при повторе
будут другими.

## Проверенная версия

SHA-256 изменённых исполняемых файлов относительно базы Р7.2а.

```text
81fe682907f6401e39279351f56383329fa62879d79d64ee5500a7e904986f39  etl/sql/04_retention.sql
a7f557054e0e9c261ab583332ae2877393447cc34aaee3e36a5d79e980998a39  tests/integration/access.py
d87e6c3885287017a0271bf95adfbf6fa433e20a6613d533575a817f0d8b305f  tests/integration/keys.py
d3b1395add54d3202866d193aaec02ed72d867e074e5ef2affc700642fc9a612  tests/integration/relations.py
9faa0f68876992e12ef91e98e20acb1d4b52c76ea8193c64b67180037cb920d1  tests/integration/replace.py
40e2ad747dd822634e8ca105b790c38f7995f3b6cc2fc001276b53157b6009da  tests/integration/retention.py
3c297de1be9ea27d5fd865eff334f7f35be163d21d6bf47948c05a0d026a6df2  tests/unit/test_retention.py
```
