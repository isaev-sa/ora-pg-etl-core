# Р9.6 · Ночная очистка · 15 декабря 2026

Проверяемая версия — локальный коммит с этим протоколом на родителе Р9.5
`dc63dcd9864cd00342c8d22561ca18ec3b931afa`. Область — §8.5, §9, сценарий
12, ФТ-25–26, ФТ-41, §14 и Д5. [Фабрика](../../etl/dags/factory.py) и
[задача](../../etl/dags/etl_retention.py) работают с прежними YAML, моделью
Р8 и [SQL Р7](../../etl/sql/04_retention.sql). Роли и сигнатуры не менялись.

## Хост и стенд

Хост — Python 3.11.9, оптимизация 0, Airflow не установлен. В .venv
PyYAML 6.0.5, croniter 6.2.4, psycopg2-binary 2.9.13, pglast 7.25
и tzdata 2026.6. ZoneInfo открыл Europe/Moscow. Команды Bash из корня

```bash
source .venv/bin/activate
python3 -m pip check
python3 -W error -m py_compile etl/dags/{etl_retention,factory}.py tests/unit/test_etl_retention.py tests/integration/{retention_dag,airflow_retention}.py
python3 -m unittest discover -s tests/unit -p test_etl_retention.py -v
python3 -m unittest discover -s tests/unit -v
cd docker
docker compose config -q
```

Коды 0. Конфликтов зависимостей нет. Пройдены **2/2** профильных
и **98/98** общих тестов без пропусков. [Автономная проверка](../unit/test_etl_retention.py)
сравнила полную последовательность обращений к Hook при успехе
и исключении. Один параметризованный CALL, READ COMMITTED, autocommit,
закрытие ресурсов, возврат исходного исключения. Прямых commit, rollback,
вызовов функции порции и журнала со стороны задачи нет.

**19c пропущен.** Локального образа Enterprise 19.3.0.0 нет.
Из `docker/` в штатной конфигурации `docker compose pull oracle` дал
код 18, реестр потребовал авторизацию. После получения доступа повторить
на новых томах без `xe.env.example` и `--xe`, для SHA-256 init Oracle
использовать `/opt/oracle/scripts/setup`. Обновление со старой версии
в Р9.6 не проверялось. Повторные init выполнялись на своих томах XE.

Docker Engine 20.10.23, Compose 2.15.1. До старта проверены отсутствие
контейнеров, томов и сети с меткой проекта `r96retq7m4` и свободная
привязка портов 32216, 36216 и 39216 на 127.0.0.1. Созданы сеть
и два новых тома. Данные вымышленные, пароли тестовые. Для повтора
выберите свободные имя и порты. Команды из `docker/` по порядку

```bash
set -e
set -a
. ./xe.env.example
set +a
export COMPOSE_PROJECT_NAME=r96retq7m4 ORA_PORT=32216 PG_PORT=36216 AF_PORT=39216
docker compose config -q
docker compose up -d --no-build --wait
docker compose ps
docker compose exec -T airflow airflow jobs check --job-type SchedulerJob --local
docker compose exec -T airflow curl -fsS localhost:8080/health
docker compose exec -T airflow python /opt/airflow/tests/airflow_probe.py
PYTHONPATH=../tests/integration python3 -c 'from lab import verify_mounts; verify_mounts("/container-entrypoint-initdb.d")'
docker compose exec -T airflow airflow dags list-import-errors -o json
```

Коды 0, все три сервиса healthy, metadatabase и scheduler healthy,
один живой SchedulerJob, ошибки импорта `[]`. Сверены SHA-256 init обеих
БД, SQL 01–04, скриптов Airflow, модуля config.py, всех Python-файлов
каталога DAG, базы и оверрайда. Проверены роли сеансов Airflow и lab,
вход etl_runner в READ COMMITTED, шесть отказов 42501 при прямом чтении.

| Сервис | Локальный образ | Фактические версии |
|---|---|---|
| Oracle XE | `c3406edbfaa1` | 21.3.0.0.0 в XEPDB1 |
| PostgreSQL | `154632991d90` | 17.5, oracle_fdw 2.7.0, клиент Oracle 21.13.0.0.0 |
| Airflow | `ee1b31e2b8a3` | 2.9.3, LocalExecutor, Python 3.11.9, postgres provider 5.11.2, psycopg2 2.9.9, PyYAML 6.0.1, croniter 2.0.5, tzdata 2024.1 |

## Команды проверок на XE

```bash
for suite in retention_fixtures retention_batch retention_calendar retention retention_transactions
do
    python3 -u "../tests/integration/$suite.py" --xe
done
export PGHOST=127.0.0.1 PGPORT="$PG_PORT" PGDATABASE=lab PGUSER=postgres
export PGPASSWORD="$(docker compose exec -T postgres printenv POSTGRES_PASSWORD)"
python3 ../etl/scripts/check.py --env dev --offline
python3 ../etl/scripts/apply_config.py --env dev --dry-run
python3 ../etl/scripts/apply_config.py --env dev
python3 ../etl/scripts/check.py --env dev
python3 -u ../tests/integration/factory.py --xe
python3 -u ../tests/integration/retention_dag.py --xe
unset PGPASSWORD
```

### Регрессия Р7

| Набор | Ожидание и факт | Код |
|---|---|---|
| retention_fixtures | Два выключенных потока, OID 16596, PK и права совпали. Повторный init сохранил заполненные и пустые фикстуры | 0 |
| retention_batch | Проверены лимит, строгая граница и порядок по трём колонкам, откат и отрицательные пробы при прямом вызове от runner | 0 |
| retention_calendar | Совпали 17 фиксированных границ, для двух периодов получены 01.11.2026 и 01.01.2025 в полночь по Москве. Неверные интервалы отклонены | 0 |
| retention | Сценарий 12. Оба профиля, три режима и три типа времени, отдельно без состояния. Явный BEGIN отклонён даже при пустой цели | 0 |
| retention_transactions | Д5. Загрузка и очистка в обоих порядках с COMMIT и ROLLBACK, поздний FK 23503, смена правила и OID, watermark, права. Состояние и фикстуры восстановлены | 0 |

В прямых вызовах Р7.4 на `changed_at` ожидаемые 2/2/1/0 подтверждены
для всех трёх режимов. XID непустых порций в порядке удаления

| Режим | Первая | Вторая | Третья |
|---|---|---|---|
| rolling | 2275 | 2280 | 2282 |
| calendar_month | 2303 | 2307 | 2309 |
| calendar_year | 2330 | 2334 | 2337 |

### Проверки разбора в Airflow

В штатном dev оба `check` дали 12 успешных записей, 10 отключённых,
ошибок 0. Предпросмотр и применение показали 12 записей без изменений.
Коды четырёх команд 0. В первом запуске
`docker compose exec -T airflow python /opt/airflow/tests/airflow_retention.py dev`
получены только `etl_load_in` и `etl_load_out`, код 0.

Две дополнительные пробы выполнены через
`docker compose exec -T airflow python -` в отдельных процессах, обе с кодом 0.
Они не меняли монтирование для scheduler и не исполняли задачи.

1. В TemporaryDirectory в контейнере к началу копии базы добавлены
   две включённые копии последней записи. У каждой id из 236 букв `a`
   и суффикса `b`, затем `a`. Оверрайд dev пуст. Через
   `patch("etl.scripts.config.load_config", partial(load_config, config_dir=tmp))`
   задан только каталог. В DagBag и после сериализации в JSON получены
   два разных task_id длиной 243 в порядке суффиксов `a`, `b`.
   Затем в dev по одному подставлены `retention_interval: null` для
   in_retention, `retention_col: null` для in_retention_full, правило
   changed_at / 3 days для in_event и для out_full. В каждом случае
   одна ошибка импорта с ConfigError и ожидаемой причиной, ноль DAG.
2. Для расчёта расписания в DagBag переданы обе записи Р8 в обратном
   порядке, с `enabled=True` и именами подключений lab и r96_full.
   В `next_dagrun_info` заданы часы и предыдущая точка 15 января
   и 15 июля 2026 в 00:01 UTC, `catchup=False`. До и после сериализации
   получено ожидаемое 16-е число в 00:00 UTC (03:00 в Москве),
   интервал данных нулевой.

[Регрессия фабрики Р9.5](../integration/factory.py) завершилась с кодом 0.
Проверены свежие расписания, паузы, сохранность признака сверки,
отказы импорта и возврат dev. Прямое исполнение операторов с контекстом
manual дало загрузки 13 (in) и 14 (out) от etl_runner, обе ok. Цели,
конфигурация, состояние и журнал восстановлены. В этой регрессии
в метаданных Airflow запусков не создавали.

## Проверка рабочего DAG

[Набор](../integration/retention_dag.py) проверяет соответствие подключения
хоста кластеру проекта и имени БД. Временная копия монтируется только
в Airflow. При каждой смене dev выполняются четыре команды Р8 выше
с `--config-dir` для копии. После возврата исходного каталога те же команды
выполняются без этого параметра. [Контейнерная проба](../integration/airflow_retention.py)
вызывается после сверки её SHA-256. Набор ждёт свежего разбора по
`last_parsed_time` и нужного состава задач в `serialized_dag`.

| Оверрайд | Р8, успешно / выключено | Ожидаемые и полученные задачи в etl_retention | Разбор scheduler, UTC |
|---|---|---|---|
| dev | 12 / 10 | DAG отсутствует в DagBag | До опытов Р9.5 подтвердил два DAG загрузки |
| Копия, лимит 2 | 12 / 7 | `clean_in_retention` через lab | 20:25:54.026341 |
| Добавлен второй поток, его лимит 3 | 12 / 6 | `clean_in_retention` через lab и `clean_in_retention_full` через r96_full | 20:26:24.421012 |

Обе копии дополнительно включали in_state без срока и in_event.
Для них и справочников in и out создавались только DAG загрузки.
У загрузок in_retention и in_retention_full сохранены `0 * * * *`
и `0 7 * * *` в UTC. В DagBag, после преобразования в JSON и обратно,
а также в метаданных совпали состав и параметры очистки. Один DAG
на паузе, независимые задачи по id, CronTriggerTimetable `0 3 * * *`
в Europe/Moscow, начало 01.01.2025 в этой зоне, max_active_runs=1,
catchup=False, retries=0, XCom выключен.

### Фактическое исполнение

Все четыре DagRun созданы вручную через `dag.test()` на паузе. Задачи
выполнялись в процессе пробы без планирования через scheduler. Значения
flow_id и postgres_conn_id из ручного conf проигнорированы. Проба фиксировала
имя подключения и роль при вызове настоящего PostgresHook. Получены
пять отдельных закрытых по завершении сеансов от etl_runner.
Второе имя подключения r96_full задано только в процессе проверки
через тестовые параметры lab. Время в таблице — UTC 15 декабря 2026.

| Время в идентификаторе Airflow | Проверка | Ожидание и факт |
|---|---|---|
| 20:25:58.067599 | Один поток, 9 строк | success, удалены 5, осталось 4 |
| 20:26:05.774866 | Новые 9 строк, отказ второй порции | failed у задачи и DAG, осталось 7 |
| 20:26:10.654387 | Ручной повтор после снятия FK | success, осталось 2 |
| 20:26:27.880269 | Два потока на OID 16596 | Обе задачи success, осталось 2 |

В первом опыте PID 17751 ждал ключ у PID 17709. Время начала CALL
из pg_stat_activity — 20:25:58.390407 UTC, ожидаемый T для 30 суток —
15 ноября 2026 в 20:25:58.390407 UTC. [Фикстура Р7](../integration/retention_fixtures.py)
подготовлена относительно T до освобождения ключа. Независимые сеансы
удерживали строки (1,2), (1,4), (1,5) и проверяли блокировки и все
поля цели. После каждой фиксации оставалось 7, 5 и 4 строки. Непустые
порции получили XID **3159, 3161, 3164**. Перед нулевой порцией PID
17751 снова ждал ключ у PID 17709. Строка с T − 1 мкс удалена,
остались (2,1) на T, (2,2) на T + 1 мкс, (2,3) на T + 90 суток и
(2,4) с NULL. Равенство и соседние значения подтвердили строгую границу.

Во втором опыте FK `r96_fk` защитил (1,4). В выводе Airflow проверено
исходное сообщение о нарушении FK с именем ограничения и потоком.
Удалены только (1,1) и (1,2). Обе строки второй порции и все последующие
сохранились. После снятия FK порог сдвинулся с 20:26:06.101312 до
20:26:10.962630 UTC 15 ноября. К этому моменту устарели в том числе
прежние T и T + 1 мкс. Сохранились (2,3) и (2,4).

В четвёртом опыте между `CALL etl.load('in_retention_full')` и ROLLBACK
PID 18215 удерживал ключ общей цели, XID 3235. Наблюдалось ожидание
очистки PID 18259 на этом ключе, все 9 строк оставались видимы.
После ROLLBACK отработали обе задачи. Для этого опыта метки заданы
относительно момента на сутки раньше ожидаемой границы. Остались
(2,3) и (2,4). Внутри `dag.test()` задачи исполнялись последовательно.

Для каждого опыта отдельные подключения сверяли обе case_src, всю
конфигурацию, table_state с контрольным watermark 01.01.2025 и временем
обновления, row_state, run_log и состояние последовательности журнала.
Изменений от очистки нет. В опыте с загрузкой исходный снимок получен
после её nextval. Номера расходовали только подготовительная запись
и сама загрузка.

## Завершение и ограничения

Набор `retention_dag.py --xe` и все вызовы CLI Р8 дали код 0.
Отказ второго DagRun был ожидаемой частью теста. Повтор после снятия
ограничения выполнен новым ручным DagRun. Повторять упавшие наборы
не потребовалось. После уточнения проверки свежести метаданных повторены
компиляция и все 98 модульных тестов, коды 0.

Повторены `docker compose ps`, проверка /health, SchedulerJob,
`verify_mounts`, CLI `check.py --env dev` и список ошибок импорта.
Коды 0, три healthy, один живой SchedulerJob, монтирования совпали,
12/12, 10 отключены, ошибок импорта нет. Команда
`docker compose exec -T airflow airflow dags list -o json` вернула
только in и out на паузе. В первом запросе к таблице dag ещё были
активны прежние записи. При следующей сверке после разбора в 20:27:44
UTC остались активны только etl_load_in и etl_load_out, у etl_retention
is_active=false и is_paused=true. Интервал parsing_cleanup_interval 60 с.

Сверка через `lab.pg`, `retention_fixtures.check_objects()` и
`unknown.metadata` из `docker/` с `PYTHONPATH=../tests/integration`
показала 24 настройки, обе исходные записи хранения выключены.
Пусты retention_dst, table_state, row_state и run_log, r96_ref удалена.
Последний номер последовательности 16. В Airflow 4 ручных DagRun,
5 TaskInstance, статусы сверены с таблицей выше. Ноль плановых запусков,
неоконченных попыток, снятых пауз, Variable, XCom и записей Connection
r96_full. Планирование рабочих запусков через scheduler остаётся в Р9.7.

Из `docker/` с теми же экспортами `docker compose down --volumes -t 30`
вернул 0. По метке `com.docker.compose.project=r96retq7m4` проверено
отсутствие контейнеров, сети и томов проекта.

### SHA-256 проверенной версии

```text
6612467d4586320162740b8bedeb864129a2dc826371b3377d6f480b7f9a40c4  etl/dags/factory.py
37271efaa19e4a8ef7df4eafe803f6c8f9b34e956da21689c44cfcbc5c0540e8  etl/dags/etl_retention.py
6084b7f02ced8dc00f51c4bacc02b90cf435bdc325b02a1cb0d00a4c0d1b1648  tests/integration/airflow_retention.py
ae71ce4f61f637fbae56c3358c224f58651fe2a7f7f1a921cc16e1f89b9932d4  tests/integration/retention_dag.py
39e71c289a66ac60091cc20575b2592ab8302f50567fa7a30867298e92e8699d  tests/unit/test_etl_retention.py
9eca3cba376b93688af1be1d3d3ff1b24ee3a9491a49e014034349e36cace369  etl/sql/04_retention.sql
1d12d9f91940cf26211029fa7af4dc2f179db2cffe880c6a595ba5876aacb639  etl/config/integrations.base.yaml
72681d6f812564b75add65cd39c9845812b6bda4a6101bd2e916c966e990322b  etl/config/envs/dev.yaml
f5d50602a1f215a66919ae2f9f97e1d7919f5e23c25249b83f5d4abb9d37ef2b  etl/scripts/config.py
```
