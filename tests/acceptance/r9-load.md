# Р9.3 · Исполнитель загрузки · 15 декабря 2026

Родитель — [Р9.2](r9-logging.md) `9b1f359b290308dcd93324ce9d0f31c5d1adb6c5`.
Проверена версия коммита, добавившего этот протокол. Шаг охватывает
[одну попытку PythonOperator](../../etl/README.md#задача-загрузки-р93)
по §5, §8.1–8.2, §9, ФТ-24–25, 28–31, 36–37 и части Д6. SQL, права,
профили, YAML и прежний тестовый DAG остались прежними.

## Окружение

- На хосте .venv, Python 3.11.9 без оптимизации, Airflow отсутствует.
  Установлены зависимости requirements-db.txt, PyYAML 6.0.5, croniter 6.2.4,
  psycopg2-binary 2.9.13, pglast 7.25, tzdata 2026.6.
  ZoneInfo открыл Europe/Moscow.
- Docker Engine 20.10.23, Compose 2.15.1. Штатный `docker compose config -q`
  из `docker/` вернул 0. **Oracle 19c пропущен**. Локального Enterprise
  19.3.0.0 нет, `docker compose pull oracle` вернул 18, реестр потребовал
  авторизацию. Для 19c используйте штатное окружение без xe.env.example
  и флага `--xe`, путь init Oracle — `/opt/oracle/scripts/setup`.
- На XE использованы образы 21-slim-faststart `c3406edbfaa1`, PostgreSQL
  17.5 `154632991d90` и Airflow 2.9.3-python3.11 `ee1b31e2b8a3`.
  Проекты запускались по одному с новыми томами. До старта проверены
  отсутствие ресурсов проекта и возможность привязки портов на 127.0.0.1.
  Данные вымышленные, пароли только тестовые.
- На стенде получены Oracle XE 21.3.0.0.0, PostgreSQL 17.5, oracle_fdw 2.7.0,
  Oracle Client 21.13.0.0.0, Airflow 2.9.3 LocalExecutor, Python 3.11.9,
  postgres provider 5.11.2 и psycopg2-binary 2.9.9.

| Проект | Порты Oracle / PostgreSQL / Airflow | Версия |
|---|---|---|
| r93loadw6pz82 | 32173 / 36173 / 39173 | Первичные проверки до исправления обработки прерываний |
| r93loadb7xn46 | 32174 / 36174 / 39174 | Итоговая версия после исправления |

## Команды и проверки

Из корня в Bash

```bash
source .venv/bin/activate
python3 -m pip check
python3 -m py_compile etl/dags/etl_load.py tests/unit/test_etl_load.py tests/integration/{load,airflow_load_dag}.py
python3 -m unittest discover -s tests/unit -v
```

Коды 0. Зависимости согласованы. В первых двух прогонах 85/85.
Регрессия при прерывании очистки и записи журнала воспроизведена
отдельно командой `python3 -m unittest discover -s tests/unit -p test_etl_load.py -v`.
До исправления шесть ошибок в подслучаях с BaseException, код 1.
После исправления и добавления проверки пустого сообщения 12/12,
код 0. Полный набор **87/87** без пропусков.
[Двенадцать новых тестов](../unit/test_etl_load.py) на подменах проверили

- ровно один параметризованный CALL в порядке id, load_mode, delete_check,
  direction, явный commit и закрытие без второго commit
- NULL, частичный и полный ручной conf, игнорирование conf в других
  типах запуска, отказы неверных типов до подключения и защиту полей YAML
- при ошибке CALL полный rollback, закрытие, новое соединение, шесть
  аргументов журнала, commit и передачу того же исключения
- сбои подключения, настройки сеанса, курсора, rollback, commit, закрытия
  и отдельной записи. При отказе журнала исходное исключение получило
  примечание без вывода сообщения второй ошибки. Для исключения без текста
  в процедуру передано имя типа. Прерывание обоих close сохранило успех
  либо запрет повтора при неопределённом исходе

Для повтора выберите новое имя проекта и свободные порты. Команды для XE
из корня после активации окружения

```bash
cd docker
set -a
. ./xe.env.example
set +a
export COMPOSE_PROJECT_NAME=r93loadb7xn46 ORA_PORT=32174 PG_PORT=36174 AF_PORT=39174
docker compose config -q
docker compose up -d --no-build --wait
docker compose ps
docker compose exec -T airflow airflow jobs check --job-type SchedulerJob --local
docker compose exec -T airflow curl -fsS localhost:8080/health
docker compose exec -T airflow airflow dags list -o json
docker compose exec -T airflow airflow dags list-import-errors -o json
docker compose exec -T airflow python /opt/airflow/tests/airflow_probe.py
PYTHONPATH=../tests/integration python3 -c 'from lab import verify_mounts; verify_mounts("/container-entrypoint-initdb.d")'
export PGHOST=127.0.0.1 PGPORT="$PG_PORT" PGDATABASE=lab PGUSER=postgres
export PGPASSWORD="$(docker compose exec -T postgres printenv POSTGRES_PASSWORD)"
python3 ../etl/scripts/check.py --env dev --offline
python3 ../etl/scripts/apply_config.py --env dev --dry-run
python3 ../etl/scripts/apply_config.py --env dev
python3 ../etl/scripts/check.py --env dev
python3 -u ../tests/integration/load.py --xe
unset PGPASSWORD
```

Готовность, монтирования и команды конфигурации дали код 0. Все три сервиса
healthy, scheduler и metadatabase healthy, один живой SchedulerJob, списки
рабочих DAG и ошибок импорта пусты. Вход через lab от etl_runner,
READ COMMITTED, шесть отказов 42501 при прямом чтении. На тестовом стенде
было предупреждение о пустом ключе шифрования. Проверка dev дала 12/12,
10 отключены, ошибок 0. Предпросмотр и применение сохранили все 12 настроек.
Перед каждой серией [load.py](../integration/load.py) сверил БД libpq
с проектом Compose, SHA-256 монтирований, включая новый исполнитель,
тестовый DAG и оба файла dev, повторил init и полную проверку конфигурации.

## Попытки на XE

[lab_load](../integration/airflow_load_dag.py) лежит в /opt/airflow/tests,
имеет schedule=None. Для первой строки использован
`airflow tasks test --subdir /opt/airflow/tests/airflow_load_dag.py lab_load in 2025-01-01`.
Для остальных — прямой вызов PythonOperator.execute в контейнере
с объектом DagRun заданного типа. Airflow предупреждает об исполнении
вне TaskInstance. Исполнитель получает реальный PostgresHook и БД.
Код запуска успешной задачи 0. Для отказов проверены ненулевой выход
процесса, SHA-256 полного текста исключения psycopg2 и строка журнала.

На первом проекте предварительный прогон вернул 0. Было три успеха (1–3) и восемь ошибок
(4–7, 9, 11, 13, 14). Затем добавлены отказ чтения в pg2oracle, проверка
времени updated_at и сверка комплекта dev с каталогом хоста.
На том же проекте дважды запустили полный load.py. После исправления
прерываний повторили полный набор на втором проекте со свежими томами.
Все три серии вернули 0. В каждой 12 из 12 ожидаемых исходов.
В таблице указаны run_id. Порядок счётчиков — inserted, updated,
deleted, new_versions. Профиль State-replace, кроме явно указанного in_full.

| Первый проект | Итоговая версия | Опыт | Ожидание и факт |
|---|---|---|---|
| 15, 31 | 1 | in, CLI | oracle2pg, ok (2, 0, 1, 0). Вместо (80, old) строки (11, birch), (12, NULL) |
| 16, 32 | 2 | out, manual, full / none / pg2oracle | pg2oracle, ok (2, 0, 1, 0). Вместо (90, old) строки (21, pine), (22, NULL). Подмена id, профиля и Connection в conf проигнорирована |
| 17, 33 | 3 | in, scheduled с pg2oracle и by_hash в conf | oracle2pg, ok (2, 0, 2, 0), те же две строки |
| 18, 34 | 4 | r93_missing, настройки нет | oracle2pg, error «не найден или отключён» |
| 19, 35 | 5 | in_full, выключен | oracle2pg, State-full, error «не найден или отключён» |
| 20, 36 | 6 | in, incremental | oracle2pg, error «неподдерживаемые параметры» |
| 21, 37 | 7 | out, by_hash | pg2oracle, error «неподдерживаемые параметры» |
| 23, 39 | 9 | r93_read, чтение снимка | oracle2pg, error при приведении birch к integer |
| 25, 41 | 11 | r93_out_read, чтение копии источника с FORCE RLS | pg2oracle, error row-level security |
| 27, 43 | 13 | in_bad, вставка после DELETE | oracle2pg, error positive_id |
| 29, 45 | 15 | out_bad, вставка после DELETE | pg2oracle, error ORA-02290 |
| 30, 46 | 16 | r93_change, разовое pg2oracle | pg2oracle, error «локальный источник», сохранён профиль State-replace |

До и после каждой попытки отдельные сеансы проверяли обе цели (Oracle
напрямую через SQL*Plus), цель отключённого потока, обе таблицы состояния
и журнал. Время начала и окончания упорядочено в границах наблюдения.
Ровно одна новая строка, прежние сохранены, нет running. При успехе
обновились только last_run_id и updated_at в состоянии потока. Для
каждого error совпали исходное сообщение, направление и профиль,
четыре счётчика равны нулю. Цели и состояние не изменились.
Для отказов чтения в контексте были stage_source и CREATE TEMP TABLE.
Перед обоими отказами вставки цель содержала две строки. В контексте
ошибки виден INSERT из replace_snapshot. Ядро выполняет его после
DELETE и проверки, что в цели не осталось строк.

Для r93_change тестовая обёртка перед вторым подключением проверила
закрытие первого. Вспомогательный сеанс дождался снятия блокировки
(9303, 1). В этот промежуток наблюдатель проверил отсутствие новой
записи и сохранность целей и состояния, сменил профиль потока
на State-full и выполнил COMMIT. Базовое направление в БД осталось
oracle2pg. Запись error сохранила оба параметра попытки.

После каждой серии восстановлены цели и снимок четырёх таблиц §7.
На обоих проектах после load.py — 24 настройки, 0 строк журнала,
в БД Airflow по 0 строк XCom и DagRun. После последней серии номер
последовательности 46 на первом и 16 на втором проекте. Паузы и
монтирования не менялись. Рабочих DAG в этой версии нет.

## Граница проверки повторов

На первом проекте выполнена проба с подменой соединения для ошибок
COMMIT и ROLLBACK, код 0. На втором к этим ошибкам добавили
AirflowTaskTimeout при закрытии обоих ресурсов и отдельно прерывали
запись журнала. Код 0. DagBag обнаружил только lab_load, девять задач
с retries=2 и do_xcom_push=False. Оба сбоя завершились AirflowFailException
с верной фазой даже после предупреждений об очистке. Попытки записать
error не было. В трёх пробах журнала получено исходное исключение CALL.
Итоговая команда в контейнере с подменёнными соединениями

```bash
docker compose exec -T airflow python - <<'PY'
from unittest.mock import Mock, patch
from airflow.exceptions import AirflowFailException, AirflowTaskTimeout
from airflow.models.dagbag import DagBag
from airflow.models.dagrun import DagRun
from airflow.providers.postgres.hooks.postgres import PostgresHook
from dags.etl_load import UncertainLoad, execute_load

bag = DagBag(dag_folder="/opt/airflow/tests/airflow_load_dag.py", include_examples=False)
assert set(bag.dags) == {"lab_load"} and not bag.import_errors
dag = bag.dags["lab_load"]
assert all(t.retries == 2 and not t.do_xcom_push for t in dag.tasks)
print("lab_load", sorted(dag.task_ids))
for phase in ("COMMIT", "ROLLBACK"):
    with patch.object(PostgresHook, "get_conn") as connect:
        conn = connect.return_value
        conn.cursor.return_value.close.side_effect = AirflowTaskTimeout("cursor")
        conn.close.side_effect = AirflowTaskTimeout("conn")
        if phase == "COMMIT":
            conn.commit.side_effect = AirflowTaskTimeout("test")
        else:
            conn.cursor.return_value.execute.side_effect = ValueError("test")
            conn.rollback.side_effect = OSError("test")
        try:
            task = dag.get_task("out" if phase == "COMMIT" else "in")
            task.execute(context={"dag_run": DagRun(run_type="manual", conf={})})
        except AirflowFailException as exc:
            assert isinstance(exc.__cause__, UncertainLoad)
            assert exc.__cause__.phase == phase
            connect.assert_called_once_with()
            conn.close.assert_called_once_with()
            print(phase, type(exc).__name__)
        else:
            raise AssertionError(phase)

for failure in ("connect", "execute", "commit"):
    first, log = Mock(), Mock()
    original = ValueError("CALL")
    first.cursor.return_value.execute.side_effect = original
    timeout = AirflowTaskTimeout("log")
    if failure == "execute":
        log.cursor.return_value.execute.side_effect = timeout
    if failure == "commit":
        log.commit.side_effect = timeout
    with patch.object(PostgresHook, "get_conn", side_effect=[first, timeout if failure == "connect" else log]):
        try:
            execute_load(**dag.get_task("in_full").op_kwargs, dag_run=DagRun(run_type="manual", conf={}))
        except ValueError as exc:
            assert exc is original and "AirflowTaskTimeout" in exc.__notes__[0]
            print("log", failure, "original preserved")
        else:
            raise AssertionError(failure)
PY
```

Проверено решение исполнителя завершить задачу без автоматического
повтора. **Не проверялись** фактическое число попыток у scheduler,
расписания и запуски рабочих DAG (Р9.5–Р9.7). Подмена соединения
не воспроизводит сбой между фиксациями Oracle и PostgreSQL.
Журналирование unknown и блокировка следующих запусков до сверки
остаются в Р9.4. Обновление томов в этом шаге без изменений SQL
не повторялось, оно проверено [в Р9.2](r9-logging.md#обновление-с-р8)
и запланировано в Р9.8.

## Регрессия и завершение

Команды из той же оболочки в `docker/`. Две выборки из БД и проверка
планировщика выполнены после load.py на обоих проектах. На первом
дополнительно запущен replace.py и повторены эти проверки. Для второго
проекта пропустите первую строку. Старый DAG не использует новый
исполнитель, его код и SQL не менялись.

```bash
python3 -u ../tests/integration/replace.py --xe
docker compose exec -T airflow airflow jobs check --job-type SchedulerJob --local
docker compose exec -T airflow airflow dags list -o json
docker compose exec -T airflow airflow dags list-import-errors -o json
docker compose exec -T postgres bash -ec 'psql -XAt -U "$POSTGRES_USER" -d airflow -c "SELECT (SELECT count(*) FROM xcom), (SELECT count(*) FROM dag_run);"'
docker compose exec -T postgres bash -ec 'psql -XAt -U "$POSTGRES_USER" -d lab -c "SELECT count(*) FROM etl.table_config; SELECT count(*) FROM etl.run_log; SELECT last_value FROM etl.run_log_run_id_seq;"'
docker compose down --volumes -t 30
```

На первом проекте коды 0. [replace.py](../integration/replace.py) подтвердил API и права,
загрузки и повторы в обоих направлениях (50–53), два ожидаемых отказа
[lab_rollback](../integration/failure_dag.py) через airflow tasks test
(55 и 57, positive_id и ORA-02290, запись по старому контракту), пустые
снимки (58–59) и оба повторных init. Осталось 24 настройки и 8 строк
журнала, последнее значение 59. По-прежнему один живой SchedulerJob,
пустые списки DAG и ошибок импорта, 0 строк XCom и DagRun.
На втором проекте после повторной проверки load.py восстановил
обе цели. Один живой SchedulerJob,
списки DAG и ошибок импорта пусты, коды 0. После каждого проекта
удалены только его контейнеры, сеть и два тома, коды 0. Проверки по
именам проектов не нашли оставшихся ресурсов.

## Проверенная версия

SHA-256 исполняемых файлов от корня

```text
7891572170b42d053b1f0297cc95e3ac5fb44c32d95ca5e7e442a8746068491b  etl/dags/etl_load.py
0ffae92907771ccf740cf82058c512ec1dca48df35bac0e086a2f136e2760662  tests/unit/test_etl_load.py
24ad3f0c64e793d9049ed9a76444a278d2934c29998577948aec63d6aa18a525  tests/integration/load.py
07d7f459c0cfb11b1929e664f3890b763885e74471a60ea9b8e0038793c6ca40  tests/integration/airflow_load_dag.py
```
