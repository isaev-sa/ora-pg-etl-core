# Р9.5 · Фабрика DAG загрузки · 15 декабря 2026

Проверяемая версия — коммит с этим протоколом на родителе Р9.4
`d3847efc93f0245b00ceecc2cd9873c8aa20a485`. Область — §5, §9–11,
ФТ-25, 27–28, 30, 37, 39 и часть Д6. [Фабрика](../../etl/dags/factory.py)
использует общий загрузчик, [задачу Р9.3](../../etl/dags/etl_load.py)
и [признак Р9.4](../../etl/dags/etl_reconcile.py). SQL, роли, демонстрационные
файлы и исполнитель не менялись.

## Стенд и воспроизведение

Хост — .venv, Python 3.11.9, оптимизация 0, Airflow отсутствует.
Установлены PyYAML 6.0.5, croniter 6.2.4, psycopg2-binary 2.9.13,
pglast 7.25 и tzdata 2026.6. ZoneInfo открыл Europe/Moscow.
В Bash из корня выполнены команды

```bash
source .venv/bin/activate
python3 -m pip check
python3 -W error -m py_compile etl/dags/factory.py etl/scripts/config.py tests/unit/test_profiles.py tests/integration/{factory,airflow_factory}.py
python3 -m unittest discover -s tests/unit -p test_profiles.py -v
python3 -m unittest discover -s tests/unit -v
```

Коды 0. Конфликтов зависимостей нет. До уточнения длины id полный набор
дал 96/96. После исправления 13/13 профильных и 96/96 общих без пропусков.
[Тест границы](../unit/test_profiles.py) принимает 237 символов, отклоняет
238, 241 и 242. Проверен отказ и для выключенной записи.

Docker Engine 20.10.23, Compose 2.15.1. В `docker/` команда
`docker compose config -q` для штатного проекта вернула 0.
**19c пропущен**. Локального образа Enterprise 19.3.0.0 нет,
`docker compose pull oracle` вернул 18, реестр потребовал авторизацию.
Для повтора на 19c после получения образа опустите загрузку xe.env.example
и `--xe`, для проверки монтирований используйте `/opt/oracle/scripts/setup`.

Для двух последовательных опытов использованы образы XE 21-slim-faststart
`c3406edbfaa1`, PostgreSQL 17.5 `154632991d90`, Airflow 2.9.3-python3.11
`ee1b31e2b8a3`. Перед каждым стартом проверены отсутствие контейнеров,
томов и сети с меткой проекта и свободная привязка портов на 127.0.0.1.
Каждый проект получил два новых тома. Данные вымышленные, пароли тестовые.

| Проект | Порты Oracle / PostgreSQL / Airflow | Назначение |
|---|---|---|
| r95factoryh6v2 | 32205 / 36205 / 39205 | Исходная граница 241, диагностика |
| r95factoryt7z3 | 32206 / 36206 / 39206 | Повтор с границей 237 |

Пример повтора на XE. Подставьте свободные имя и порты.
Выполняйте команды по порядку с проверкой кодов выхода.

```bash
cd docker
set -a
. ./xe.env.example
set +a
export COMPOSE_PROJECT_NAME=r95factoryt7z3 ORA_PORT=32206 PG_PORT=36206 AF_PORT=39206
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
python3 -u ../tests/integration/factory.py --xe
unset PGPASSWORD
```

## Почему изменена граница id

В первом проекте [набор](../integration/factory.py) завершился с кодом 1
на копии YAML. Для id из 241 буквы `a` длина `etl_load_<id>` равна 250.
DagBag прочитал DAG, сериализация в JSON и обратно прошла, ошибок импорта
не было. После разбора scheduler строка в `dag` была свежей, но
`SerializedDagModel.get_dag` вернул None. Блок finally вернул dev.
Отдельный вызов `_loads()` дал код 0 и два успеха от etl_runner,
номера 1 и 2. Данные и метаданные загрузок восстановлены.

На повторно смонтированной временной копии с тем же id проверены
`dag`, `serialized_dag`, `import_error` и
`/opt/airflow/logs/scheduler/*/factory.py.log` после двух разборов.
В журнале воспроизведён `StringDataRightTruncation` при INSERT в
`ab_view_menu.name` типа varchar(250). Для разрешения Airflow добавляет
ещё четыре символа `DAG:`. Запись разрешений откатывала сохранение DAG.
Отдельно в откатываемой транзакции `SerializedDagModel.write_dag` без
синхронизации разрешений успешно записал этот DAG. Диагностика и возврат
монтирования завершились с кодом 0.

[Общий валидатор](../../etl/scripts/config.py) теперь проверяет длину
`DAG:etl_load_<id>`. Прежде допустимые id длиной от 238 до 241 символа
требуют [проверки при обновлении](../../etl/README.md#профили-и-параметры-yaml).
Автоматического переименования, изменения схемы Airflow или выдач нет.

## Результаты на XE

На обоих проектах подготовка завершилась с кодом 0. Все три сервиса
healthy, один живой SchedulerJob, scheduler и metadatabase healthy.
Получены XE 21.3.0.0.0, PostgreSQL 17.5, oracle_fdw 2.7.0 с Oracle Client
21.13.0.0.0, Airflow 2.9.3 LocalExecutor, Python 3.11.9. В образе
postgres provider 5.11.2, psycopg2-binary 2.9.9, PyYAML 6.0.1,
croniter 2.0.5 и tzdata 2024.1. Стенд предупредил о пустом ключе шифрования.
[Проба](../integration/airflow_probe.py) подтвердила раздельные сеансы
airflow и lab, вход etl_runner, READ COMMITTED и шесть отказов 42501
при прямом чтении. В базе включены 0/12, в dev 2/12. Обе проверки
dev успешны для 12/12, отключены 10. Предпросмотр и применение не изменили
ни одной записи.

Сверены SHA-256 монтирований init, SQL, скриптов Airflow, загрузчика,
всего каталога Python-файлов DAG, базы и выбранного оверрайда. Набор
проверяет идентификатор кластера и имя БД, повторяет init и сверку
с YAML. Перед каждой контейнерной пробой сверяется и её SHA-256.

### Расписания

Второй проект. [Контейнерная проверка](../integration/airflow_factory.py)
сравнивает объекты DagBag, восстановленные из JSON и прочитанные из
`serialized_dag`. Для расчёта следующей даты использованы часы
15 января и 15 июля 2026 в 00:01 UTC и предыдущая точка в тот же момент.
В обоих случаях нулевой интервал данных, `run_after` совпадает с точкой.
В таблице указаны ожидаемые и полученные значения в UTC.

| Набор, id | Направление | Cron и зона | Connection | Январь | Июль |
|---|---|---|---|---|---|
| dev, in | oracle2pg | `*/15 * * * *` Europe/Moscow | lab | 15-го 00:15 | 15-го 00:15 |
| dev, out | pg2oracle | `5 * * * *` UTC | lab | 15-го 00:05 | 15-го 00:05 |
| r95, in | oracle2pg | `0 9 * * *` America/New_York | west | 15-го 14:00 | 15-го 13:00 |
| r95, 237 букв a | pg2oracle | `0 9 * * *` Asia/Tokyo | east | 16-го 00:00 | 16-го 00:00 |

На временной копии длина dag_id 246, строка разрешения заняла ровно
250 символов. Проверены обе записи расписаний и Connection ID в метаданных.
В журнале обработки `factory.py` поиск `grep -c ERROR` дал 0 совпадений
(код 1), повторная проверка Python подтвердила наличие предельного id
и отсутствие ERROR (код 0). Для west и east проверялась передача имени,
подключения с этими именами не создавались.

### Разбор и защита от повтора

- В dev получены только `etl_load_in` и `etl_load_out`. Нет `lab_rollback`.
  При создании в модуле порядок по id, в DagBag сверялось множество.
  На DAG одна задача `load`, PythonOperator с `execute_load`, четыре
  строковых аргумента, State-replace, `retries=2`, XCom выключен.
  Сверены `CronTriggerTimetable`, начало 01.01.2025 в зоне потока,
  `catchup=False`, `max_active_runs=1` и начальная пауза.
- На копии r95 отключён out, изменён in и добавлен предельный id.
  В свежем разборе ровно два DAG. Проверка ждёт до 85 секунд, учитывает
  `last_parsed_time`, активность и расписания из метаданных. Обнаружена
  одна старая запись. Отдельно при пустом оверрайде копии получено 0 DAG.
- При отдельных разборах внутри пробы проверены ошибки cron
  `0 1 31 2 *` и зоны `Nowhere/Invalid` у выключенного in_full,
  повтор out и отсутствующий файл окружения. В каждом случае получена
  одна ошибка импорта фабрики с `ConfigError` и диагностикой, 0 DAG.
  Эти ошибочные окружения использовал только тестовый DagBag.
  На штатных монтированиях `airflow dags list-import-errors -o json` вернул `[]`.
- При генерации для корректных файлов точки вызова BaseHook, Connection,
  Variable.get, SQLAlchemy, psycopg2, DNS и подключения через socket
  заменены проверками запрета вызовов. Обращений нет. Смена YAML
  не меняет снимок конфигурации, обеих таблиц состояния и журнала.
- Повторная синхронизация DAG в транзакции сохранила снятую паузу in.
  Изменение откачено без публикации в scheduler. До разбора на out
  установлен тестовый признак Р9.4. После разбора и попытки исполнения
  значение с тем же attempt_id сохранилось. Получен AirflowFailException
  до открытия соединения загрузки. Проба сняла свой признак по attempt_id.

### Исполнение и границы проверки

После возврата dev снова свежие in и out, одна устаревшая запись копии.
Команды чтения из [инструкции](../../etl/README.md#фабрика-dag-загрузки-р95)
показали активные DAG на паузе, штатные расписания, задачу с ожидаемыми
аргументами, пустые queued и running (коды 0).

Проверены непосредственно операторы из DagBag, с объектом DagRun типа
manual. Число вместо строки `load_mode` дало ожидаемый TypeError до
открытия соединения. Для обоих направлений переданы `full`, `none`
и своё направление. Лишние ключи `postgres_conn_id` и `flow_id` не
сменили подключение и поток. Открыты два реальных сеанса через lab,
оба от etl_runner. Отдельные сессии PostgreSQL и SQL*Plus подтвердили
полное содержимое целей. Порядок счётчиков — inserted, updated,
deleted, new_versions.

| run_id | Поток | Ожидание и факт | Цель после COMMIT |
|---|---|---|---|
| 1 | in | State-replace, oracle2pg, ok, (2, 0, 1, 0) | PostgreSQL (11, birch), (12, NULL) |
| 2 | out | State-replace, pg2oracle, ok, (2, 0, 1, 0) | Oracle (21, pine), (22, NULL) |

Во втором проекте весь `factory.py --xe` вернул **0**.
В `table_state` проверены ссылки на успешные запуски и сохранность
watermark и last_load_id. Снимок row_state совпал с исходным.
В этом наборе `updated_at` исключён из сравнения. Попадание времени
обновления в границы попытки проверяет [набор Р9.3](../integration/load.py).
Цели, настройки, состояние и журнал восстановлены.

Airflow предупреждает о прямом выполнении оператора вне TaskInstance.
Здесь не создавались DagRun в метаданных и не запускались задачи через
scheduler. Сценарии 15 и 16 полностью не закрыты. Плановые и ручные
запуски, повторы и инъекция потери ответа COMMIT на рабочей фабрике
остаются в Р9.7, ночная очистка — в Р9.6.

## Завершение

В обоих проектах повторены проверки готовности, монтирований, списка
DAG и ошибок импорта (коды 0). Из `docker/` через `lab.pg` в БД lab
и `unknown.metadata` в БД airflow проверены количества строк. Настроек
24, обе таблицы состояния и журнал пусты, последнее значение
последовательности журнала 2. Через `load.targets()` подтверждены
исходные (80, old) и (90, old). По нулю Variable, XCom, DagRun и
TaskInstance. Все DAG на паузе, в том числе устаревшая запись копии.
После каждого проекта `docker compose down --volumes -t 30` вернул 0.
Проверка по метке проекта подтвердила отсутствие контейнеров, томов и сети.

### SHA-256 исполняемых файлов итоговой серии

```text
fd36aad0c97958252e3ac52a2436008bbd2e1c897c08e6980c31d467780d792a  etl/dags/factory.py
140943d17e41a0af521d43b99a5614596d3a2b547666ee756a1effd8e675009b  etl/dags/etl_load.py
3005a366a409d431f14c06d57a69d758641f4b32da770094ae2fba9ea87c0655  etl/dags/etl_reconcile.py
f5d50602a1f215a66919ae2f9f97e1d7919f5e23c25249b83f5d4abb9d37ef2b  etl/scripts/config.py
c6d25489cdfb27d1132f9ce078f0820f32ed021442163f985d4165c964664dc2  tests/integration/factory.py
44ee5fea2a6ff0c61940400b0483b7af36545c358a964885b576f05cd52fc720  tests/integration/airflow_factory.py
1253d91017cac09c2cca56a35017491061aa536b70893252552e1767b2df1a1e  tests/unit/test_profiles.py
1d12d9f91940cf26211029fa7af4dc2f179db2cffe880c6a595ba5876aacb639  etl/config/integrations.base.yaml
72681d6f812564b75add65cd39c9845812b6bda4a6101bd2e916c966e990322b  etl/config/envs/dev.yaml
```
