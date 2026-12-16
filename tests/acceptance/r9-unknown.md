# Р9.4 · Неопределённый результат COMMIT · 15 декабря 2026

Проверяется изменение на родителе Р9.3 `fa7b69fce30750f5fd4dabfae30968ee7d5851cb`.
Область — §9, ФТ-24, 29–30, 36–38, части Д6–Д7. [Общий исполнитель](../../etl/dags/etl_load.py)
и [признак сверки](../../etl/dags/etl_reconcile.py) проверены с
[изолированными DAG](../integration/airflow_unknown_dag.py). Профиль в БД
State-replace, основной поток out, направление pg2oracle. Проверка
рабочей фабрики остаётся в Р9.7. SQL, права и YAML не менялись.

## Версии и команды

- Хост — .venv, Python 3.11.9 без оптимизации, без Airflow. PyYAML 6.0.5,
  croniter 6.2.4, psycopg2-binary 2.9.13, pglast 7.25, tzdata 2026.6,
  ZoneInfo открыл Europe/Moscow.
- Docker Engine 20.10.23, Compose 2.15.1. В каталоге `docker/` штатный
  `docker compose config -q` вернул 0. **Oracle 19c пропущен**. Локального
  Enterprise 19.3.0.0 нет, `docker compose pull oracle` завершился с кодом 18,
  реестр требует авторизацию. При доступном образе пропустите загрузку
  xe.env.example, используйте `/opt/oracle/scripts/setup` для сверки
  монтирований и опустите `--xe`.
- XE 21-slim-faststart `c3406edbfaa1`, ora-pg-etl-postgres:17.5
  `154632991d90`, Airflow 2.9.3-python3.11 `ee1b31e2b8a3`.
  Данные вымышленные, пароли только тестовые. Проекты поднимались по одному.
  До старта проверены отсутствие ресурсов с меткой проекта и свободная
  привязка всех трёх портов на 127.0.0.1. В каждом проекте два новых тома.

| Проект | Порты Oracle / PostgreSQL / Airflow | Область |
|---|---|---|
| r94unknownq7y32 | 32184 / 36184 / 39184 | Регрессия Р9.3 и первая серия Р9.4 |
| r94unknownz8u53 | 32185 / 36185 / 39185 | Повтор Р9.4 после изменения установки паузы |

Из корня в Bash

```bash
source .venv/bin/activate
python3 -m pip check
python3 -W error -m py_compile etl/dags/*.py tests/unit/test_etl_load.py tests/integration/{unknown,airflow_unknown_dag}.py
python3 -m unittest discover -s tests/unit -p test_etl_load.py -v
python3 -m unittest discover -s tests/unit -v
```

У зависимостей нет конфликтов. Первый прогон дал 20/20 и 95/95,
после проверки остановки для всех четырёх профилей pg2oracle —
**21/21 и 96/96** без пропусков, коды 0. [Тесты](../unit/test_etl_load.py)
сверили порядок операций, направление с оверрайдом, предельный id,
недоступность проверки, отказ сохранения и снятия признака, потерю
подтверждения COMMIT и ROLLBACK, сбои журнала, закрытие обоих сеансов,
запрет CALL даже при повторном исполнении той же задачи. Проверка
синтаксиса с `-W error` выявила неэкранированный `\gset` в новой команде
паузы (код 1). После перехода на raw-строку код 0.

Пример команд для повтора на XE, имя и порты замените на свободные

```bash
cd docker
set -a
. ./xe.env.example
set +a
export COMPOSE_PROJECT_NAME=r94unknownz8u53 ORA_PORT=32185 PG_PORT=36185 AF_PORT=39185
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
python3 -u ../tests/integration/unknown.py --xe
unset PGPASSWORD
```

На первом проекте перед unknown.py также выполнен
`python3 -u ../tests/integration/load.py --xe`, код 0. [Регрессия Р9.3](r9-load.md)
дала 12/12 ожидаемых исходов, номера 1–16. Три успеха и девять отдельных
записей error после отката, в том числе ошибки после DELETE в обеих СУБД.
Цели и метаданные восстановлены.

## Наблюдения на XE

В обоих проектах команды подготовки завершились с кодом 0. Три сервиса
healthy, метаданные и scheduler healthy, один живой SchedulerJob. В начале
второй серии списки DAG и ошибок импорта пусты. Получены XE 21.3.0.0.0,
PostgreSQL 17.5, oracle_fdw 2.7.0 с Oracle Client 21.13.0.0.0,
Airflow 2.9.3 LocalExecutor с Python 3.11.9, postgres provider 5.11.2
и psycopg2-binary 2.9.9. Вход через lab от etl_runner, READ COMMITTED.
В шести прямых чтениях получен ожидаемый SQLSTATE 42501. На тестовом
стенде Airflow предупредил о пустом ключе шифрования. Обе проверки dev
дали 12/12, отключены 10. Предпросмотр и применение не изменили настроек.

В обоих проектах сверены SHA-256 файлов обеих СУБД, init, SQL,
компонентов Airflow, DAG, загрузчика и выбранного комплекта dev.
[Набор](../integration/unknown.py) сопоставляет идентификатор кластера
и БД с Compose, повторяет init, проверяет регистрацию и объекты.
Для scheduler используется временное монтирование одного файла в отдельный
каталог. DAG lab_r94_out планируется каждые 20 секунд, catchup=False,
max_active_runs=1. Для ручной проверки второго потока и восстановления
созданы lab_r94_in и lab_r94_resume с schedule=None.

При входе в commit обёртка читает сохранённый признак из метаданных.
В обоих вариантах она возбуждает ConnectionError с одним текстом
`test lost COMMIT response`. Только тест знает точку обрыва.
При отказе журнала обёртка после успешной фиксации и потери ответа
дополнительно запрещает открыть второе соединение. Проверяется исходная
ошибка с отдельным примечанием о неподтверждённой записи.
Это имитация сбоя на стороне клиента. **Сбой между фиксациями Oracle
и PostgreSQL не воспроизводился.**

В каждой серии отдельные сеансы SQL*Plus и администратора PostgreSQL
проверяют данные, обе таблицы состояния и весь журнал. Порядок счётчиков
— inserted, updated, deleted, new_versions. Время начала `unknown`
совпадает с началом попытки в признаке. Время упорядочено в пределах
наблюдения. Для `ok` сверены номер и время обновления состояния.

| Опыт | PG run_id, первый проект | PG run_id, повтор | Ожидание и факт при обрыве |
|---|---|---|---|
| После успешного commit | 17, 18 | 1, 2 | Oracle (21, pine), (22, NULL). В PG `ok` (2, 0, 1, 0) и `unknown` (NULL × 4). last_run_id ссылается на `ok` |
| Закрытие до отправки COMMIT | 22 | 6 | Oracle (90, old), состояние целиком прежнее с last_run_id = −1 и updated_at = 02.01.2025 UTC. Только `unknown` (NULL × 4), нового `ok` нет |
| После успешного commit, журнал недоступен | 25 | 9 | Oracle (21, pine), (22, NULL). Сохранён только `ok` (2, 0, 1, 0) с соответствующим last_run_id. Запись `unknown` не состоялась |

В каждом случае last_watermark = 01.01.2025, last_load_id = 8, row_state
без изменений. При потере ответа на COMMIT не выполнялась попытка
автоматически поправить состояние, строки или счётчики. Отсутствие `ok`
само по себе не доказывает откат Oracle, поэтому сравнивались сами строки.

В первом проекте приостановка могла попасть в промежуток между завершением
TaskInstance и обновлением DagRun. Так произошло при недоступном журнале.
Scheduler успел завершить запуск до таймаута, код серии 0. До повтора
проверили SQL установки паузы на lab_r94_in внутри откатываемой транзакции
(код 0). В итоговой версии набор блокирует строку DAG перед проверкой
отсутствия активных запусков, при ошибке опыта останавливает Airflow
перед восстановлением фикстур.

Во втором проекте дополнительно проверили содержимое файла
`/opt/airflow/logs/dag_id=lab_r94_out/run_id=scheduled__2026-12-15T19:45:40+00:00/task_id=load/attempt=1.log`
до возврата штатного контейнера. Проверка через `docker compose exec -T airflow python`
нашла исходное `test lost COMMIT response`, примечание
«Запись unknown в etl.run_log не подтверждена (ConnectionError)»
и AirflowFailException вместе, код 0.

## Остановка и восстановление

Для каждой потери ответа проверялись следующие условия.

- Одна фактическая попытка на задачу при max_tries=2. У исходной задачи
  статус failed. В истории событий и текущих состояниях нет up_for_retry.
  В трассе одна загрузка дошла до commit, первое соединение закрыто
  до обращения к журналу.
- Следующий плановый запуск и ручной запуск после перезапуска Airflow
  завершились с failed. Для них в трассе только отказ до подключения.
  Нет дополнительной записи о загрузке или изменений в БД.
- После перезапуска проверены SchedulerJob, состояние scheduler и metadatabase,
  отсутствие ошибок импорта и SHA-256 тестового файла. Значение Variable
  совпало с исходным, включая run_id Airflow, try_number = 1, UUID попытки
  и время начала. [Команда оператора](../../etl/README.md#сверка-после-unknown)
  со значением `--release-attempt stale` вернула ожидаемый ненулевой код,
  запись сохранилась.
- Пока out остановлен, ручной in записал в PG (11, birch), (12, NULL).
  Только после проверки обеих БД и снятия признака по сохранённому
  attempt_id запущен lab_r94_resume для того же out. Проверены `ok`,
  обновление состояния, обе цели и отсутствие признака.

Дата всех запусков — 15.12.2026. Время UTC в таблице относится к
scheduled__ из run_id Airflow. Число блокировок включает дополнительные
плановые запуски, если они успели попасть в окно до установки паузы.

| Проект | Опыт | Время | Блокировки | PG run_id успехов in и out после проверки |
|---|---|---|---|---|
| Первый | После commit | 19:36:00 | 3 | 19, 20 |
| Первый | До COMMIT | 19:37:00 | 3 | 23, 24 |
| Первый | Отказ журнала | 19:38:00 | 4 | 26, 27 |
| Повтор | После commit | 19:43:00 | 4 | 3, 4 |
| Повтор | До COMMIT | 19:44:40 | 3 | 7, 8 |
| Повтор | Отказ журнала | 19:45:40 | 3 | 10, 11 |

Повторная серия завершилась с кодом 0. После возврата штатного контейнера
во втором проекте выполнена дополнительная проба метаданных, код 0.
У двух экземпляров с одним run_id и номером попытки разные attempt_id.
При id длиной 241 символ ключ занял 78 символов. В другом окружении
признак отсутствовал. Повторная вставка отклонена по уникальности ключа,
попытка снять чужой признак отклонена. Удаление владельцем прошло.

```bash
docker compose exec -T airflow python - <<'PY'
from datetime import datetime, timezone
from sqlalchemy.exc import IntegrityError
from dags.etl_reconcile import Guard, marker, variable_key

name = "a" * 241
first, other = [Guard("dev", name, "lab_check", 1) for _ in range(2)]
assert not first.pending() and first.attempt_id != other.attempt_id
first.hold(datetime.now(timezone.utc), "COMMIT")
try:
    assert first.pending() and not Guard("other", name, "lab_check", 1).pending()
    try:
        other.hold(datetime.now(timezone.utc), "COMMIT")
    except IntegrityError:
        print("duplicate prevented, key length", len(variable_key("dev", name)))
    else:
        raise AssertionError("guard overwritten")
    try:
        other.release()
    except ValueError:
        assert marker("dev", name)["attempt_id"] == first.attempt_id
        print("stale attempt prevented")
    else:
        raise AssertionError("guard removed")
finally:
    first.release()
assert not first.pending()
PY
```

После ревью для id с начальным дефисом в примеры CLI добавлен разделитель
`--`. На хосте через `PYTHONPATH=etl python3` и `runpy.run_module`
выполнен разбор аргументов из README с подменой сессии метаданных.
Для `-h`, `-daily` и `out` проверены чтение, отказ снятия по чужому
attempt_id, снятие по верному и последующий `null`. Код 0. Изменились
только документы, исполняемые файлы совпадают с повторной серией XE.

## Завершение

Проверка через `docker compose exec -T postgres psql -X -U postgres`
с `-d airflow` и `-d lab` в обоих проектах вернула код 0. В каждом
13 failed у lab_r94_out, по 3 success у lab_r94_in и lab_r94_resume.
Все три DAG на паузе. Ноль Variable, XCom, событий up_for_retry и запусков
в running или queued. После каждой пробы сверены с исходным снимком
обе цели, конфигурация, обе таблицы состояния и журнал. После серии
24 настройки и 0 записей журнала. Последнее значение последовательности
27 и 11 соответственно. После восстановления монтирований повторно
сверены SHA-256. SchedulerJob активен, ошибок импорта нет.

После каждого проекта `docker compose down --volumes -t 30` завершился
с кодом 0. Проверка по метке проекта подтвердила отсутствие контейнеров,
томов и сети. Стенды не работали одновременно.

## Проверенная версия

SHA-256 исполняемых файлов от корня для итоговой серии.
В первом прогоне до изменения порядка паузы у unknown.py был SHA-256
`4b435cfbc05cb60ad873dbe027628f0f460757ac7db28ce23443fabbdcf7c903`.
Исполнитель и обёртка одинаковы в обеих сериях.

```text
140943d17e41a0af521d43b99a5614596d3a2b547666ee756a1effd8e675009b  etl/dags/etl_load.py
3005a366a409d431f14c06d57a69d758641f4b32da770094ae2fba9ea87c0655  etl/dags/etl_reconcile.py
9985e42e11b113128102b5894756894e9e624cef53300994fd35034edbff008f  tests/integration/unknown.py
5fe61be36b354e88a386a3cf6e4b0d7828d0daeea016ef172f92cc24605551aa  tests/integration/airflow_unknown_dag.py
590a40b33e7d23c692862839bcde55854a7ec2357b72bc4a7db2d8dfe1a470b8  tests/unit/test_etl_load.py
```
