# Р9.1 · Контур Airflow и подключения · 15 декабря 2026

База после `git fetch origin` — `73d719be2f0cbe75c49dc2102f50cd81104277c4`
(Р8). Проверяемая версия — коммит, добавивший этот протокол.
[Матрица Р8](stage8.md#матрица-12) даёт на XE 21/23. Это исходный результат.
В Р9.1 повторены проверки окружения, прав и State-replace. Рабочих DAG пока
нет, плановые запуски в 15 и запуск нового потока через DAG в 16 остаются открыты.

## Окружение и воспроизведение

Штатная конфигурация из `docker/` прошла `docker compose config -q` (0).
Локального образа Enterprise 19.3.0.0 нет. `docker compose pull oracle`
вернул 18, Oracle Container Registry потребовал авторизацию. **19c пропущен**.
Для повтора на 19c после получения доступа используйте
[штатный запуск](../../etl/README.md#запуск), без xe.env.example и `--xe`,
с путём init `/opt/oracle/scripts/setup`.

Docker Engine 20.10.23, Compose 2.15.1. Локальные образы XE 21-slim-faststart
`c3406edbfaa1`, PostgreSQL 17.5 `154632991d90`, Airflow 2.9.3-python3.11
`ee1b31e2b8a3`. Сборка с нуля не требовалась. Podman на хосте отсутствует.
Два проекта запускались последовательно. Первая попытка создать вторую
сеть параллельно вернула 1 из-за исчерпания пула подсетей Docker.
После удаления первого тестового проекта повтор прошёл. Порты проверяли
привязкой к 127.0.0.1, до старта проверяли отсутствие контейнеров, сети и
томов с именем проекта. Все данные вымышленные, пароли только тестовые.

| Проект | Порты Oracle / PG / Airflow | Роль | YAML |
|---|---|---|---|
| r91paxvihnibase | 31951 / 35951 / 38951 | `etl_runner` | Штатный каталог, dev по умолчанию |
| r91paxvihnirole | 31952 / 35952 / 38952 | `etl runner@r9:/#?` | Отдельная копия, r91 |

На хосте в .venv Python 3.11.9, оптимизация 0, Airflow не установлен.
Зависимости [requirements-db.txt](../../etl/scripts/requirements-db.txt)
включают PyYAML 6.0.5, croniter 6.2.4, psycopg2-binary 2.9.13 и pglast 7.25.
IANA Europe/Moscow доступна, tzdata 2026.6. Команды из корня

```bash
source .venv/bin/activate
python3 -m pip check
python3 -m py_compile docker/lab_secrets.py tests/integration/{airflow_probe,lab}.py tests/unit/test_replace.py
python3 -m unittest discover -s tests/unit -v
python3 etl/scripts/check.py --env dev --offline
bash -n docker/airflow.sh
```

Коды 0. В первом модульном прогоне новый тест ожидал имя файла хоста
вместо пути в контейнере, код 1. После исправления ожидания **75/75**
без пропусков. Валидатор дал ожидаемые 12/12, отключены 10, ошибок 0.

Для каждого проекта используйте отдельную оболочку Bash из корня,
уникальное имя и свободные порты. Ниже параметры двух серий.
Для второй серии выполните блок внутри `if`, задав `variant=role`.
В реальном прогоне для неё также передан сгенерированный тестовый
`RUNNER_PASS` с зарезервированными символами. Сохраните одно значение
в окружении до конца прогона. Не печатайте вывод `compose config` без `-q`.

```bash
source .venv/bin/activate
cd docker
set -a
. ./xe.env.example
set +a
export COMPOSE_PROJECT_NAME=r91paxvihnibase ORA_PORT=31951 PG_PORT=35951 AF_PORT=38951
if [[ ${variant:-base} == role ]]; then
    export COMPOSE_PROJECT_NAME=r91paxvihnirole ORA_PORT=31952 PG_PORT=35952 AF_PORT=38952
    export ETL_RUNNER='etl runner@r9:/#?' ETL_ENV=r91 ETL_CONFIG_DIR="$(mktemp -d)"
    export RUNNER_PASS="$(python3 -c 'import secrets; print(secrets.token_urlsafe(16))')@%:/?#\""
    cp -R ../etl/config/. "$ETL_CONFIG_DIR/"
    chmod 755 "$ETL_CONFIG_DIR"
    sed 's|\*/15|*/17|' "$ETL_CONFIG_DIR/envs/dev.yaml" >"$ETL_CONFIG_DIR/envs/r91.yaml"
    python3 ../etl/scripts/check.py --config-dir "$ETL_CONFIG_DIR" --env r91 --offline
fi
docker compose config -q
docker compose up -d --no-build --wait
```

Выполните [проверку готовности](../../etl/README.md#подключение-airflow)
после старта и перезапуска. Дополнительные команды из `docker/`

```bash
docker compose exec -T airflow airflow dags list -o json
docker compose exec -T airflow python /opt/airflow/etl/scripts/check.py --env "${ETL_ENV:-dev}" --offline
docker inspect --format '{{range .Mounts}}{{.Destination}} RW={{.RW}} {{end}}' "$(docker compose ps -q airflow)"
PYTHONPATH=../tests/integration python3 - <<'PY'
from lab import verify_mounts
verify_mounts("/container-entrypoint-initdb.d")
PY
python3 -u ../tests/integration/access.py --xe
python3 -u ../tests/integration/replace.py --xe
docker compose stop -t 30
docker compose up -d --no-build --wait
```

Повторите только проверки готовности и монтирований. До удаления второго
проекта сверьте расписания с [загрузчиком на хосте](../README.md#контур-airflow-р91)
и выполните [пробу планировщика](#чтение-в-процессе-планировщика). На собственном
одноразовом проекте после сверки остановите сервисы и удалите созданные
тома командой `docker compose down --volumes -t 30`. Затем удалите свою
временную копию YAML и снимите экспорты.

## Результаты на XE

| Проверка | Ожидание и факт на обоих проектах | Код |
|---|---|---|
| Compose и свежие тома | Три healthy, Oracle XE 21.3.0.0.0, PostgreSQL 17.5, oracle_fdw 2.7.0, Oracle Client 21.13.0.0.0. Оба mapping принадлежат etl_owner. Исходно 24 настройки, 6 активны, обе таблицы состояния и журнал пусты | 0 |
| Airflow | 2.9.3 LocalExecutor, Python 3.11.9, metadatabase и scheduler healthy, один живой SchedulerJob. Оба списка, DAG и ошибок импорта, пусты | 0 |
| Импорты | PostgresHook из apache-airflow-providers-postgres 5.11.2, psycopg2-binary 2.9.9, PyYAML 6.0.1, croniter 2.0.5, tzdata 2024.1. ZoneInfo открыл Europe/Moscow и UTC | 0 |
| Монтирования | Все шесть путей Airflow с RW=false. [Сверка SHA-256](../integration/lab.py) прошла до init наборов и после перезапуска. Каталог рабочих DAG пуст, тестовый файл в /opt/airflow/tests | 0 |
| Загрузчик | В базе выключены 12/12. В dev включены только in и out, оба с lab. У in график `*/15 * * * *` Europe/Moscow, у out `5 * * * *` UTC. В r91 у in `*/17 * * * *`. CLI на хосте и в контейнере дали 12 успешных, 10 отключённых | 0 |
| [Проба](../integration/airflow_probe.py) через exec | В метаданных БД и роль airflow. Через PostgresHook БД lab, session_user = current_user = точное имя runner из таблицы выше, read committed. Прямое чтение table_config, table_state, row_state, run_log, oracle_read.catalog_src и oracle_write.catalog_dst дало 42501 для каждого объекта | 0 |
| [access.py](../integration/access.py) | До и после дополнительного init доступны четыре сигнатуры. Лишних прав нет. Контрольные выдачи и перегрузка обнаружены и откачены | 0 |
| [replace.py](../integration/replace.py) | Обе цели, состояние, исходные ошибки и журнал проверены. Два повторных init сохранили результаты | 0 |

На втором проекте дополнительно выполнили
`docker compose run --rm --no-deps -T airflow python /opt/airflow/tests/airflow_probe.py`.
Код 0, тот же runner и шесть отказов. При чтении через BaseHook имя и пароль
совпали с окружением, для другого id LabBackend вернул None. Airflow предупреждал
о пустом ключе шифрования стенда. В БД метаданных на обоих проектах 0 записей
Connection с id lab и 0 строк XCom. В выводе `docker compose logs airflow`
поиск трёх значений тестовых паролей из окружения совпадений не нашёл.

### Регрессия и перезапуск

На обеих сериях stderr наборов пуст. В replace успешные запуски in 4–5
и out 6–7 дали по две вставки, одно удаление при первом вызове и два
при повторе. В `airflow tasks test --subdir /opt/airflow/tests/failure_dag.py`
обе задачи lab_rollback завершились ожидаемым отказом. В 9 для in_bad
сохранён positive_id, в 11 для out_bad — ORA-02290. В обеих записях error,
четыре нуля, прежние две строки и состояние сохранены. В 12 и 13 пустой
снимок удалил по две строки. После серии 6 строк table_state, 1 row_state,
8 run_log и прежние 24/6 настроек.

На первом проекте до исправления перезапуск оставил устаревший
`airflow-webserver.pid`. Gunicorn сообщил о занятом PID 51, при живом
SchedulerJob веб-сервер не был готов. Ожидание `up --wait` завершилось
с кодом 1 при остановке Airflow. В [скрипте запуска](../../docker/airflow.sh)
PID перенесён в `/dev/shm`. После этого перезапуск Airflow и повтор полного
цикла stop/up на первом проекте прошли. Второй проект с исправленной версией
прошёл и чистый старт, и полный stop/up. После каждого успешного полного
перезапуска проверки готовности, импорта, Hook и монтирований вернули 0.

Сравнение до stop и после up дало одинаковые SHA-256 в пределах проекта.
Хэшировали UTF-8 результата `lab.pg` с system_identifier из pg_control_system(),
затем row_to_json и xmin в table_config и table_state по id, row_state по id
и row_hash, run_log по run_id и last_value, is_called последовательности журнала.

- r91paxvihnibase — `d1cc3ca37145bd9cac4af34af5da63f04efe2966b3c19f29b69c374e1ff7d05d`.
- r91paxvihnirole — `731ba70e39fedf1f242ac2e714d55f572651b4a7460e59671d0553f9d16934e1`.

### Устаревшая копия

На первом проекте перед остановкой изменили ожидаемый каталог только
в процессе проверки, оставив контейнер с исходной копией. Пример из `docker/`

```bash
stale="$(mktemp -d)"
cp -R ../etl/config/. "$stale/"
sed -i 's|\*/15|*/19|' "$stale/envs/dev.yaml"
ETL_CONFIG_DIR="$stale" PYTHONPATH=../tests/integration python3 -c 'from lab import prepare; prepare(True)'
```

Ожидался отказ до init. Получен код 1 с указанием
`/opt/airflow/etl/config/envs/dev.yaml`. После возврата штатного пути
проверка прошла. Модульные тесты отдельно обнаружили изменения в lab.sh,
lab_secrets.py, загрузчике, базе, выбранном оверрайде и файле DAG,
несовпадение ETL_ENV и лишний Python-файл DAG.

### Чтение в процессе планировщика

Во втором проекте сверили SHA-256 `envs/r91.yaml` на хосте и при разборе
файлов планировщиком. Чтение окружения через psutil не дало результата
(пустое отображение процесса, код 1). Поэтому временно задали только
сервису Airflow через дополнительный Compose-файл `observe.yaml` отдельную
папку `AIRFLOW__CORE__DAGS_FOLDER=/opt/airflow/r91_check` с монтированием
для чтения. В ней был один Python-модуль без объектов DAG и задач.
При импорте он читал `load_config(os.environ["ETL_ENV"])`, имя входа
из `BaseHook.get_connection("lab").login` и сохранял открытые поля
и хэш в `/tmp/scheduler-read-r91.json` внутри контейнера. Для повтора
из `docker/` во втором проекте выполните блок целиком. Обработчик EXIT
возвращает штатную папку даже после ошибки. После восстановления удалите
созданный временный каталог с пробой.

```bash
(
    set -e
    tmp="$(mktemp -d)"
    mkdir "$tmp/import"
    echo "Временный каталог $tmp"
    cat >"$tmp/import/read_r91.py" <<'PY'
"""Airflow DAG file processor, no DAG objects or tasks."""
from airflow.hooks.base import BaseHook
from etl.scripts.config import load_config
from pathlib import Path
from hashlib import sha256
import os, json

env = os.environ["ETL_ENV"]
flows = load_config(env)
path = Path("/opt/airflow/etl/config/envs") / (env + ".yaml")
result = dict(env=env, login=BaseHook.get_connection("lab").login,
              digest=sha256(path.read_bytes()).hexdigest(),
              enabled={f.table.id: f.planning.schedule for f in flows if f.table.enabled})
Path("/tmp/scheduler-read-r91.json").write_text(json.dumps(result))
PY
    cat >"$tmp/observe.yaml" <<YAML
services:
  airflow:
    environment:
      AIRFLOW__CORE__DAGS_FOLDER: /opt/airflow/r91_check
    volumes:
      - $tmp/import:/opt/airflow/r91_check:ro
YAML
    trap 'docker compose up -d --no-build --wait --no-deps airflow' EXIT
    docker compose -f docker-compose.yml -f "$tmp/observe.yaml" up -d --no-build --wait --no-deps airflow
    docker compose exec -T airflow airflow jobs check --job-type SchedulerJob --local
    docker compose exec -T airflow python - <<'PY'
import json, time
from pathlib import Path
path = Path("/tmp/scheduler-read-r91.json")
for _ in range(46):
    if path.exists():
        break
    time.sleep(1)
print(json.loads(path.read_text()))
PY
)
```

В первом прогоне результат сопоставили через Python в контейнере.
После уточнения инструкции повторили блок выше и сверили cron и зоны
с загрузчиком на хосте. Оба прогона дали код 0 и ожидаемые значения.
Получены r91, `etl runner@r9:/#?`, `*/17 * * * *`
и `5 * * * *`. SHA-256 на обеих сторонах
`a6a17358cdb2ef1ef7d4578a37ff08c5411f07add35cb88f65afa8924ef58880`.
После возврата исходного Compose снова три healthy, ошибок импорта нет,
монтирования и снимок PostgreSQL совпали. Плановых запусков не было.

## Передача в Р9.2

На XE контур готов, CR-015 закрыт. Импортируйте `load_config` из
`etl.scripts.config`. Для смены комплекта используйте
[ETL_CONFIG_DIR и ETL_ENV](../../etl/README.md#подключение-airflow).
Для задач доступен `lab` от runner. CR-010 и изменения журнала остаются
в Р9.2. Полная приёмка на 19c открыта.

### SHA-256 проверенных файлов от корня

```text
eeacbf5fa8eafd51de7e486baa033e45207aeb17c3da66ca4740c4c642501297  docker/airflow.sh
08cc85203daf0267e15112b893b45525530d3ecb30a650300ed872bf73bd03ab  docker/docker-compose.yml
3fe9a42f3c3f63b130bb8d4ae0aaf17c0cfbaa587c531d2019383b0ff0778373  docker/lab_secrets.py
07bd51070b094055edd1c89fae0b7e1c27ff22976293cc88dde550fa65339993  etl/scripts/config.py
1d12d9f91940cf26211029fa7af4dc2f179db2cffe880c6a595ba5876aacb639  etl/config/integrations.base.yaml
72681d6f812564b75add65cd39c9845812b6bda4a6101bd2e916c966e990322b  etl/config/envs/dev.yaml
65585c00975d86cc007b6faf11933443b20287afdbbaeb48b6b8d23a378b4d6f  tests/integration/lab.py
4c1f65abc9355bd47715109353df34f96b687ed55a102a71882a03094426a46c  tests/integration/airflow_probe.py
96d51af10b3606fd8696ec24e33c7cae6ce56a43e2a2e3e4301384172a5127e5  tests/integration/failure_dag.py
a7f557054e0e9c261ab583332ae2877393447cc34aaee3e36a5d79e980998a39  tests/integration/access.py
9faa0f68876992e12ef91e98e20acb1d4b52c76ea8193c64b67180037cb920d1  tests/integration/replace.py
4923a7d4d7ebe5f0f9b103e8f4836d5af3dc1d61cdd4bb8b041feba5ffbab2fa  tests/unit/test_replace.py
```
