# Р8.7–Р8.8 · Приёмка конфигурации · 15 декабря 2026

## Р8.7 Демонстрационные потоки

База `dc5218885816db65ee5ba68c51b5d43be1bb9112`, версия Р8.7 — коммит,
добавивший этот протокол. По истории от `38d7822508b6fb13426a70a6f55c71b27e3169a8`
и содержимому модулей и тестов сверены [чтение и профили](r8-yaml.md)
fae81c4, 3e338ff, [сверка и применение](r8-config.md) e26fce4, b37119c,
[генератор](r8-ddl.md) c692314 и [валидатор](r8-check.md) 91324a0.
Все зависимости присутствуют. Результаты ниже получены заново.

На штатной конфигурации из `docker/` команда `docker compose config -q`
прошла. Локального Enterprise 19.3.0.0 нет. `docker compose pull oracle`
вернул 18, реестр ответил `unauthorized: authentication required`.
Прогон на 19c пропущен. Отдельный проект XE `r8oc4he1zdemo`
с новыми томами, порты Oracle/PG/Airflow 31687/35687/38687 на loopback.
Три healthy, Oracle 21.3.0.0.0, PostgreSQL 17.5, oracle_fdw 2.7.0,
Instant Client 21.13 Basic Lite, Airflow 2.9.3 LocalExecutor на Python 3.11.9.
Метаданные Airflow и scheduler healthy, один живой SchedulerJob.
Оба mapping принадлежат etl_owner. Изначально 24 конфигурации, 6 активны,
нет записей в журнале и обеих таблицах состояния.

Для повтора из корня с Python 3.11+, зависимостями requirements-db.txt
и IANA выберите новое имя проекта и свободные порты. После запуска
[проверьте готовность](../../etl/README.md#запуск). Все пароли стенда тестовые.

```bash
source .venv/bin/activate
python3 -m unittest discover -s tests/unit -v
cd docker
export COMPOSE_PROJECT_NAME=r8oc4he1zdemo ORA_PORT=31687 PG_PORT=35687 AF_PORT=38687
set -a
. ./xe.env.example
set +a
docker compose config -q
docker compose up -d --no-build --wait
docker compose ps
export PGHOST=127.0.0.1 PGPORT="$PG_PORT" PGDATABASE=lab PGUSER=postgres
export PGPASSWORD="$(docker compose exec -T postgres printenv POSTGRES_PASSWORD)"
python3 -u ../tests/integration/config_demo.py --xe
unset PGPASSWORD
```

На Python 3.11.9 без оптимизации **73/73**, пропусков нет.
[config_demo](../integration/config_demo.py) дважды вернул 0, stderr пуст.
Повтор после усиления проверок регистрации, исходных данных и последовательности
прошёл на тех же томах. Набор сверяет адрес libpq с Compose через
`pg_control_system()` и имя БД, монтирования — по SHA-256.
CLI запускает из `etl/scripts/` от отдельной административной роли,
в транзакции используется фактический владелец ядра.

| Команда после python3 | Ожидание и результат |
|---|---|
| `check.py --env dev --offline` | 0, успешны 12, отключены 10. [Модульный тест](../unit/test_demo.py) сверил обе зоны, cron, активность и lab |
| `apply_config.py --env dev --dry-run` | 0, 12 без изменений. До записи все 18 полей каждой записи совпали с init |
| `apply_config.py --env dev` | 0, те же 12 без UPDATE. Сохранены и 12 соседних записей вне YAML |
| `check.py --env dev` | 0, 12 успешны, включая двух соседей retention и отдельную цель generation |
| `check.py --env dev --id in_state` | 0, один отключённый поток прошёл сверку |
| `generate_ddl.py --env dev --id in_state` | 0, ровно CREATE TABLE app_schema.state_dst с id integer, label text, changed_at timestamp without time zone и PK(id). Существующую таблицу не меняли |
| `generate_ddl.py --env dev --id out` | Ожидаемый отказ 1 для pg2oracle, stdout пуст. Снимки каталога, данных, конфигурации с xmin, состояния, журнала и последовательности совпали до и после генератора |

У `in` пересечение id, label, у `out` список label, id. Для планирования
в dev включены эти два разных приёмника. У первого cron `*/15 * * * *`
и Europe/Moscow, у второго `5 * * * *` и UTC. Аварийные фикстуры в YAML
не вошли. Init не применяет файлы.

### Прямой вызов по сценарию 16

До регистрации администратор подготовил отдельную Oracle R87_SRC,
read mapping получил SELECT на неё. В PostgreSQL подготовлены
oracle_read.r87_src и app_schema.r87_dst. В повторе OID 17287 и 17290.
Идентификатора `r87_new` не было в конфигурации БД, состоянии, журнале
и исходном комплекте. В копии базы добавили одну запись. Вызвали
`check.py --offline`, `apply_config.py --dry-run`, `apply_config.py`,
`check.py`, каждый с `--env dev --config-dir "$copy" --id r87_new`.
Все четыре вернули 0. Вставлена одна конфигурация, старые строки с xmin
и исходные данные сохранились.

В отдельном подключении etl_runner при READ COMMITTED выполнен
`cur.execute("CALL etl.load(%s)", ("r87_new",))` с фиксацией.
Независимый psql подтвердил ожидаемую полную замену значения old у id=1
и вставку id=2. Итоговые строки (1, fern, 2026-01-02 00:00:00) и
(2, NULL, 2026-01-03 00:00:00). Запуск 1, в повторе 4, State-incremental,
oracle2pg, ok, **1/1/0/0** в порядке inserted/updated/deleted/new_versions.
last_run_id совпал с run_id, last_watermark равен 2026-01-03 00:00:00,
last_load_id NULL, updated_at заполнен, row_state пуст для этого id.

Для непустого состояния истории отдельно вызваны diff и generation
с временной активацией в своих транзакциях. В повторе номера 5 и 6,
оба last_load_id=1, две строки row_state и две строки поколения.
Повтор всех 13 записей не изменил ни одной. Замена источника на state_src
отклонена с кодом 1 и требованием нового id или миграции.
После каждого шага, включая повтор обоих init, равны снимки данных с
дублями, каталога, конфигурации с xmin, обеих таблиц состояния, журнала
и последовательности. SHA-256 SQL и модулей CLI не изменились.
После восстановления исходные данные и метаданные совпали, последовательность
прошла от 1 (is_called=false) до 3, затем до 6. Записи временной серии
удалены. Проверена часть 16 по ФТ-39. Для завершения нужен запуск нового DAG в Р9.

Отдельно на этом проекте после второго прохода внутри `prepared()` вызвали
`fill_history()` и принудительно выбросили ValueError. После выхода из
контекста `saved()` совпал с исходным снимком за исключением номеров
7 и 8. В каталогах PostgreSQL и Oracle временных таблиц нет, advisory locks
ядра отсутствуют. Проект и его тестовые тома удалены.

## Р8.8 Регрессия

Проверяемая версия SQL, CLI, демонстрационных файлов и тестов Р1–Р8.7 —
`a34d554dc89128663c160ed47697fe49d6fc2c0d`. Проверка обновления
[config_upgrade.py](../integration/config_upgrade.py) добавлена вместе с этим
разделом. [Р7.5](stage7.md) задаёт порядок запуска. Результаты старой
серии в новый журнал не переносились.

### Условия и команды

На хосте Python 3.10.12. В активной .venv Python 3.11.9, оптимизация 0,
IANA Europe/Moscow, tzdata 2026.6, PyYAML 6.0.5, croniter 6.2.4,
psycopg2-binary 2.9.13 и pglast 7.25. Из корня выполнены
`python3 -m pip check`, `python3 -m py_compile etl/scripts/*.py tests/integration/config*.py`
и `python3 -m unittest discover -s tests/unit -v`, коды 0, 73/73 без пропусков.
[Установка зависимостей](../../etl/README.md#конфигурация-yaml).

Docker Engine 20.10.23, Compose 2.15.1. Готовые образы того же состава,
что в Р8.7. XE 21-slim-faststart c3406edbfaa1, PostgreSQL 17.5
154632991d90, Airflow 2.9.3-python3.11 ee1b31e2b8a3. Сборка образов
с нуля и Podman не проверены. В окружении нет podman и podman-compose.
В каждом проекте проверяли свободные порты localhost, отсутствие прежних
томов, затем `docker compose config -q`, `docker compose up -d --no-build --wait`
и [готовность по Р7](stage7.md#запуск-регрессии), включая версии,
`/health`, SchedulerJob и SHA-256 монтирований. Для проверки 19c после
получения доступа используйте [штатные параметры](../../etl/README.md#запуск)
на новых томах, удалите загрузку xe.env.example и задайте `flags=()`.

Из корня в Bash с активным окружением, в отдельной оболочке для каждого
проекта. В примере имена и порты чистой серии. При воспроизведении замените
на свободные. Каталог с выводом вне репозитория. Скрипты перезаписывают
тестовые данные. Других писателей быть не должно.

```bash
set -eo pipefail
export ROOT="$PWD" TMPDIR="$(mktemp -d)"
export COMPOSE_PROJECT_NAME=r8oc4he1zclean ORA_PORT=31688 PG_PORT=35688 AF_PORT=38688
cd docker
set -a
. ./xe.env.example
set +a
flags=(--xe)
run_suites() {
    local suite base code
    for suite in "$@"; do
        base="$TMPDIR/$suite"
        while test -f "$base.out"; do base="$base.retry"; done
        code=0
        python3 -u "../tests/integration/$suite.py" "${flags[@]}" >"$base.out" 2>"$base.err" || code=$?
        echo "$code" >"$base.rc"
        echo "$suite $code"
        if (( code != 0 )); then return "$code"; fi
    done
}
docker compose config -q
docker compose up -d --no-build --wait
docker compose ps
run_suites servers fixtures relations integrity transactions keys concurrency \
    full_oracle replace events incremental full_pg delta dispatch access \
    history_fixtures history_core history_diff history_generation history_transactions \
    retention_fixtures retention_batch retention_calendar retention retention_transactions
```

### Чистый стенд

На r8oc4he1zclean все три сервиса healthy. Исходно 24 конфигурации,
6 активны, 0 строк в table_state, row_state и run_log. Серверы demo_read
и demo_write с mapping etl_owner. В таблицах ниже четыре счётчика всегда
даны в порядке inserted/updated/deleted/new_versions. Код выхода относится
к набору целиком. Ожидаемые отказы внутри наборов проверялись отдельно.

| Набор | Код | Наблюдение |
|---|---|---|
| servers | 0 | Выдачи, порядок колонок, PK и UNIQUE Oracle совпали с FDW. Неверные привязки отклонены |
| fixtures | 0 | 11 вариантов источника, физический и логический ключи, по 18 наборов на заполненном и пустом повторном init |
| relations | 0 | Отклонены недопустимые отношения, проверено ожидание DDL, run_id 2 |
| integrity | 0 | Отказы RLS, правил, триггеров и пустой строки. Чтение во время паузы подтверждено в 14 |
| transactions | 0 | Общий приёмник 15–16, откат 17, отказ второго CALL, проверка нового снимка 20–21 |
| keys | 0 | Проекции, PK/UNIQUE с INCLUDE, отказ при неверном ключе, повторная проверка под блокировкой |
| concurrency | 0 | 32 пары на двух приёмниках. COMMIT и ROLLBACK, обновление во время ожидания и контроль четырёх счётчиков |
| full_oracle | 0 | 101 логически 1/1/0/0, аудит Oracle 1 DELETE и 2 INSERT. При повторе 102 нет DML. Сохранена outside |
| replace | 0 | 123–126 снимки и повтор, 128 и 130 ожидаемые ошибки тестовых задач, 131–132 обе цели пусты |
| events | 0 | 133–138 по 9 вставок, 28 строк с исходной. После новых событий 29, в 153–154 дельта пуста |
| incremental | 0 | 155–198. Первая граница, дедупликация, лаг, повторы и ошибка после записи в обе стороны |
| full_pg | 0 | 199–202 вставка и обновление, повторы, смена значения. Отказы чтения и ограничения 210 и 217 |
| delta | 0 | Сравнены границы, чтения и откаты, включая CHECK и ORA-02290. Отвергнуты неверная метка и отрицательный лаг |
| dispatch | 0 | Десять сочетаний, именованные и позиционные оверрайды, 33 отказа до running, 274–276 проверили все счётчики |
| access | 0 | Сигнатуры и права до и после init. Контроль обнаружил лишнюю перегрузку, EXECUTE для PUBLIC и доступ прикладной роли к серверу |
| history_fixtures | 0 | Отключённые записи, дубли NULL и хэша, два CHECK, init при пустых и заполненных целях |
| history_core | 0 | Служебные поля, отдельная цель generation, повторная проверка после ожидания, пустое поколение 288 |
| history_diff | 0 | Семь снимков 290–296. Отказы 304, 307 и 309 сохранили последнее успешное состояние |
| history_generation | 0 | Пять снимков 322–326, семь строк, после пустого видны две предыдущие |
| history_transactions | 0 | Контроль ошибок после вставок и состояния, ожиданий на общей цели и откатов, 343–398 |
| retention_fixtures | 0 | Общий OID 16596, права SELECT/INSERT/UPDATE/DELETE, ShareRowExclusiveLock, исходные настройки восстановлены |
| retention_batch | 0 | Прямые вызовы runner. Неверные оси, границы, права, RLS, триггеры и FK с побочными эффектами отклонены |
| retention_calendar | 0 | Месяц и год по Москве, включая +04 в 2012 году, три типа, отказ при смене правила и успешный свежий вызов |
| retention | 0 | Сценарий 12, оба профиля, три типа и три режима. Подтверждены последняя нулевая порция и отказ при явном BEGIN |
| retention_transactions | 0 | Оба порядка захвата, разные XID, сбой FK, смена правил, DDL и сохранение watermark |

**25/25 кодов 0**, все файлы stderr наборов пусты. Отдельные трассы
auto_explain сохранены в TMPDIR. Повторов упавших наборов не было.
### Откаты и восстановленные фикстуры

Номера ниже локальны для чистого проекта. Наборы сверяли результат внутри
транзакции перед откатом или до очистки, затем сравнивали сохранённые
наборы. Не все эти попытки должны быть в CSV.

- [Чтение при замене](../integration/integrity.py). В 14 триггер остановил
  вставку после DELETE, тест дождался блокировки с ключом 972. Обычный
  SELECT из другого сеанса вернул (80, old), (81, NULL) до снятия паузы
  и (11, birch), (12, NULL) после COMMIT. 2/0/2/0.
- [Транзакции](../integration/transactions.py). Внутри 17 до отката
  State-replace pg2oracle получил ok 0/0/1/0. Второй вызов отклонён
  с 25001, вызывающая сторона сохранила 19 error с четырьмя нулями.
  В [проверках key](../integration/keys.py) 31, 33 и 35 перед откатом
  получили 2/0/1/0 при допустимых значениях опции.
- [Конкуренция](../integration/concurrency.py). Для OID 16589 сессии
  4209 и 4201, для 16512 сессии 7507 и 7499. После COMMIT 37 и 69
  ожидавшие 38 и 70 получили по 1/1/0/0 и увидели C с меткой
  10:06:00.123456. После ROLLBACK 41 и 73 в 42 и 74 получилось
  2/0/0/0. Первые пытались вставить и обновить по одной строке.
- [Замена](../integration/replace.py). Для 128 и 130 штатно упали
  задачи тестового DAG lab_rollback после DELETE. Прежние наборы
  (80, old), (81, NULL) и (90, old), (91, NULL) и оба состояния
  с last_run_id −1 и поколениями 7 и 8 сохранились. В сообщениях
  positive_id и ORA-02290. Это отдельные записи после отката.
- [Инкремент](../integration/incremental.py). В 155 перед откатом
  получены пять строк и 5/0/0/0. Один Foreign Scan в трассе,
  [план](stage8-plan.json) ниже. В 164–165 при пустой дельте метка
  осталась 10:05. Ошибки после UPDATE и INSERT в 196 и 198 оставили
  10:12, поколение 35 и last_run_id 174 и 176.
- [Диспетчер](../integration/dispatch.py). В откатываемых пробах
  274–276 переданы 11/22/33/44, кандидат продвинул метку только
  в третьей. В 277 ручной unknown для out сохранил pg2oracle
  и четыре NULL внутри транзакции. Обрыва связи при COMMIT не было.
- [History-diff](../integration/history_diff.py). В 290–296 значения
  inserted и new_versions совпали, по очереди 1, 0, 1, 1, 0, 1, 0.
  Updated и deleted всегда 0. Версии A в поколениях 1, 4 и 6,
  B в 3. Границы row_state A 1–7 и B 3–3. При ошибке чтения 304
  сохранился last_run_id 302, при ошибках записи 307 и 309 остался 305.
- [History-generation](../integration/history_generation.py). В 322–326
  последовательно 2, 2, 2, 0 и 1 вставка, остальные счётчики 0.
  Снимки AB, AC, AC, пустой, D. После четвёртого view по max(load_id)
  показывало AC из третьего, после пятого только D. В первой паре AB
  обе метки loaded_at равны 15:50:58.045748 UTC.
- [Транзакции истории](../integration/history_transactions.py).
  В 352 и 378 до искусственной ошибки записаны по две строки. В 355
  и 358 ошибка возникла после изменения row_state и table_state.
  После откатов блокировки свободны. В 372 ошибка источника, в 373
  зафиксированы error и 0/0/0/0 при сохранении поколения 3 и ссылки
  на 371. На OID 16624 после отката 390 следующее поколение 13
  записано в 391. Набор восстановил журнал.
- [Очистка](../integration/retention.py). У in_retention для changed_at,
  rolling, 30 дней, PID 34106, порог 2026-11-15 15:56:27.111064 UTC.
  Из девяти строк при лимите 2 удалены 2, 2, 1, 0, остались ключи
  (2,1)–(2,4), включая равенство. Метка 2025-01-01 сохранилась.
  [Параллельная загрузка и очистка](../integration/retention_transactions.py)
  на OID 16596 дала для rolling порог 2026-11-15 15:59:14.257483 UTC
  и XID 4656, 4661, 4664 трёх непустых порций. PID 40233 и 40241
  по очереди ждали один ключ. Для месяца XID 4688, 4692, 4695,
  для года 4713, 4720, 4722. Везде 2/2/1/0 **строк по порциям**.
  Ошибка FK 23503 не отменила предыдущий коммит. Изменённое правило
  отклонено с P0001. В 407–408 incremental вставил по одной строке,
  метка прошла от 2001-01-01 до 2001-01-02. В 409–410 full вставил
  одну и две строки, метка NULL. Сама очистка не получает run_id.

### Журнал и повторный init

После восстановления фикстур вызваны `capture("clean-before")`, оба
init, `access.check_contract()` и `compare` из
[проверки обновления](../integration/config_upgrade.py).
Контрольная сумма до и после
`e480e380ebda9634711666bf02dd428ee02ace3002d7f427ef08a5c7f3963cd0`.
Сохранились 24 конфигурации, 6 активных, 14 строк table_state, одна
row_state, 129 записей run_log. Номер последовательности 410, is_called=true.
Активных advisory locks ядра нет.

[Обезличенный журнал](stage8-runs.csv) содержит только вымышленные
потоки основной серии. Проверка CSV подтвердила уникальные возрастающие
номера, заполненные id, направление, профиль, четыре неотрицательных
счётчика и started_at ≤ finished_at. 106 ok, 23 ожидаемых error с нулевыми
счётчиками и сообщением. В CSV оставлена первая строка ошибки.
Номера с разрывами из-за откатов и восстановления фикстур. Команда для
повтора из `docker/` в окружении чистого проекта после регрессии

```bash
PYTHONPATH=../tests/integration python3 - <<'PY'
from config_upgrade import capture, compare
from lab import pg, initialize
from access import check_contract
import os
from pathlib import Path
before = capture("clean-before")
initialize(os.environ["LAB_SETUP"])
check_contract()
compare(before, "clean-after")
csv = pg("""COPY (SELECT run_id,id,profile,direction,started_at,finished_at,status,
     inserted,updated,deleted,new_versions,split_part(error,chr(10),1) AS message
     FROM etl.run_log ORDER BY run_id) TO STDOUT WITH CSV HEADER;""")
(Path(os.environ["TMPDIR"]) / "stage8-runs.csv").write_text(csv + "\n", encoding="utf-8")
PY
```

### Р8 с нестандартными именами

Первый запуск r8oc4he1zconfig остановился до создания контейнеров с
кодом 1. Docker не нашёл свободную подсеть в стандартном пуле. После
выгрузки и проверки журнала удалили завершённый одноразовый проект
r8oc4he1zclean с его сетью и томами. Повтор создания сети прошёл.

Из новой оболочки в `docker/` повторите настройку XE и определение
`run_suites` выше с новым TMPDIR. До запуска задайте имена и порты.

```bash
export COMPOSE_PROJECT_NAME=r8oc4he1zconfig ORA_PORT=31689 PG_PORT=35689 AF_PORT=38689
export APP_SCHEMA=lab88 READ_SCHEMA=src88 WRITE_SCHEMA=dst88 FILTER_SCHEMA=flt88
export READ_SERVER=read88 WRITE_SERVER=write88
export LAB_OWNER=DEMO88 LAB_READER=READER88 LAB_WRITER=WRITER88
export PG_ADMIN=admin88 ETL_RUNNER=run88 ETL_OWNER=core88 APP_OWNER=app88
export AF_USER=flow88 WEB_USER=web88
docker compose config -q
docker compose up -d --no-build --wait
docker compose ps
export PGHOST=127.0.0.1 PGPORT="$PG_PORT" PGDATABASE=lab PGUSER="$PG_ADMIN"
export PGPASSWORD="$(docker compose exec -T postgres printenv POSTGRES_PASSWORD)"
run_suites servers keys access config_objects config_apply config_ddl config_check config_demo
unset PGPASSWORD
```

Запуск прошёл на штатных версиях XE, PostgreSQL, FDW и Airflow,
три healthy. Владелец core88, оба mapping на read88 и write88.
Все восемь stderr пусты. Номера относятся только к r8oc4he1zconfig.

| Набор | Код | Наблюдение |
|---|---|---|
| [servers](../integration/servers.py) | 0 | В Oracle 6 источников с SELECT, 4 цели с DELETE/INSERT/SELECT. Столбцы и ключи сверены с каталогом |
| [keys](../integration/keys.py) | 0 | Отказ при неверных ключах, явный порядок и пересечение, проверка после ожидания |
| [access](../integration/access.py) | 0 | Сигнатуры и права до и после init, обнаружены специально выданные лишние права |
| [config_objects](../integration/config_objects.py) | 0 | 12 строк, 10 комбинаций, новый id, 14 отдельных отказов. READ ONLY, последовательность 15 |
| [config_apply](../integration/config_apply.py) | 0 | Отказ runner, откат набора P8401, осиротевшие состояния, смена OID, общая цель, конкурентные команды и первая загрузка на OID 17639. Номера 16–17 израсходованы, фикстуры восстановлены |
| [config_ddl](../integration/config_ddl.py) | 0 | 6 профилей × 2 проекции × 2 повтора, 28 отказов с пустым stdout. Отдельно владелец проверил 12 CREATE TABLE с откатом. Каталог и данные после CLI и номер 17 не изменились |
| [config_check](../integration/config_check.py) | 0 | 14 корректных потоков, 9 ошибочных записей в отрицательной пробе. Оба отказа Д4. Номер 17 сохранён при проверке, трассировки 18 и 19 откатились |
| [config_demo](../integration/config_demo.py) | 0 | Временный dev для четырёх схем, 12 совпадений с init. От run88 запуск 20 дал 1/1/0/0, запуски истории 21–22 с last_load_id=1 у обоих. После восстановления последовательность 22 |

### Два условия в Oracle

[Foreign Scan 155](stage8-plan.json) получен из вывода
`incremental.py` чистой серии. В одном Oracle query одновременно
присутствуют ID > 50 и CHANGED_AT строго после 02:46:35.123456.
В отдельном опыте 18 на нестандартном стенде сравнили EXPLAIN из
валидатора с реальным SELECT ядра в auto_explain. При явном списке
label, id ядро дополнительно прочитало метку с псевдонимом. Оба текста
SELECT и обе строки Oracle query совпали. Фактический SQL удалённого
сканирования в 18, с переносами для чтения

```sql
SELECT /*3a7ba035fa473916*/ r2."ID", r2."LABEL", r2."CHANGED_AT"
FROM "DEMO88"."STATE_SRC" r2
WHERE (r2."ID" > 50) AND ((r2."ID" = 9996) OR (r2."ID" > 9996))
  AND (r2."CHANGED_AT" > (CAST ('2025-01-01 02:46:35.123456 AD' AS TIMESTAMP)))
```

В 19 History-diff прочитал всю строку с тем же бизнес-фильтром
без дельты. В обеих трассах по одному сканированию и пять строк.
Для отрицательных проб `missing_predicates` поочерёдно переносит
одно из условий реального плана в локальный Filter, сохраняя сверку
с БД. Оба раза `check.main` вернул 1 с адресной диагностикой
«watermark» и «статический фильтр view» соответственно. Дополнительно
реальное представление r86_local отклонено из-за локальной фильтрации.
[Модульные мутации](../unit/test_check.py) проверяют также значения,
операторы, источник, микросекунды и разделение условий между сканированиями.

## Обновление с Р7

Четвёртый проект r8oc4he1zupgrade, штатные имена, новые тома.
Использован архив 38d7822, в него скопирован только тест Р8.8.
При переходе проекта на Р8 сохраняйте оба тома. В новой оболочке
из корня с активной .venv выполните команды по порядку. В обеих
фазах перед тестом проверьте готовность как в чистой серии.

```bash
set -eo pipefail
export ROOT="$PWD" TMPDIR="$(mktemp -d)"
mkdir "$TMPDIR/r7"
git archive 38d7822 | tar -x -C "$TMPDIR/r7"
cp tests/integration/config_upgrade.py "$TMPDIR/r7/tests/integration/"
export COMPOSE_PROJECT_NAME=r8oc4he1zupgrade ORA_PORT=31690 PG_PORT=35690 AF_PORT=38690
cd "$TMPDIR/r7/docker"
set -a
. ./xe.env.example
set +a
flags=(--xe)
volumes() {
    docker inspect --format '{{range .Mounts}}{{if eq .Type "volume"}}{{.Name}} {{.Destination}}{{end}}{{end}}' \
        "$(docker compose ps -q oracle)" "$(docker compose ps -q postgres)"
}
docker compose config -q
docker compose up -d --no-build --wait
volumes > "$TMPDIR/volumes7"
python3 -u ../tests/integration/config_upgrade.py "${flags[@]}" --seed "$TMPDIR/r7.json"
docker compose down
cd "$ROOT/docker"
docker compose config -q
docker compose up -d --no-build --wait
volumes > "$TMPDIR/volumes8"
diff "$TMPDIR/volumes7" "$TMPDIR/volumes8"
export PGHOST=127.0.0.1 PGPORT="$PG_PORT" PGDATABASE=lab PGUSER=postgres
export PGPASSWORD="$(docker compose exec -T postgres printenv POSTGRES_PASSWORD)"
python3 -u ../tests/integration/config_upgrade.py "${flags[@]}" --upgrade "$TMPDIR/r7.json"
unset PGPASSWORD
```

[config_upgrade](../integration/config_upgrade.py) использует
[снимок полных наборов](../integration/fixtures.py) с сортировкой
и учётом повторов. Пятнадцать локальных таблиц и представлений,
шесть источников, четыре приёмника через FDW и четыре таблицы §7.
Дополнительно сверяются идентификаторы обеих БД, последовательность,
xmin конфигурации и отдельный снимок каталога. В него входят OID,
владельцы, ACL, колонки, ограничения, индексы, представления, параметры
foreign tables и четыре публичные сигнатуры. Данные Oracle читаются
с mapping владельца. Проверки фактических прав и каталога Oracle
запускаются отдельно от сверки YAML.

Обе фазы завершились с кодом 0 и пустым stderr. Сервисы на обеих версиях
healthy. В обеих фазах `r8oc4he1zupgrade_ora-data` смонтирован в
`/opt/oracle/oradata`, `r8oc4he1zupgrade_pg-data` в `/var/lib/postgresql/data`.
На Р7 до записи 24/6 конфигураций и активных, журнал и состояния пусты.
Четыре отдельных CALL от runner дали ожидаемый результат.

| run_id | Поток | Результат Р7 |
|---|---|---|
| 1 | in_retention | ok 3/0/0/0, метка дельты |
| 2 | out_case | ok 3/0/0/0, метка дельты, поток вне YAML |
| 3 | in_history_diff | ok 2/0/0/2, первое поколение и два хэша |
| 4 | in_history_generation | ok 2/0/0/0, первое поколение |

После подготовки 24 конфигурации, 7 включены. При смене монтирований
сохранились 4 строки журнала, 4 состояния и 2 хэша. До init Р8 функции
retention_column ещё нет. После init появились она и перегрузка
validate_relations с массивом заменяемых id. Монтирования проверены
по SHA-256 до повторной установки. Сигнатуры и права прошли сверку.

| Сравнение снимков | SHA-256 |
|---|---|
| Р7, смена монтирований, init Р8, вывод DDL, dry-run | `0627835e0caed7cd37a9c651d54c49205e48a6cb35775bb05e72683d3ee56503` |
| Применение, повтор с полной проверкой, ещё один init | `375c3e8b6ace5fbfbb995c92f4e983dd3585c26f0aab748b4e4b2ce0eb6c7099` |
| Каталог во всех точках | `dcfe3e5b3f8f4c7a8e5c12b09097901f17bd4a3a30f9077e08ce82d9fb43f020` |

Ожидалось одно изменение. Предпросмотр и запись показали исключительно
safety_lag у in_retention с 9 до 5 минут. Только у этой строки новый
xmin. Остальные 23 записи, в том числе включённый out_case с лагом
9 минут, сохранились полностью. Данные, watermark, поколения, обе
таблицы состояния, журнал и последовательность 4 совпали. Второй
запуск пропустил 12 записей. Полная сверка 12/12, 10 отключены.
Сравнение каталога показало сохранность определений и OID прикладных
таблиц. Генератор только печатал SQL.

В дополнительной пробе зафиксировали каталог и при INSERT нового
выключенного потока `r88_insert`. Временный YAML и запись удалены.
После исключения только этой строки и её xmin все части снимка совпали,
в том числе каталог с тем же SHA-256. После очистки вернулся полный
снимок с префиксом 375c3e8b, advisory locks ядра отсутствовали.
После ревью добавлена проверка адресата до записи. С PGDATABASE=postgres
проба вернула код 1 из-за несовпадения БД. С PGDATABASE=lab повтор прошёл,
исходный снимок и каталог сохранились. Для повтора заново установите
переменную PGPASSWORD из команды выше или используйте защищённый PGPASSFILE.

```bash
PYTHONPATH=../tests/integration python3 -u - <<'PY'
from pathlib import Path
from contextlib import closing
import psycopg2
from tempfile import TemporaryDirectory
from config_objects import write_yaml
from config_apply import cli
from config_upgrade import capture,compare
from lab import pg
before = capture("before insert")
with closing(psycopg2.connect("")) as conn, conn.cursor() as cur:
    cur.execute("SELECT system_identifier, current_database() FROM pg_control_system()")
    if "|".join(map(str, cur.fetchone())) != before["postgres"]:
        raise SystemExit("libpq и Compose указывают на разные БД")
assert "r88_insert" not in before["config"]
with TemporaryDirectory() as tmp:
    write_yaml(Path(tmp), [dict(id="r88_insert", source="oracle_filt.active_state",
        target="app_schema.state_dst", profile="State-incremental", key_cols=["id"],
        watermark_col="changed_at", enabled=False, schedule="0 * * * *",timezone="UTC")])
    try:
        assert "r88_insert — новый" in cli(tmp)
        after = capture("inserted")
        assert after["config"].pop("r88_insert")["enabled"] is False
        after["xmin"].pop("r88_insert")
        assert before == after
    finally:
        pg("DELETE FROM etl.table_config WHERE id='r88_insert';")
compare(before,"restored")
assert not pg("SELECT 1 FROM pg_locks WHERE classid=4543564 AND locktype='advisory';")
PY
unset PGPASSWORD
```

## Матрица §12

[Условия приёмки](../../specs/ЯДРО-ETL-ТЗ.md#12-сценарии-приёмки).
В таблице номера запусков чистого стенда XE, кроме отдельно указанного
опыта Р8.7. «Блок» означает отсутствие доступа к образу Oracle 19c.
Проверка расписаний в файлах не подтверждает запуск DAG.

| № | Ожидание | Наблюдение XE | XE | 19c |
|---|---|---|---|---|
| 01 | Дельта, повтор, отсутствие строки в источнике | 158 дал 1/1/0/0, в 160 и 164 нули, прежняя строка осталась | Пройден | Блок |
| 02 | Очистка пустым снимком | 131 дал 0/0/2/0, цель пуста | Пройден | Блок |
| 03 | Ошибка после DELETE через Airflow | 128 error 0/0/0/0, positive_id, данные и состояние прежние | Пройден | Блок |
| 04 | Выбор свежей версии | 158, у (3,1) одна B с меткой 10:05 вместо A с 10:00 | Пройден | Блок |
| 05 | Поздняя запись в окне | 166 дал 1/0/0/0, метка осталась 10:05 | Пройден | Блок |
| 06 | Первый запуск от эпохи | 156 дал 1/0/0/0, только +1 мкс | Пройден | Блок |
| 07 | Полный upsert без удаления отсутствующих | 199 дал 1/1/0/0, 200–201 нули, outside сохранилась | Пройден | Блок |
| 08 | Исчезновение и возврат | 290–296, четыре версии, B последний раз в 3 | Пройден | Блок |
| 09 | Полные поколения и view | 322–326, семь строк, видны AC после 325 и D после 326 | Пройден | Блок |
| 10 | Повтор добавляет события | 133, 135, 137 по 9/0/0/0, с начальной строкой 28 | Пройден | Блок |
| 11 | Доступность SELECT при замене | 14, во время паузы старые 80 и 81, после COMMIT новые 11 и 12 | Пройден | Блок |
| 12 | Удаление строго до фиксированного порога | OID 16596, порции 2, 2, 1, 0. Равенство и watermark сохранены | Пройден | Блок |
| 13 | Разные id на общем OID | 37 и 38 по 1/1/0/0, вторая сессия увидела C после ожидания | Пройден | Блок |
| 14 | Фильтр и watermark вместе | 155, [план Foreign Scan](stage8-plan.json) с обоими предикатами | Пройден | Блок |
| 15 | Два плановых DAG, зоны и ручной conf | Есть две настройки dev. DAG factory и запуски по расписанию впереди | Отложен до Р9 | Блок, Р9 |
| 16 | Новый поток только из YAML | [Р8.7](#прямой-вызов-по-сценарию-16), запуск 4 дал 1/1/0/0. Через DAG не запускался | Частично, Р9 | Блок, Р9 |
| 17 | Upsert и повтор в Oracle | 101 и 159 по 1/1/0/0, физически 1 DELETE и 2 INSERT. 102 и 161 без DML | Пройден | Блок |
| 18 | Дедупликация для Oracle | 159, для (3,1) одна B, для (3,2) одна A | Пройден | Блок |
| 19 | События с дублями в Oracle | 134, 136, 138 по 9/0/0/0, с исходной строкой 28 | Пройден | Блок |
| 20 | Полная замена Oracle | 125 дал 2/0/1/0, 126 дал 2/0/2/0, (21, pine) и (22, NULL). 132 дал 0/0/2/0 | Пройден | Блок |
| 21 | Начальная граница и лаг | 157 и 167 по 1/0/0/0, доставлены записи на 1 мкс позже каждой границы | Пройден | Блок |
| 22 | Сериализация через общую foreign table | OID 16512, 69 и 70 по 1/1/0/0. После отката 73 в 74 две вставки | Пройден | Блок |
| 23 | Откат в Oracle после DELETE | 130 error 0/0/0/0 с ORA-02290, старый набор прочитан через SQL*Plus | Пройден | Блок |

## Аудит Д1–Д9

| Пункт | Проверяемое доказательство и граница |
|---|---|
| Д1 | [Полный upsert в Oracle](../integration/full_oracle.py) в 101 сохранил outside. [В PostgreSQL](../integration/full_pg.py) и в Oracle отказы чтения 210 и 113 не затронули состояние и строки |
| Д2 | [Трассировка](../integration/load_trace.py) и [дельта](../integration/delta.py) проверяют число чтений. По одному сканированию для снимка и дельты в проверенных путях. [Метка при пустом результате и откате](#откаты-и-восстановленные-фикстуры) |
| Д3 | [Ключи](../integration/keys.py), [готовые объекты](../integration/config_objects.py) и [DDL](../integration/config_ddl.py) проверили обе проекции, составной ключ и INCLUDE, отказ при несовпадении, порядок PK, исключение служебных полей, обязательные load_id bigint и loaded_at timestamptz для историй, row_hash text для diff |
| Д4 | [План и отрицательные пробы](#два-условия-в-oracle). Оба условия дошли в одно сканирование. Отсутствие каждого обнаружено отдельно |
| Д5 | [Порция](../integration/retention_batch.py), [конкуренция](../integration/retention_transactions.py) и [наблюдения XID](#откаты-и-восстановленные-фикстуры). Проверены порядок захвата, отдельные коммиты, сохранность состояния при ошибке и отказ прямого вызова с неверными настройками |
| Д6 | [Слияние](../unit/test_config.py), [матрица профилей и cron/IANA](../unit/test_profiles.py), [dev](../unit/test_demo.py), [диспетчер](../integration/dispatch.py) и [журнал](stage8-runs.csv). Неизвестный и отключённый id отвергнуты при загрузке. [После отката](../integration/transactions.py) исходная ошибка передана вызывающей стороне. Рабочие DAG и CR-010 остаются открыты |
| Д7 | [Отдельная сверка с Oracle](../integration/servers.py) проверила все позиции и флаги key, в том числе обе части PK batch_no и record_no и UNIQUE region_id, id. Локальный [валидатор](../integration/config_check.py) проверяет FDW и колонки. [Реальная запись](../integration/incremental.py) сверена с аудитом, включая переходы NULL. Для построчного DELETE+INSERT нет гарантии общей фиксации двух БД. Проверена ручная запись unknown, инъекция сбоя и отсутствие автоповтора остаются в Р9 |
| Д8 | [Прямая загрузка](#прямой-вызов-по-сценарию-16) без изменений SQL или CLI. [Обновление](#обновление-с-р7) сохранило все 18 полей и DEFAULT, API и состояние. [Общий диспетчер](../../etl/sql/02_load_oracle2pg.sql) использует CASE, begin_load и finish_load. Новый профиль потребует своей ветки, расширения матрицы и валидации, существующие обработчики раздельны |
| Д9 | [Версии](#условия-и-команды), [контракт доступа](../integration/access.py), [отказы runner](../integration/replace.py) и [выдачи в Oracle](../integration/servers.py). У runner четыре разрешённых вызова и нет прямого доступа к данным и FDW. Лишних прав PUBLIC не найдено. Восстановление произвольных выдач CR-017 этой проверкой не гарантируется |

От 38d7822 в SQL менялись только 02 и 04. При просмотре изменений
сверены префиксы p_ и v_, русские комментарии, сообщения с контекстом.
Новых динамических команд в этом diff нет. При сборке запросов в ядре
используются format, %I для имён, %L для литералов и USING для значений.
Публичные сигнатуры load и retention остались прежними. Три разрешённые
операции SECURITY DEFINER, процедура retention — SECURITY INVOKER.
В этой ветке нет изменений SQL, init, ТЗ и кода CLI.
[Открытые вопросы CR-010 и CR-017](../../docs/technical-debt.md)
учитывайте при обработке ошибок и проверке прав.

## Итог

**XE 21/23, Oracle 19c 0/23.** На XE конфигурация и утилиты готовы
к Р9. Плановые запуски, ручной conf, ночная очистка и обработка
неопределённого исхода фиксации рабочими DAG не проверялись.
Сценарий 15 и часть 16 с DAG остаются в Р9. Полная приёмка §13
открыта до выполнения всех условий на 19c.

## Контрольные суммы

SHA-256 исполняемых артефактов и доказательств из корня.
Снимки БД выше относятся к конкретным томам, при повторе их номера,
время и контрольные суммы изменятся.

```text
3e6f41bdf904eaa86d82deb65cf5c96bee530e198e119a90d07c26d200c6c205  docker/docker-compose.yml
f902d578ccde4561becbf4c35789025db3c0e07af08104ad99377928d33b7681  docker/oracle/init/01_lab.sh
30c387da9b2330d5ab8bda3f3f5003356549fe3e855654b1d9707fd7b4b2afc4  docker/postgres/init/01_lab.sh
3fbc6e11cc36c7a4bb9d20b0960f5a56a520a0a6940ae393c1eb2fcd0b53ad9d  docker/oracle/init/lab.sql.in
118e6a5fcf4c0fb42ab0a4d3579a23b5ded0ef5f626af1eb35164fad68303ad9  docker/postgres/init/sql/lab.sql
2c01c50b481f077a39d1deb4e74fdc2d41dd37a81aafa5824b546ee98edb9185  etl/sql/01_schema.sql
616fdb8773ceb94dda2cf765e0ca2c2400f7c1c384351afa035bf64c5e5ea0a3  etl/sql/02_load_oracle2pg.sql
c6870f4ab4747b6763fdcd13abe438baec1cbfb1e8831bf8afcc14b2d49fc90e  etl/sql/03_load_pg2oracle.sql
9eca3cba376b93688af1be1d3d3ff1b24ee3a9491a49e014034349e36cace369  etl/sql/04_retention.sql
495b811d07d250626750347093ac3d67be5cf06a0b266cd986ec18f5f492b7f8  etl/scripts/apply_config.py
a5be1649b63fec06f7855114fbcad9641b74c554bba978189c6f590cc89822be  etl/scripts/check.py
5b1553c07f108c7024f30a372624755f2305b9c0bfcec653c4d7febd6ff35977  etl/scripts/check_db.py
07bd51070b094055edd1c89fae0b7e1c27ff22976293cc88dde550fa65339993  etl/scripts/config.py
58371f3b5c1dafd2c93a10f217d19cee00ef39f5bca88cd31b820db9d15e11d4  etl/scripts/config_db.py
cbb5bffa3c7fa05c68d9e5030a1493e48f03c9f40fc6b45aeed14d9b4b691c5d  etl/scripts/generate_ddl.py
74af39a86abe9eb7d1eb7f8cb3c8cccb860a162e354dd37ee2c4876f7a49a07f  etl/scripts/pushdown.py
1d0f10aba799674c203e93a366600c97376a22b85b69cc00d9e97f813ba36000  etl/scripts/requirements-db.txt
4deff2c5265ea8717ae5553ab6e75f519f96229f28639996a286001638084d25  etl/scripts/requirements.txt
1d12d9f91940cf26211029fa7af4dc2f179db2cffe880c6a595ba5876aacb639  etl/config/integrations.base.yaml
72681d6f812564b75add65cd39c9845812b6bda4a6101bd2e916c966e990322b  etl/config/envs/dev.yaml
45490a198810c095cad7b170e7a461fefdae1dad9750d1cc1cc55875172332f8  tests/unit/test_demo.py
b17409bbd0318df8b8408d3798d3b27f4df9435e07a8d58be29d0245e1621273  tests/integration/config_apply.py
bdda1b4ae0a33f91b2921d52a72adba65171a24982842089e727f7b280571987  tests/integration/config_check.py
56f3975fd3ebbd33bb832e53a1df932704e44f7adac300e152be973f93760b4f  tests/integration/config_ddl.py
384096a004eccd9ac299ba50ba6af27c74c19da5b0d4e0d6a68164ba8e7babc4  tests/integration/config_demo.py
861c53042f2a22f4825d70563d64e15f13b9c16b63b3ec83c9ed4435f403996b  tests/integration/config_objects.py
7f037289007f6b06ca440e3ecb48aed66a9e6851bfb126125307f302b9774321  tests/integration/config_upgrade.py
334f295745839c34db634b3355a762047f5d3125c7db454a78af223cd51302a6  tests/acceptance/stage8-plan.json
092c3411355ef05696a25596e8086cc16b8647fc18501ae03f103e75305fc1d4  tests/acceptance/stage8-runs.csv
```
