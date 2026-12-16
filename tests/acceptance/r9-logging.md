# Р9.2 · Журнал неуспешных попыток · 15 декабря 2026

Родитель — [Р9.1](r9-environment.md) `a70a1d7df319473d75bcc70eb72ba16c573c5192`.
Проверена версия коммита, добавившего этот протокол. Изменился только
вход журнала. [Контракт вызова](../../etl/README.md#журнал-неуспешной-попытки)
сохраняет профиль и направление попытки при их явной передаче. Прежние
формы вызова сохраняют прежнюю зависимость от текущих настроек.

## Окружение и границы

На хосте в .venv Python 3.11.9, оптимизация 0, Airflow отсутствует.
Установлены зависимости requirements-db.txt, PyYAML 6.0.5, croniter 6.2.4,
psycopg2-binary 2.9.13, pglast 7.25 и tzdata 2026.6. ZoneInfo открыл
Europe/Moscow. Из корня выполнены команды

```bash
source .venv/bin/activate
python3 -m pip check
python3 -m py_compile tests/integration/{access,config_upgrade,error_log}.py
python3 -m unittest discover -s tests/unit -v
```

Коды 0. Зависимости согласованы, в обоих прогонах 75/75 тестов без пропусков.
Штатный `docker compose config -q` из `docker/` прошёл (0).
**Oracle 19c пропущен**. Локального Enterprise 19.3.0.0 нет,
`docker compose pull oracle` вернул 18, реестр требует авторизации.
Для 19c используйте штатные переменные вместо xe.env.example, опустите
`--xe` и проверяйте init Oracle в `/opt/oracle/scripts/setup`.

Docker Engine 20.10.23, Compose 2.15.1. Использованы локальные образы
XE 21-slim-faststart `c3406edbfaa1`, PostgreSQL 17.5 `154632991d90`,
Airflow 2.9.3-python3.11 `ee1b31e2b8a3`. Пароли только тестовые.
Проекты запускались последовательно с новыми томами и свободными портами
на 127.0.0.1. Перед стартом проверены отсутствие ресурсов проекта и
возможность привязки портов. Для повтора выберите свои имена и порты.

| Проект | Порты Oracle / PostgreSQL / Airflow | Runner |
|---|---|---|
| r92sywnvk6yfresh | 32166 / 36166 / 39166 | `etl runner@r92:/#?` |
| r92sywnvk6yupgrade | 32167 / 36167 / 39167 | `etl_runner` |
| r92sywnvk6yhistory | 32168 / 36168 / 39168 | `etl_runner` |

На чистой установке, на архивных версиях и после смены монтирований ожидались три
healthy, живой SchedulerJob, совпадение монтирований и версий.
Проверки прошли (0). Oracle XE 21.3.0.0.0, PostgreSQL 17.5, oracle_fdw 2.7.0,
Oracle Client 21.13.0.0.0, Airflow 2.9.3 LocalExecutor, Python 3.11.9.
По одному живому SchedulerJob, scheduler и metadatabase healthy, списки
DAG и ошибок импорта пусты. Плановых записей нет. В Р9.2
[проба в контейнере](../integration/airflow_probe.py) показала вход в lab
от заданного runner, READ COMMITTED и шесть отказов 42501 при чтении таблиц.
Было предупреждение о пустом ключе шифрования тестового Airflow.
В БД Airflow после серий 0 строк XCom.

Команды для повтора в Bash из корня в одной оболочке. При работе с
версиями, в которых уже есть DAG, до старта исключите плановую запись
на время сверки. В проверенных версиях рабочие DAG отсутствуют.

```bash
set -eo pipefail
source .venv/bin/activate
export ROOT="$PWD" TMPDIR="$(mktemp -d)"
set -a
. docker/xe.env.example
set +a

start_and_check() {
    docker compose config -q
    docker compose up -d --no-build --wait
    docker compose ps
    docker compose exec -T airflow airflow jobs check --job-type SchedulerJob --local
    docker compose exec -T airflow airflow dags list -o json
    docker compose exec -T airflow airflow dags list-import-errors -o json
    docker compose exec -T airflow curl -fsS localhost:8080/health
    PYTHONPATH=../tests/integration python3 - <<'PY'
from lab import verify_mounts
verify_mounts("/container-entrypoint-initdb.d")
PY
}
check_error_log() {
    export PGHOST=127.0.0.1 PGPORT="$PG_PORT" PGDATABASE=lab PGUSER=postgres
    export PGPASSWORD="$(docker compose exec -T postgres printenv POSTGRES_PASSWORD)"
    python3 -u ../tests/integration/error_log.py --xe
    unset PGPASSWORD
}
```

## Чистая установка

```bash
cd "$ROOT/docker"
export COMPOSE_PROJECT_NAME=r92sywnvk6yfresh ORA_PORT=32166 PG_PORT=36166 AF_PORT=39166
export ETL_RUNNER='etl runner@r92:/#?'
start_and_check
docker compose exec -T airflow python /opt/airflow/tests/airflow_probe.py
PYTHONPATH=../tests/integration python3 -c 'from access import check_contract; check_contract()'
for suite in access dispatch transactions replace
do
    python3 -u "../tests/integration/$suite.py" --xe
done
check_error_log
check_error_log
PYTHONPATH=../tests/integration python3 - <<'PY'
from access import check_contract
from config_upgrade import capture, compare
from lab import initialize, verify_mounts
from servers import check_catalogs
setup = "/container-entrypoint-initdb.d"
verify_mounts(setup)
saved = capture("fresh", from_r8=True)
for i in (1, 2):
    initialize(setup)
    check_contract()
    check_catalogs()
    compare(saved, f"fresh repeat {i}")
PY
docker compose down --volumes -t 30
unset ETL_RUNNER
```

| Проверка | Ожидание и факт на XE | Код |
|---|---|---|
| До init наборов и [access](../integration/access.py) | Исходно 24 настройки, 6 активных, состояния и журнал пусты. У runner четыре разрешённые операции. Единственная log_load_error с двумя DEFAULT NULL, владелец etl_owner, SECURITY DEFINER, search_path = pg_catalog, pg_temp, прямой EXECUTE без права передачи. Нет прав PUBLIC. Временные выдачи, включая пятиаргументную перегрузку и PUBLIC на новой процедуре, обнаружены и откачены | 0 |
| [dispatch](../integration/dispatch.py) | Десять разрешённых комбинаций, 33 отказа до running, проверка ключей, счётчиков и watermark. Проба 14 с пятью аргументами дала unknown, pg2oracle и четыре NULL, затем откат | 0 |
| [transactions](../integration/transactions.py) | Две загрузки общей цели 15–16. Отказ второго CALL откатил удаление в Oracle, отдельная запись 19 сохранила исходное сообщение, error и четыре нуля. Проверка свежести снимка 20–21 прошла | 0 |
| [replace](../integration/replace.py) | Два направления и повторы 25–28. В контейнере обе задачи lab_rollback через airflow tasks test дали ожидаемые ошибки positive_id и ORA-02290. В 30 и 32 исходные ошибки с четырьмя нулями, цели и состояние сохранены. В 33 и 34 удалено по две строки. Проверены оба повторных init набора | 0 |
| После проб журнала и ещё двух init | 24/6 настроек, 6 строк table_state, 1 row_state, 11 ok и 3 error, время упорядочено у всех 14. Номер последовательности 78. OID процедуры с первого старта 16460. Снимок, API и выдачи обеих БД совпали | 0 |

SHA-256 снимка перед двумя дополнительными init и после каждого —
`e54daecf30b0fb5e49b23390e3b5c7ed92441c510b19ff93e2f0db73259926c8`.

### CR-010 и совместимость

[error_log.py](../integration/error_log.py) выполняет CALL через реальный
вход runner. Администратор в другом соединении фиксирует настройку копии
in_bad с направлением pg2oracle. Вызов с разовым oracle2pg получает
CheckViolation по positive_id. После полного rollback в журнале нет
новой строки. Администратор меняет профиль на State-full или удаляет
настройку до записи результата. Для error передана исходная строка
исключения. Для unknown подано тестовое сообщение о потере ответа.
Это проверка входа журнала. Реальный разрыв между коммитами, решение
о повторе и рабочие задачи Airflow в Р9.2 не проверялись.

Два прогона с кодом 0. В первом записи 36–56 с пропусками после отката.
Во втором добавлена сверка всей прежней части журнала и трёх остальных
таблиц §7 при каждом вызове. Результаты второго прогона

| Событие и форма | 6 аргументов | 4 аргумента | 5 аргументов |
|---|---|---|---|
| Смена, error, позиционная | 58 oracle2pg State-replace | 59 pg2oracle State-full | 60 oracle2pg State-full |
| Удаление, error, именованная | 62 oracle2pg State-replace | 63 NULL NULL | 64 oracle2pg NULL |
| Смена, unknown, позиционная | 66 oracle2pg State-replace | 67 pg2oracle State-full | 68 oracle2pg State-full |
| Удаление, unknown, именованная | 70 oracle2pg State-replace | 71 NULL NULL | 72 oracle2pg NULL |

В 73–76 явные NULL и пропуск направления по имени подтвердили независимость
полей. Без конфига в 77 оба NULL, в 78 сохранены pg2oracle и Event-append.
Во всех 18 случаях независимый сеанс увидел одну новую строку с собственным
run_id, исходными id, временем начала и точным сообщением, включая переносы
и пробел в конце. Время окончания в пределах от начала до наблюдения.
У error четыре нуля, у unknown четыре NULL. Отклонены ok, running, other,
NULL и оба разрешённых статуса с NULL или пустой строкой сообщения.
Все восемь отказов до nextval. После удаления временных записей совпали
полные снимки обеих БД, настроек, обеих таблиц состояния и журнала.

## Обновление с Р8

Для Р9.8 повторите эту проверку с актуальной версией
[config_upgrade.py](../integration/config_upgrade.py). Только этот тест
скопирован в архив Р8. На каждом этапе используются SQL, init, проверка
прав и монтирований соответствующей версии. Продолжение команд выше

```bash
cd "$ROOT"
mkdir "$TMPDIR/r8"
git archive 73d719be2f0cbe75c49dc2102f50cd81104277c4 | tar -x -C "$TMPDIR/r8"
cp tests/integration/config_upgrade.py "$TMPDIR/r8/tests/integration/"
export COMPOSE_PROJECT_NAME=r92sywnvk6yupgrade ORA_PORT=32167 PG_PORT=36167 AF_PORT=39167
db_volumes() {
    docker inspect --format '{{range .Mounts}}{{if eq .Type "volume"}}{{.Name}} {{.Destination}}{{end}}{{end}}' \
        "$(docker compose ps -q oracle)" "$(docker compose ps -q postgres)"
}
cd "$TMPDIR/r8/docker"
start_and_check
docker compose exec -T airflow sha256sum /opt/airflow/lab.sh
sha256sum airflow.sh
db_volumes > "$TMPDIR/volumes8"
python3 -u ../tests/integration/config_upgrade.py --xe --from-r8 --seed "$TMPDIR/r8.json"
docker compose down -t 30
cd "$ROOT/docker"
start_and_check
db_volumes > "$TMPDIR/volumes9"
diff "$TMPDIR/volumes8" "$TMPDIR/volumes9"
docker compose exec -T airflow python /opt/airflow/tests/airflow_probe.py
python3 -u ../tests/integration/config_upgrade.py --xe --from-r8 --upgrade "$TMPDIR/r8.json"
check_error_log
docker compose down --volumes -t 30
```

Фазы подготовки, проверки томов, обновления и повторной проверки журнала
завершились с кодом 0. Имена и точки монтирования обоих томов совпали.
На Р8 получены следующие данные.

- В журнале 1–4 успешные in_retention, out_case, in_history_diff и
  in_history_generation с 3, 3, 2 и 2 вставками. У diff две новые версии.
  Прежние вызовы записали `run_id=5` со статусом error и нулями,
  `run_id=6` со статусом unknown и NULL.
- 24 настройки, 7 активных. У in_retention и out_case лаг изменён с 5
  до 9 минут. Поток out_case отсутствует в YAML. В table_state
  четыре строки, две метки и два номера снимка. В row_state две строки.
  После загрузок в обе case_src добавлены полные дубли исходных трёх строк.
- Сверены идентификаторы БД, полные упорядоченные наборы 15 локальных
  объектов, шести источников и четырёх целей через FDW, все четыре таблицы
  §7, xmin настроек и последовательность. В каталог входят определения,
  OID, владельцы и ACL. Процедура журнала сверяется отдельно.
  Для остальных функций и процедур etl сравнивается полное определение.
  Сверены также выдачи, колонки и ключи Oracle через check_catalogs.

| Контрольная точка | Ожидание и факт | SHA-256 полного снимка |
|---|---|---|
| Р8, смена контейнеров, откат неудачного init | На всех трёх точках пять аргументов, OID 16460. В отрицательной пробе LAB_WRITER заменён на LAB_READER только для процесса init. Получен ожидаемый ненулевой код с диагностикой mappings oracle_fdw после SQL 02. Изменения откатились | `47e3b5c037fb7735728dd2fce0feedc83fc3b2cf21a58ee7f43c8dc1dbd36a62` |
| После установки Р9 и каждого из двух повторных init обеих БД | Одна процедура, OID 17280, в конце p_profile text DEFAULT NULL. Владелец, SECURITY DEFINER, search_path и ACL сохранены. Оба повтора сохранили определение и OID | `2acabc58d7be50c63233469b4a660c6e47bc0d9a46677c110c7e163cea0dae4b` |

На всех точках SHA-256 остального каталога
`24eb35190b33351711c19bdb0a5d5b3671df073393854545ad49dab1235ec47e`,
последовательность `6|t`. Ожидаемая разница при установке ограничена OID,
аргументами и определением одной процедуры. После сравнения повторён
error_log.py. Явные параметры сохранены в 8, 12, 16, 20. Все 18 записей
и 8 отказов соответствуют чистой установке. После уборки осталось
шесть исходных строк журнала, номер последовательности вырос до 28.

### Регрессия Р7 → Р8

В третьем проекте проверен также [исторический режим](stage8.md#обновление-с-р7).
В оба архива скопирована текущая версия только config_upgrade.py. Использованы
прежние SQL и access.py, без исключений при сравнении четырёх операций.
После предыдущей серии каталог Р8 уже подготовлен. Команды для повторения

```bash
cd "$ROOT"
mkdir "$TMPDIR/r7"
git archive 38d7822508b6fb13426a70a6f55c71b27e3169a8 | tar -x -C "$TMPDIR/r7"
cp tests/integration/config_upgrade.py "$TMPDIR/r7/tests/integration/"
export COMPOSE_PROJECT_NAME=r92sywnvk6yhistory ORA_PORT=32168 PG_PORT=36168 AF_PORT=39168
cd "$TMPDIR/r7/docker"
start_and_check
db_volumes > "$TMPDIR/history7"
python3 -u ../tests/integration/config_upgrade.py --xe --seed "$TMPDIR/r7.json"
docker compose down -t 30
cd "$TMPDIR/r8/docker"
start_and_check
db_volumes > "$TMPDIR/history8"
diff "$TMPDIR/history7" "$TMPDIR/history8"
export PGHOST=127.0.0.1 PGPORT="$PG_PORT" PGDATABASE=lab PGUSER=postgres
export PGPASSWORD="$(docker compose exec -T postgres printenv POSTGRES_PASSWORD)"
python3 -u ../tests/integration/config_upgrade.py --xe --upgrade "$TMPDIR/r7.json"
unset PGPASSWORD
docker compose down --volumes -t 30
```

Обе фазы, проверка томов и команды CLI завершились с кодом 0.
До и после init Р8, вывода DDL и dry-run снимок совпал с Р7.
При применении dev ожидаемо изменились только лаг in_retention с 9 до
5 минут и xmin этой строки. Повтор применения и ещё один init сохранили
результат. На всех точках OID журнала 16459, пять аргументов, четыре
записи ok, последовательность `4|t`. SHA-256 проверяемой части каталога
`dcfe3e5b3f8f4c7a8e5c12b09097901f17bd4a3a30f9077e08ce82d9fb43f020`.

После завершения каждой серии удалены только созданные для неё контейнеры,
сеть и два тома. Коды 0. По префиксу трёх проектов ресурсов не осталось.

## Передача в Р9.3

На XE вход журнала готов, CR-010 закрыт. В задаче загрузки сохраняйте
профиль и эффективное направление до CALL и передавайте оба поля при
журналировании. Результаты Р9.2 не закрывают CR-017, испытание на 19c
и сценарии §12 с рабочими DAG.

SHA-256 изменённых исполняемых файлов из корня

```text
cc908ec20c9c3c6a2c4655e4c1a1bc059cd3ae094cff63688b5a067649e32b40  etl/sql/02_load_oracle2pg.sql
40f689089d88798deba14e73838888bf4624b7613928f37e89c4c4967b1bef78  tests/integration/access.py
4d4d96a0f539ed50e1f130aeb91ab73851d311a4aa6a0a00e7ca3305679ea9e3  tests/integration/config_upgrade.py
036d0cbb98b91c72ad3fbcbb016c1be1a2a028ae58e388ab836ee81d8708236d  tests/integration/error_log.py
```
