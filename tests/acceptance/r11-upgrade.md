# Р11.12. Обновление заполненной проектной установки

16 декабря 2026 года на **Oracle XE 21.3.0.0.0** оба этапа
[проверки](../integration/r11_upgrade.py) завершились с кодом 0.
**Oracle 19c не проверен**, приёмка §13 остаётся открытой.

- Исходная установка взята из `4be3acd45e77e6de9c4df9c3c70157c29de66daa`.
  Использованы проектный Compose и его init для DEV, PDB `XEPDB1`.
- SQL, оба init, Compose, настройки XE и `tests/integration/lab.py` целевой
  версии побайтно совпали с `24f48c2564dc2dcfed43e8913bb6c78ab985ff70`.
  SHA-256 скрипта проверки
  `0dd02d4eb78f8558d0f44f8a79596758a551e9fce55d17dbd470add69d1ad50f`.
- Проект `orar11upgradeb24`, Docker Compose v2.15.1, Python 3.11.9.
  Запущены только Oracle и PostgreSQL. Во время миграции других писателей не было.
  Для проверки сменили контейнеры с сохранением обоих именованных томов.

| Сервис | Версии | SHA-256 локального образа |
|---|---|---|
| Oracle XE | 21.3.0.0.0 | `c3406edbfaa13e8cae189cfaf67c8967420a64fb3630cc1f62a3034ca2c6a8ed` |
| PostgreSQL | 17.5, oracle_fdw 2.7.0, Oracle client 21.13.0.0.0 | `154632991d90267e09f866e68fa4f86a35379a9e1a59fe37a5cf78b32055dd16` |

## Данные и результаты

В Р10 зарегистрированы два исходящих потока и три входящих. Загрузки
выполнены через `etl.load` с `SET ROLE` на проектные роли runner. Отдельный
вызов `etl.log_load_error` добавил контрольную запись об ошибке.
В таблице приведены итоги до миграции, после обновления SQL и после
расширения стенда с двумя повторными init. Проверочные загрузки после сверки
в неё не входят.

| БД | table_config | table_state | row_state | run_log | oracle_bindings | last_value, is_called |
|---|---|---|---|---|---|---|
| dwh, Р10 и обновлённое ядро | 4 | 4 | 2 | 5 ok, 1 error | 2 | 6, t |
| dwh, полный стенд Р11 | 28 | 4 | 2 | 5 ok, 1 error | 12 | 6, t |
| analytics, все этапы | 1 | 1 | 0 | 1 ok | 0 | 1, t |

У `crm__clients` сохранились лаг 9 минут и watermark 02.01.2026,
у `billing__payments` watermark 06.01.2026. Две загрузки `billing__history`
дали две версии, две записи хэшей и `last_load_id=2`.
У `crm__export_results` сохранился маршрут `16560 / crm_write / R10_CRM.RESULTS`,
у `billing__export_balances` сохранился `16563 / billing_write / R10_BILLING.BALANCES`.

| БД | OID table_config, table_state, row_state, run_log | OID последовательности | OID oracle_bindings | OID load, retention |
|---|---|---|---|---|
| dwh | 16409, 16444, 16452, 16460 | 16459 | 16432 | 16502, 16532 |
| analytics | 16609, 16644, 16652, 16660 | 16659 | 16632 | 16702, 16732 |

Скрипт сверяет идентификаторы кластера и Oracle, каталоги, ACL объектов,
членство в ролях, сигнатуры и права 34 процедур и функций ядра в каждой
БД, колонки и их значения по умолчанию, ограничения, параметры FDW,
последовательности, фактические данные пяти потоков и метаданные вместе
с `xmin`. Включены дополнительные выдачи роли `upgrade_reader` на схему,
таблицу, отдельные колонки журнала и последовательность. Тексты функций
и представлений меняются при обновлении и в снимок не входят.

| Этап | SHA-256 снимка |
|---|---|
| Р10, подключение прежних томов к Р11, обновление SQL с прежними массивами | `75e31ecea4664e46c23b2c2206a56f3beafc34406e573ef1f69ff1ab3d69d8bb` |
| Полный init стенда Р11, повтор 1, повтор 2, откат попытки подмены | `6f3375f510212da3422c6e9297b926aac8928b243bd4b5353b601dcbcc9cd10b` |

При полном init добавились объекты для новых примеров и SQL-тестов.
В `dwh` разрешены дополнительные схемы, серверы и их привязки, 24 тестовых
потока и 10 подтверждений. Списки разрешённых серверов и схем проверены
отдельно. Каждая прежняя строка конфигурации и подтверждения осталась
без изменения. В `analytics` прежний снимок сохранён полностью.

После попытки заменить удалённое имя `RESULTS` на `OTHER` вызов загрузки
отклонён до расходования номера. После отката изменили одну строку
`crm.results`. Запуск 7 в `dwh` прошёл со статусом `ok`, `updated=1`.
SQL*Plus в независимом сеансе прочитал `maple` для ключа 31 в `R10_CRM.RESULTS`.
Повтор загрузки платежей в `analytics` дал запуск 2, `ok`, ноль вставок
и обновлений. В девяти итоговых записях время окончания не раньше начала.

## Воспроизведение

Требуются обе версии в локальном Git и [подготовленные образы](../../docker/README.md).
Из корня в новой оболочке Bash выберите уникальное имя с префиксом
`orar11upgrade`, свободные порты и подсеть. Используйте только новые тома.
Снимок содержит хэши и относится к конкретной паре томов.

```bash
set -eo pipefail
export COMPOSE_PROJECT_NAME=orar11upgrade_demo PG_PORT=15426 ORA_PORT=11526 AF_PORT=18026
export LAB_SUBNET=10.241.126.0/24 LAB_PDB=XEPDB1
export R10_SUBNET="$LAB_SUBNET" R10_ENV=dev R10_SQL=multi
export TMPDIR="$PWD/test-results/$COMPOSE_PROJECT_NAME"
mkdir -p "$TMPDIR"
mkdir "$TMPDIR/original"
git archive 4be3acd45e77e6de9c4df9c3c70157c29de66daa docker/r10 etl/sql |
  tar -x -C "$TMPDIR/original"
export COMPOSE_FILE="$TMPDIR/original/docker/r10/docker-compose.yml"
test -z "$(docker volume ls -q --filter label=com.docker.compose.project="$COMPOSE_PROJECT_NAME")"
set -a
. ./docker/xe.env.example
set +a
docker compose config -q
docker compose up -d --no-build --wait oracle postgres
python3.11 -B -u tests/integration/r11_upgrade.py --xe --seed "$TMPDIR/before.json"
docker compose down
```

Между фазами оставьте оба тома. Продолжайте в той же оболочке.
На прежних томах проверки готовности Р11
ждут ещё не созданных объектов, поэтому запускайте сервисы раздельно.
В первой попытке совместный запуск ждал нового маркера Oracle. Попытка
проверить версию во время открытия PDB дала ORA-01012 до изменения данных.
Ниже используется проверка доступности прежней метки через SQL*Plus.

```bash
export COMPOSE_FILE="$PWD/docker/docker-compose.yml"
docker compose up -d --no-build oracle
docker compose up -d --no-build --no-deps postgres
ready=0
for attempt in $(seq 1 120); do
  if docker compose exec -T postgres pg_isready -U postgres -d dwh >/dev/null &&
    printf 'whenever sqlerror exit failure\nalter session set container=XEPDB1;\nselect count(*) from r10_billing.lab_seed where id=1;\n' |
      docker compose exec -T oracle sqlplus -s -L / as sysdba |
      grep -Eq '^[[:space:]]*1[[:space:]]*$'
  then
    ready=1
    break
  fi
  sleep 3
done
if (( ! ready )); then
  echo "Истекло время ожидания PostgreSQL и PDB" >&2
  exit 1
fi
python3.11 -B -u tests/integration/r11_upgrade.py --xe --upgrade "$TMPDIR/before.json"
docker compose up -d --no-build --wait oracle postgres
docker compose ps
docker compose down
```

Только после успешной второй фазы и сохранения результатов можно
[удалить одноразовые тома](../../docker/README.md#завершение-одноразовой-проверки).

Для 19c повторите обе фазы на другом проекте с новыми томами, без подключения
`xe.env.example` и без `--xe`. Сохраните `LAB_PDB=XEPDB1`. Номера объектов,
метки времени и хэши примера при повторении изменятся. Сравнивайте результаты
в пределах одного запуска.
