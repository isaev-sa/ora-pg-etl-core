# Р7.5 · Регрессия Р1–Р7 · 15 декабря 2026

[Сценарии §12](../../specs/ЯДРО-ETL-ТЗ.md#12-сценарии-приёмки) ·
[Журнал загрузок](stage7-runs.csv) · [Порядок установки](../../etl/README.md#обновление-с-р6) ·
[Чек-лист Р7](../../docs/implementation-plan.md#чек-лист-р7--retention-в-postgresql)

**На чистом XE пройден 21 из 23 сценариев §12. На 19c выполнено 0 из 23.**
В основной серии 25 из 25 наборов вернули код 0. На обновлённом XE
повторён сценарий 12, пройдены 6 из 6 выбранных наборов. Это отдельная
проверка миграции. Сценарии 15 и 16 отложены до Р8–Р9. По каждому набору
сохранены отдельно stdout, stderr и код выхода, все файлы stderr наборов
пусты. Внутренние трассы psql сохранялись отдельно. Повторов упавших
интеграционных наборов не потребовалось. Первоначальные сбои модульного
теста, подготовки сети и контрольной цели описаны ниже.

## Область проверки

Проверены SQL, init и интеграции из `821103cf3e816bb0d20fe0f35b7e8a2065f9b879`.
Сверены история `origin/main` и изменения от [Р6.6](stage6.md).
`git merge-base --is-ancestor` подтвердил все пять коммитов.
[Фикстуры](retention-fixtures.md) 97a55c5 добавили два потока на одну таблицу,
[функция](retention-batch.md) 40670a8 выполняет одну порцию,
[миграция и календарные границы](retention-calendar.md) 47b5522 добавили
`retention_mode` и `retention_calendar.py`, [процедура](retention.md) 6498e57
управляет коммитами, [проверки транзакций](retention-transactions.md) 9de831d
охватывают в том числе смену OID. Отличие модульного теста этого прогона
от базы описано ниже. Старые протоколы служат для сравнения.

## Стенды

**19c заблокирован.** Локального образа Enterprise 19.3.0.0 нет.
Из `docker/` в штатной конфигурации прошёл `docker compose config -q`.
`docker compose pull oracle` вернул код 18 при HEAD манифеста,
`unauthorized: authentication required`. На 19c не запускались сервисы,
обновление и наборы. После получения доступа повторить на отдельных томах
[штатный запуск](../../etl/README.md#запуск) и серию без параметров XE.

Оба проекта XE запущены из готовых образов. Docker Engine 20.10.23,
Compose 2.15.1, конфигурация XE проверена через `docker compose config -q`.
Ни сборка с нуля, ни Podman не проверены. На хосте нет `podman`
и `podman-compose`.

| Сервис | Образ, ID | Наблюдение на чистом стенде, на Р6 и при смене монтирований |
|---|---|---|
| Oracle | gvenzl/oracle-xe:21-slim-faststart, c3406edbfaa1 | healthy, SQL*Plus в XEPDB1 показал 21.3.0.0.0 |
| PostgreSQL | ora-pg-etl-postgres:17.5, 154632991d90 | healthy, 17.5, oracle_fdw 2.7.0, клиент 21.13.0.0.0, BASIC_LITE_LICENSE |
| Airflow | apache/airflow:2.9.3-python3.11, ee1b31e2b8a3 | healthy, Python 3.11.9, Airflow 2.9.3, LocalExecutor, metadatabase и scheduler healthy, один живой SchedulerJob |

Проверены свободные порты на 127.0.0.1 и отсутствие томов с именами
проектов. У каждого своя пара томов с суффиксами `_ora-data`, `_pg-data`.
На чистой установке 24 конфигурации, 6 включены. На Р6 до проб 22 и 6.
В обоих случаях журнал и обе таблицы состояния пусты. Серверы
`read75` и `write75` имеют по одному mapping для `core75`. На чистой
установке `servers.py` также сверил права Oracle, порядок колонок,
PK, UNIQUE и отказы при неверной привязке.

## Запуск регрессии

Команды Bash из корня. Используйте **новые** имена проектов и свободные
порты. Данные вымышлены. Наборы заменяют источники и цели, изменяют
состояния и журнал. Не включайте демонстрационные потоки и не запускайте
других писателей на томах серии. Оба проекта используют одни имена ролей,
схем и серверов в отдельных базах.

На Python 3.10.12 хоста в исходной версии прошло 32 из 33 модульных
тестов. В `test_json_timestamp_precision` вызов `datetime.fromisoformat`
отклонил дробь .1234 ещё при подготовке данных (ValueError).
На Python 3.11.9 исходные 33 прошли. Теперь вход задан через `datetime`
с 123400 микросекундами и UTC, ожидание `.1234+00:00` и случаи 1 мкс,
целой секунды и NULL сохранены. Повтор на 3.10.12 и 3.11.9 дал
**33/33 на каждой версии** без пропусков. Для интеграций использован
Python 3.11.9 из локального образа Airflow во временном каталоге хоста.
Нужны Python 3.11+ без оптимизации и база зон IANA.

```bash
set -e
export ROOT="$PWD" TMPDIR="$(mktemp -d)"
python3 -m unittest discover -s tests/unit -v
# В оболочке с Python 3.11 в PATH
python3 -V
python3 -m unittest discover -s tests/unit -v
cd "$ROOT/docker"
export COMPOSE_PROJECT_NAME=etlr75821103 ORA_PORT=31575 PG_PORT=35475 AF_PORT=38075
export APP_SCHEMA=lab75 READ_SCHEMA=src75 WRITE_SCHEMA=dst75 FILTER_SCHEMA=flt75
export READ_SERVER=read75 WRITE_SERVER=write75
export LAB_OWNER=DEMO75 LAB_READER=READER75 LAB_WRITER=WRITER75
export PG_ADMIN=admin75 ETL_RUNNER=run75 ETL_OWNER=core75 APP_OWNER=app75
export AF_USER=flow75 WEB_USER=web75
set -a
. ./xe.env.example
set +a
ready() {
    docker compose ps
    docker compose exec -T airflow python --version
    docker compose exec -T airflow airflow version
    docker compose exec -T airflow airflow config get-value core executor
    docker compose exec -T airflow curl -fsS localhost:8080/health
    docker compose exec -T airflow airflow jobs check --job-type SchedulerJob --local
    docker compose exec -T postgres ls /opt/oracle/instantclient_21_13
    export PYTHONPATH="$PWD/../tests/integration"
    python3 - <<'PY'
import os
from lab import pg, oracle, verify_mounts
verify_mounts(os.environ["LAB_SETUP"])
print(oracle("select version_full from product_component_version where product like 'Oracle Database%';"))
print(pg("""SELECT version(),oracle_diag();
SELECT count(*),count(*) FILTER (WHERE enabled) FROM etl.table_config;
SELECT (select count(*) from etl.run_log),(select count(*) from etl.table_state),(select count(*) from etl.row_state);
SELECT s.srvname,m.usename FROM pg_foreign_server s LEFT JOIN pg_user_mappings m USING(srvname) ORDER BY 1;"""))
PY
}
docker compose config -q
docker compose up -d --no-build --wait
ready
flags=(--xe)
run_suites() {
    local suite base code failed=0
    for suite in "$@"; do
        base="$TMPDIR/$suite"
        while test -f "$base.out"; do base="$base.retry"; done
        code=0
        python3 -u "../tests/integration/$suite.py" "${flags[@]}" >"$base.out" 2>"$base.err" || code=$?
        echo "$code" >"$base.rc"
        echo "$base $code"
        if (( code != 0 )); then failed=1; fi
    done
    return "$failed"
}
run_suites servers fixtures relations integrity transactions keys concurrency \
    full_oracle replace events incremental full_pg delta dispatch access \
    history_fixtures history_core history_diff history_generation history_transactions \
    retention_fixtures retention_batch retention_calendar retention retention_transactions
```

Перед каждым набором [lab.prepare](../integration/lab.py) сверяет версии
и SHA-256 девяти смонтированных файлов (четыре init, SQL 01–04,
`failure_dag.py`), повторяет обе установки. `lab`, `load_trace`,
`history_load` являются вспомогательными модулями. Две задачи из
`failure_dag.py` вызывает `replace` через `airflow tasks test`.
Для 19c в этом цикле задайте `flags=()` и `LAB_SETUP=/opt/oracle/scripts/setup`.

## Матрица §12

Порядок счётчиков везде **inserted / updated / deleted / new_versions**.
Номера загрузок даны для чистой установки XE. «Блок» означает отсутствие
доступа к образу 19c. Для 15 и 16 ещё нет реализации Р8–Р9.

| № | Ожидание | Фактический результат на XE | XE | 19c |
|---|---|---|---|---|
| 01 | Инкремент, повтор и исчезновение в Oracle | 158 1/1/0/0, 160 и 164 0/0/0/0, четыре строки в цели | Пройден | Блок |
| 02 | Замена пустым снимком | 131 0/0/2/0, цель пуста | Пройден | Блок |
| 03 | Ошибка вставки после DELETE через Airflow | 128 error 0/0/0/0, positive_id, прежние строки и состояние | Пройден | Блок |
| 04 | Свежая версия ключа | 158 для (3,1) получена B за 10:05 вместо A за 10:00 | Пройден | Блок |
| 05 | Строка внутри лага | 166 1/0/0/0, late, метка 10:05 | Пройден | Блок |
| 06 | NULL-watermark, строгая эпоха | 156 1/0/0/0, только +1 мкс | Пройден | Блок |
| 07 | Полный upsert, сохранить отсутствующих | 199 1/1/0/0, 200 и 201 нули, outside осталась | Пройден | Блок |
| 08 | Версии при изменении, возврате и исчезновении | 290–296, A1 B3 A4 A6, у B последнее появление в 3 | Пройден | Блок |
| 09 | Поколения и view по max(load_id) | 322–326, вставки 2,2,2,0,1. В 325 видны A,C из 3, в 326 D из 5 | Пройден | Блок |
| 10 | Повторная доставка создаёт копии | 133, 135, 137 по 9/0/0/0, с исходной строкой 28 | Пройден | Блок |
| 11 | Чтение во время замены | 14 2/0/2/0, сначала оба прежних ключа, после коммита оба новых | Пройден | Блок |
| 12 | Очистка порциями строго до одного T | OID 16594, при лимите 2 для changed_at удалено 2/2/1/0, равенство и watermark сохранены | Пройден | Блок |
| 13 | Разные id ждут на общем OID | 37 и 38 по 1/1/0/0, второй видит C после ожидания | Пройден | Блок |
| 14 | Оба фильтра в Oracle query | 155 до отката 5/0/0/0, ID и CHANGED_AT в Foreign Scan | Пройден | Блок |
| 15 | Два расписания, зоны, ручной conf | Нет DAG factory и запуска по cron | Отложен | Отложен |
| 16 | Добавление потока только YAML | Нет обвязки YAML и запуска нового потока | Отложен | Отложен |
| 17 | Запись upsert через FDW, повтор без DML | 101 и 159 по 1/1/0/0, 102 и 161 нули, аудит 1 DELETE и 2 INSERT при изменении | Пройден | Блок |
| 18 | Свежая версия в Oracle | 159 одна B для (3,1), A для (3,2) | Пройден | Блок |
| 19 | События в Oracle с повторами | 134, 136, 138 по 9/0/0/0, всего 28 | Пройден | Блок |
| 20 | Замена снимком PostgreSQL | 125 2/0/1/0, 126 2/0/2/0, (21,pine), (22,NULL), 132 0/0/2/0 | Пройден | Блок |
| 21 | Первая дельта и поздняя запись | 157 и 167 по 1/0/0/0, +1 мкс после эпохи и границы лага | Пройден | Блок |
| 22 | Общая foreign table и счётчики | OID 16510, 69 и 70 по 1/1/0/0, после отката 73 у 74 2/0/0/0 | Пройден | Блок |
| 23 | Нарушение ограничения после DELETE, откат в Oracle | 130 error 0/0/0/0, ORA-02290, SQL*Plus подтвердил прежние строки | Пройден | Блок |

## Загрузки и откаты

Номера без пометки об обновлении относятся к чистой установке.
В CSV остаются зафиксированные строки после восстановления фикстур.
Ниже приведены и наблюдения из stdout до отката или уборки.
Статус error при проверке отказа означает отдельную запись с исходной
ошибкой и четырьмя нулями после подтверждённого отката.

### State-replace и общий приёмник

- В `integrity` получено `reader OK 14`. Во время паузы после DELETE
  другой сеанс видел (80, old) и (81, NULL), после COMMIT (11, birch)
  и (12, NULL). В `transactions` у 17 перед откатом в сеансе писателя
  было ok 0/0/1/0. Вторая загрузка отклонена, изменение отменено,
  SQL*Plus показал прежнюю строку 52, запись 19 содержит исходную ошибку
  `out_empty`. Свежий снимок Oracle проверен в 20 и 21.
- В `concurrency` прошли 32 пары 37–100 с COMMIT и ROLLBACK первого
  сеанса. Наблюдались ожидание ключа по OID и результат после изменения
  источника третьим сеансом. Примеры из stdout ниже. В 38 и 70 видна
  новая C в 10:06:00.123456. При откате первого писателя остаётся old,
  у второго две вставки.
- В `replace` пробы проекций 120 и 121 и DateStyle 122 откатили.
  Замена 123 и 125 дала 2/0/1/0, повторы 124 и 126 дали 2/0/2/0.
  При ошибке вставки после DELETE у in_bad сохранились ключи 80 и 81 и last_load_id 7,
  у out_bad ключи 90 и 91 и last_load_id 8. Оба сохранили watermark
  01.01.2025 и last_run_id −1. В тестовом DAG отказ INSERT 127
  привёл к 128, отказ 129 к 130. В выводе 130 есть
  `ORA-02290: check constraint (DEMO75.POSITIVE_ID) violated`.
  ORA-08177 не появилась. После 131 и 132 обе цели остались пустыми
  и при повторном init.

| OID | PID A → B | run_id A, результат до завершения A | run_id B, результат |
|---|---|---|---|
| 16587 | 16285 → 16258 | 37 1/1/0/0 COMMIT | 38 1/1/0/0 |
| 16587 | 17776 → 17750 | 41 1/1/0/0 ROLLBACK | 42 2/0/0/0 |
| 16510 | 28202 → 28177 | 69 1/1/0/0 COMMIT | 70 1/1/0/0 |
| 16510 | 29653 → 29626 | 73 1/1/0/0 ROLLBACK | 74 2/0/0/0 |

### Upsert, события и pushdown

Для `out_case_full` (101) при логических 1/1/0/0 аудит Oracle
зарегистрировал DELETE по (3,1) и INSERT по (3,1) и (3,2).
В 102 повтор без DML, 103 с пустым источником также без изменений.
При отказах проверена сохранность состояния и цели. Вызваны ошибки чтения, NULL,
повтора ключа и расхождений физического числа записей.

У Event-append в 133–138 по 9/0/0/0, в обеих целях размеры 10 → 19 → 28.
Каждый раз аудит Oracle показал девять INSERT. В 139 и 140 нули.
Ошибки 142 и 144 при недовставке, 146 (reject_second), 148 (ORA-12899)
и 150 (пустая строка) не продвинули метку. В 151 и 152 добавилось по
одной строке, watermark 12:06, в 153 и 154 нули, по 29 строк.

В `incremental` перед откатом 155 вывел `in_state [155, 'ok', 5, 0, 0, 0,
'2025-01-01T02:51:35.123456']`. В Foreign Scan для `flt75.active_state`
из EXPLAIN видны оба предиката в Oracle query. Проверено также исполненное
чтение через auto_explain.

```sql
SELECT /*596f3a8edcfc279*/ r2."ID", r2."LABEL", r2."CHANGED_AT"
FROM "DEMO75"."STATE_SRC" r2
WHERE (r2."ID" > 50)
  AND (r2."CHANGED_AT" > (CAST ('2025-01-01 02:46:35.123456 AD' AS TIMESTAMP)))
```

В 156/157 прошла только строка после эпохи на 1 мкс. В 158/159 из
четырёх строк выбраны B для (3,1) и одна копия A для (3,2).
В 160–165 повтор, перестановка и пустой источник дали по 0/0/0/0.
Поздняя строка 10:00:00.000001 принята в 166/167, точная граница и
более ранняя строка исключены. В 170/171 метка продвинулась до 10:10
при исключённой из проекции колонке. Проверены обе стороны NULL
и ошибки ключей без продвижения watermark.

В 172–175 техническая метка продвинулась до 10:11 и 10:12 при четырёх
нулевых счётчиках. В 178–198 зафиксированы ошибки с четырьмя нулями.
В 196 и 198 ошибки после UPDATE и INSERT сохранили 10:12. Для локального
полного upsert в 199–201 остались прежние watermark 01.03.2025 и номер 35.
Внутренний тест `delta` подтвердил откат при CHECK и ORA-02290 с сохранением
метки 01.01.2025. Отрицательный лаг и ошибочное поле отклонены.

### Диспетчер

В `dispatch` именованные и позиционные вызовы дали до отката следующие
результаты. Для 33 недопустимых вариантов отказ произошёл до running.

| Профиль | Oracle → PostgreSQL | PostgreSQL → Oracle |
|---|---|---|
| State-replace | 264 2/0/0/0 | 265 2/0/0/0 |
| State-full | 266 10000/0/0/0 | 267 0/0/0/0 |
| State-incremental | 268 1/0/0/0 | 269 1/0/0/0 |
| Event-append | 270 3/0/0/0 | 271 3/0/0/0 |
| History-diff | 272 2/0/0/2 | Запрещён |
| History-generation | 273 2/0/0/0 | Запрещён |

Пробы 274–276 передали 11/22/33/44 через общий результат.
В 277 вручную записан unknown с четырьмя NULL и выполнен ROLLBACK.
Сбой фиксации между БД по ФТ-37 этим не проверен.

### История, снятая до восстановления фикстур

В `history_core` для diff 282–285 и generation 286–289 проверены четыре
снимка по 3, 2, 0, 2 строки. После ROLLBACK 283 и 287 номер 2 получили
пустые снимки в 284 и 288. В трассах по одному Foreign Scan источника.

| run_id | Наблюдение в stdout | Счётчики и состояние |
|---|---|---|
| 290–296 | History-diff, версии A1, B3, A4, A6 | inserted = new_versions по порядку 1,0,1,1,0,1,0. updated и deleted нулевые. У A границы 1/2 → 1/4 → 1/7. В пустом 294 осталась 1/4, у B в конце 3/3 |
| 317, 318 | Проекции diff, явный список и пересечение до отката | 1/0/0/1, номер 18, у other_diff прежние 1/17 |
| 322–326 | History-generation, view AB₁ → AC₂ → AC₃ → AC₃ → D₅ | inserted 2,2,2,0,1, прочие счётчики нулевые. Всего 7 строк, пустой снимок получил номер 4 |
| 341, 342 | Проекции generation до отката | 2/0/0/0, номер 18, метка 01.01.2025 |
| 361 → 362, 384 → 385 | Явный откат, затем успешный повтор | Для diff оба раза номер 9 и 2/0/0/2, для generation номер 8 и 2/0/0/0 |

В `history_transactions` ошибка чтения, CHECK, прерывание после двух
вставок и после записи table_state отменили попытки 346,349,352,358 и
372,375,378,381. Для diff дополнительно прервана 355 после row_state.
В каждом случае внешний снимок совпал с прежним, проверены свободные
блокировки. После отката записаны соответственно 347,350,353,359 и
373,376,379,382, а для row_state 356, все error 0/0/0/0.

В шести опытах с барьерами источник сменился с AB на AC. Ниже пары PID
держатель → ожидающий и результат второго вызова в зависимости от исхода
первого. Пробы общего OID используют разные id для diff.

| OID и профиль | После COMMIT | После ROLLBACK |
|---|---|---|
| 16616 diff | 106225 → 106198, 365 1/0/0/1 | 106859 → 106835, 368 2/0/0/2 |
| 16622 generation | 111746 → 111721, 388 2/0/0/0 | 112377 → 112352, 391 2/0/0/0 |
| 16616 diff, второй r65_other_diff | 113225 → 113199, 395 2/0/0/2 | 113854 → 113828, 398 0/0/0/0 |

## Сценарий 12 и транзакции

### Прямой вызов

У чистой `lab75.retention_dst` OID 16594. Оба потока отключены,
по умолчанию rolling, 30 дней и 10000 строк. В `retention_fixtures`
повторены init при девяти строках и при пустой цели. В присутствии
контрольного маркера размеры таблиц §7 были 24/15/2/130 в порядке
config/state/row_state/run_log. После удаления маркера исходный снимок
восстановлен.

Функцию вызывали от runner одним SELECT из
`etl.retention_batch(...) AS b`. При двух NULL получен T
15.11.2026 11:55:14.086525 UTC. После ROLLBACK порции из двух строк
повтор с той же парой T и маркера успешно удалил две строки.
Пустая цель дала ноль. Лимит 1 для observed_at удалил первым (1,2).
Для прямой пробы rolling задан более ранний допустимый порог
01.03.2025 00:00 UTC. При чередовании зон сеанса T и маркер сохранялись.

Сопоставлены 17 фиксированных проб `retention_bound` от владельца.
Сеанс America/Los_Angeles, ниже даты и начало суток по Москве.

| Начало | Сроки | Ожидание совпало с фактом |
|---|---|---|
| 15.12.2026 00:05 | 1, 2, 3, 12, 24 месяца | 01.12.2026, 01.11.2026, 01.10.2026, 01.01.2026, 01.01.2025 |
| 15.12.2026 00:05 | 1, 2, 3 года | 01.01.2026, 01.01.2025, 01.01.2024 |
| 15.06.2026 00:05 | 24 месяца и 2 года | 01.07.2024 и 01.01.2025 |
| 01.01.2026 00:00 (ещё 31.12 UTC) | 1 месяц и 1 год | Обе равны началу команды |
| 01.01.2026 00:05 | 2 месяца и 1 год | 01.12.2025 и 01.01.2026 |
| 29.02.2024 23:59:59.999999 и 01.03.2024 00:00 | 1 и 2 месяца соответственно | Обе 01.02.2024 |
| 01.06.2012 00:05 | 1 месяц | 01.06.2012, смещение +04 |

На девяти строках при лимите вызывающего потока 2 и лимите соседа 3
прямые вызовы во всех режимах дали следующие результаты. Остатки указаны
как (region_id,id). В каждом опыте сверены полные строки. Ключ (2,4)
содержит NULL. В (2,1) значение на границе при пороге в полночь.

| Колонка | Удалено по порциям | Остаток |
|---|---|---|
| changed_at, timestamp с T ± 1 мкс | 2/2/1/0 | (2,1), (2,2), (2,3), (2,4) |
| observed_at, timestamptz с T ± 1 мкс | 2/2/1/0 | (1,5), (2,1), (2,3), (2,4) |
| business_date, соседние дни, T в полночь | 2/2/1/0 | (2,1), (2,2), (2,3), (2,4) |
| business_date, T в полдень UTC либо в 00:00:00.000001 МСК | 2/2/2/0 | (2,2), (2,3), (2,4) |

Прямой вызов отклонил неизвестный и отключённый поток, неверные оси
и профиль, неполное правило общей цели, расхождение колонки, режима или
срока (в том числе месяц против 30 дней), неверный лимит и тип поля.
Сосед без обоих параметров разрешён. В календарных режимах отклонены
дни и время, включая день с −24 часами, и 13 месяцев для года.
Отклонены маркер без порога, чужой маркер, бесконечный и поздний пороги,
второй вызов в транзакции, чужой OID после ожидания, RLS, наследование,
секционирование, чужие типы целей, триггер DELETE, правило и входящие
FK с CASCADE, SET NULL, SET DEFAULT, включая пробу самоссылки с CASCADE.
Откат проверен внешним снимком. Смена месячного режима на годовой
при тех же двух годах отвергла прежний маркер. С новым правилом удалены
две строки. Runner не смог вызвать внутренний расчёт границы.

### Порции верхнеуровневого CALL

В прямой автоматической пробе 15 декабря в 14:55:53.218642 и
14:56:22.974101 МСК получены начала 01.11.2026 и 01.01.2025
соответственно. В процедуре проверены те же календарные границы
(два месяца, два года). Для rolling указано время 15 ноября 2026 в UTC
для каждого из трёх вызовов с интервалом 30 дней.

В каждой строке таблицы порядок полей **changed_at / observed_at /
business_date**. Сеансы State-incremental работали в America/Los_Angeles,
State-full в Asia/Tokyo. Время начала заблокированного CALL взято из
pg_stat_activity. Набор строк построен относительно T во время ожидания.
Результат из независимого сеанса совпал с таблицей прямых проб выше.
У rolling для date с T внутри дня было шесть старых строк, поскольку
полночь дня T уже прошла. Отдельный батч на 01.03.2025 00:00 UTC
подтвердил 2/2/1/0 с сохранением даты на границе.

| Профиль | Режим | PID | T |
|---|---|---|---|
| incremental | rolling | 134792 / 135576 / 136371 | 11:57:11.415166 / 11:57:17.709257 / 11:57:24.140605 |
| incremental | calendar_month | 137170 / 137960 / 138752 | 01.11.2026 00:00 МСК |
| incremental | calendar_year | 139544 / 140335 / 141128 | 01.01.2025 00:00 МСК |
| full | rolling | 143144 / 143921 / 144708 | 11:58:18.556074 / 11:58:24.767937 / 11:58:31.115871 |
| full | calendar_month | 145501 / 146294 / 147089 | 01.11.2026 00:00 МСК |
| full | calendar_year | 147874 / 148668 / 149468 | 01.01.2025 00:00 МСК |

У обоих потоков сохранились исходные watermark 01.01.2025, last_load_id 3,
last_run_id −1 и updated_at. Без состояния в 142309 и 150663 (PID)
повторилась последовательность 2/2/1/0. Новые вызовы на пустой цели
и на свежей строке с NULL ничего не удалили. Вызов внутри явного BEGIN
отклонён и при пустой цели. Также проверены отказ для изоляций
REPEATABLE READ и SERIALIZABLE, отсутствие DELETE у владельца и EXECUTE
на функцию у runner.

### Очистка одновременно с загрузкой

Из вывода `retention_transactions` на чистом стенде. Порядок PID
держатель → ожидающий. Проверялся общий ключ (4543564,16594),
ожидание в pg_locks и pg_blocking_pids, для удержанных строк также
блокирующий XID. В таблице номера run_id относятся только к State-full.

| Первый, исход | PID | XID первого | Что наблюдал второй |
|---|---|---|---|
| Загрузка 403, COMMIT | 154054 → 154028 | 4687 | После 1/1/0/0 очистка сохранила две свежие строки и NULL |
| Загрузка 405, ROLLBACK | 154834 → 154807 | 4711 | Внутри было 1/1/0/0, после отката очистка оставила только NULL |
| Порция 2, COMMIT | 154372 → 154347 | 4698 | Загрузка 404, XID 4704, новый снимок Oracle, 2/0/0/0 |
| Порция 2, ROLLBACK | 155149 → 155122 | 4727 | Загрузка 406, XID 4732, новый снимок Oracle, 1/1/0/0 |

В двух прямых порциях T равнялся 15.11.2026 11:59:49.442606
и 11:59:55.939724 UTC соответственно. Пока загрузка ждала, третий
сеанс заменил исходный снимок. Внешний читатель до фиксации видел
исходную цель. Строки контрольных загрузок удалены при уборке.

В опытах с одним CALL и барьерами на строках видны отдельные транзакции.
Удерживались ключи (1,2), (1,4), (1,5). До первого коммита внешний
снимок содержит 9 строк, затем 7, 5, 4. Между первыми двумя порциями
прошёл нулевой батч соседа с ранним T. После третьей порции наблюдалось
ещё одно ожидание ключа и выход без удаления. Сверены все строки,
настройки, обе таблицы состояния, журнал и последовательность.

| Режим | T | PID | XID при 2/2/1 | Результат |
|---|---|---|---|---|
| rolling | 15.11.2026 12:00:00.685981 UTC | 155631 | 4747, 4752, 4754 | 2/2/1/0 |
| calendar_month | 01.11.2026 00:00 МСК | 156556 | 4773, 4778, 4780 | 2/2/1/0 |
| calendar_year | 01.01.2025 00:00 МСК | 157484 | 4799, 4804, 4807 | 2/2/1/0 |

- При ссылке r74_fk на (1,4) вторая порция дала 23503. После отката
  осталось семь строк. При повторе после удаления тестового ограничения
  T сменился с 15.11.2026 12:00:21.641067 на 12:00:23.422878 UTC.
  Бывшие равенство и +1 мкс уже просрочены. Остались (2,3) и (2,4).
- При первом ожидании применился новый лимит 1. Отключение, нулевой лимит
  и подмена цели на OID 22891 дали отказ. После первой фиксации проверены
  смена OID, имени или типа колонки, срока, режима и лимита.
  Все остановили продолжение, в том числе смена режима при одинаковом
  T 01.01.2025 МСК. Добавление отключённого соседа ждало SHARE
  (PID 163030 и 163003), затем конфликт не позволил продолжить очистку.
- При нулевом лаге загрузка 407 дала 1/0/0/0. После удаления единственной
  строки сохранилась метка 01.01.2001. Из двух строк источника в 408
  принята только 02.01.2001, счётчики 1/0/0/0. Полный снимок в 409
  вернул первую строку (1/0/0/0), после повторной очистки в 410 вернулись
  обе (2/0/0/0). Это номера проверочных загрузок, у очистки нет run_id.

## Обновление с Р6

Для `etlup75821103` использована отдельная рабочая копия
`c396574eb2041a1107b916f4b49b236e71570e32`. Первый старт остановился
при создании сети, код 1. Docker исчерпал стандартный пул подсетей.
После сверки маршрутов и IPAM добавлена свободная подсеть 10.247.75.0/24
только в этот проект временным Compose-файлом. С тем же файлом на Р7
пересозданы контейнеры после `down` без удаления томов. До init с новыми
монтированиями ещё были 22 конфигурации (10 включены), 6 строк журнала,
5 состояний и 2 хэша. Это отдельная нумерация, не входящая в CSV.

| run_id | Операция | Статус, счётчики | Проверка |
|---|---|---|---|
| 1 | Р6, ручная запись out | error 0/0/0/0 | Сообщение upgrade probe |
| 2, 3 | Р6, in_case, out_case | ok 3/0/0/0 каждый | Обе case_src и keyed_dst по 3 строки, watermark 01.02.2025 12:03, лаг out_case изменён на 9 минут |
| 4 | Р6, in_history_diff | ok 2/0/0/2 | leaf, stone, два хэша с границами 1/1 |
| 5 | Р6, in_history_generation | ok 2/0/0/0 | Поколение 1 в цели и view |
| 6 | Р6, in_empty | ok 0/0/1/0 | Пустая локальная catalog_dst сохранилась при обновлении |
| 7 | Р7, in_retention | ok 3/0/0/0 | watermark 01.02.2025 12:03, last_run_id 7, last_load_id NULL |

В первой подготовке после 5 упало моё ожидание пустой `catalog_dst`.
Init Р6 создаёт строку `(80, old)`. Сохранённый до отказа снимок совпал
с повторным. Для получения пустой цели выполнен 6 и снят новый эталон.
Ниже приведён исправленный порядок.

Проверены все поля и повторы в 28 наборах Р6, включая четыре таблицы §7,
обе истории и view, состояние последовательности, OID и владельцы прежних
отношений, сигнатуры, OID и режим безопасности load и log_load_error.
После удаления из сравнения **только** проверенных добавлений Р7 снимки
совпали. В 24 строках `rolling`, из них 22 прежние. Две новые конфигурации
отключены, обе используют пустую `lab75.retention_dst` с OID 17253,
сроком 30 дней и лимитом 10000. Ключ, проекция и права проверены.
У владельца ядра есть SELECT, INSERT, UPDATE и DELETE на этой цели.

После 7 добавлены две локальные строки возрастом 35 и 10 суток.
С лимитом 2 при сроке 45 дней удалены три загруженные строки,
остались `middle`, `recent`. При сроке один день удалены обе оставшиеся.
Оба раза совпали все данные вне цели, все таблицы §7 и последовательность
`7|t`. По два повторных init с каждой настройкой сохранили все 29 наборов,
API и права. Данные в пустые таблицы не вернулись.

### Воспроизведение обновления

В отдельной оболочке Bash повторите определения функций `ready` и `run_suites`,
экспорт ROOT, имён и настроек XE из [запуска регрессии](#запуск-регрессии).
Оба блока обновления выполняйте в этой оболочке. Для 19c задайте
`flags=()` и штатные параметры Oracle вместо XE. Проверяйте
свободную подсеть в своей среде. Если стандартный пул доступен, блок
с `network.yml` и обе установки `COMPOSE_FILE` можно опустить.
Снимки содержат вымышленные данные, храните их вне репозитория.

```bash
set -e
flags=(--xe)
export TMPDIR="$(mktemp -d)" COMPOSE_PROJECT_NAME=etlup75821103
export ORA_PORT=31576 PG_PORT=35476 AF_PORT=38076
git -C "$ROOT" worktree add --detach "$TMPDIR/r6" c396574
cd "$TMPDIR/r6/docker"
cat >"$TMPDIR/network.yml" <<'YML'
version: "3.8"
networks:
  default:
    ipam:
      config:
        - subnet: 10.247.75.0/24
YML
export COMPOSE_FILE="$PWD/docker-compose.yml:$TMPDIR/network.yml"
docker compose config -q
docker compose up -d --no-build --wait
ready
cat >"$TMPDIR/capture.py" <<'PY'
import json
import os
from pathlib import Path

from access import check_contract
from fixtures import seed_case, snapshot
from lab import initialize, pg, verify_mounts

setup = os.environ["LAB_SETUP"]
tmp = Path(os.environ["TMPDIR"])
tables = {
    ':"app"': ('state_src', 'versions_src', 'case_src', 'event_src', 'catalog',
               'catalog_empty', 'catalog_bad', 'state_dst', 'keyed_dst', 'event_dst',
               'catalog_dst', 'history_diff_dst', 'history_generation_dst', 'history_generation_current'),
    ':"src"': ('state_src', 'versions_src', 'case_src', 'event_src', 'history_src', 'catalog_src'),
    ':"dst"': ('state_dst', 'keyed_dst', 'event_dst', 'catalog_dst'),
}
target = ':"app".retention_dst'

def capture(name):
    data = {k: json.loads(v) for k, v in snapshot(tables).items()}
    data["sequence"] = pg("SELECT last_value,is_called FROM etl.run_log_run_id_seq;")
    data["objects"] = pg("""
        SELECT oid,relname,relowner FROM pg_class
        WHERE relnamespace IN ('etl'::regnamespace, :'app'::regnamespace, :'src'::regnamespace,
                               :'dst'::regnamespace, :'filt'::regnamespace)
          AND relkind IN ('r','v','f','S','c') AND relname <> 'retention_dst' ORDER BY oid;
        SELECT oid,pg_get_function_arguments(oid),prosecdef FROM pg_proc
        WHERE oid IN ('etl.load(text,text,text,text)'::regprocedure,
                      'etl.log_load_error(text,timestamptz,text,text,text)'::regprocedure) ORDER BY oid;
    """)
    (tmp / (name + ".json")).write_text(json.dumps(data, sort_keys=True))
    print(name, {k:len(v) for k,v in data.items() if isinstance(v,list)}, data["sequence"])
    return data

def compare(before, after):
    assert before == after, [k for k in before.keys() | after.keys() if before.get(k) != after.get(k)]
PY
cat >"$TMPDIR/before.py" <<'PY'
from capture import *

verify_mounts(setup)
check_contract()
assert pg("SELECT count(*) FROM etl.table_config; SELECT count(*) FROM etl.run_log;") == "22\n0"
seed_case("composite")
pg("""
    UPDATE etl.table_config SET enabled=true
      WHERE id IN ('in_case','out_case','in_history_diff','in_history_generation');
    UPDATE etl.table_config SET safety_lag='9 minutes' WHERE id='out_case';
    SET ROLE :"runner";
    CALL etl.log_load_error('out',clock_timestamp(),'error','upgrade probe','pg2oracle');
    CALL etl.load('in_case');
    CALL etl.load('out_case');
    CALL etl.load('in_history_diff');
    CALL etl.load('in_history_generation');
    CALL etl.load('in_empty');
""")
old = capture("r6")
assert [len(old["etl." + t]) for t in ("table_config","table_state","row_state","run_log")] == [22,5,2,6]
assert not old[':"app".catalog_dst']
print(old["objects"],old["etl.run_log"],old["etl.table_state"], old["etl.row_state"])
PY
python3 -u "$TMPDIR/before.py"
docker compose down
cd "$ROOT/docker"
export COMPOSE_FILE="$PWD/docker-compose.yml:$TMPDIR/network.yml"
docker compose config -q
docker compose up -d --no-build --wait
ready
cat >"$TMPDIR/after.py" <<'PY'
from capture import *
from retention_fixtures import check_objects, check_permissions, configure, FLOWS

verify_mounts(setup)
old = json.loads((tmp / "r6.json").read_text())
initialize(setup)
check_contract()
check_objects()
check_permissions()
tables[':"app"'] += ("retention_dst",)
installed = capture("installed")
assert installed.pop(target) == []
configs = installed["etl.table_config"]
assert len(configs) == 24 and all(c.pop("retention_mode") == "rolling" for c in configs)
installed["etl.table_config"] = [c for c in configs if c["id"] not in FLOWS]
compare(old, installed)
print("R6 preserved")
configure(FLOWS[0], days=45)
configure(FLOWS[1], days=45, enabled=False)
pg("""
    SET ROLE :"runner";
    CALL etl.load('in_retention');
    RESET ROLE;
    INSERT INTO :"app".retention_dst(region_id,id,label,changed_at)
    VALUES (75,1,'middle',now()-interval '35 days'), (75,2,'recent',now()-interval '10 days');
""")
print(pg("TABLE etl.table_state; SELECT run_id,id,status,inserted,updated,deleted,new_versions FROM etl.run_log;"))
before = capture("filled")
assert len(before[target]) == 5
for days, labels in [(45, ["middle","recent"]), (1, [])]:
    if days == 1:
        configure(FLOWS[0], days=1)
        configure(FLOWS[1], days=1, enabled=False)
        before = capture("short")
    pg("""SET ROLE :"runner";
          CALL etl.retention('in_retention');""")
    actual = capture(f"result{days}")
    assert sorted(r["label"] for r in actual[target]) == labels
    before[target] = [r for r in before[target] if r["label"] in labels]
    compare(before, actual)
    for i in (1,2):
        initialize(setup)
        compare(actual, capture(f"init{days}_{i}"))
        check_contract()
    print(days, labels, "two init OK")
PY
python3 -u "$TMPDIR/after.py"
```

### Контрольные выдачи и журнал

На обновлённой установке повторены [CR-010 и CR-017](../../docs/technical-debt.md).
Следующие четыре записи получены **внутри откатанной транзакции**.
Это проверка интерфейса, сбой фиксации не моделировался.

| run_id | Вход log_load_error | Результат |
|---|---|---|
| 8 | in, направление pg2oracle в пятом аргументе | State-replace, pg2oracle, error, четыре нуля |
| 9 | in, четыре аргумента | State-replace, oracle2pg, error, четыре нуля |
| 10 | in_history_diff после замены профиля | State-full, oracle2pg, error, четыре нуля |
| 11 | in_history_diff после удаления настройки | NULL, oracle2pg, unknown, четыре NULL |

Отклонены ok и running. В пробе прав проверка нашла все шесть ручных
выдач. После первого и второго init оставался EXECUTE на
`validate_relations(etl.table_config)`. Выдачи отозваны. Повторная
проверка прав и сравнение снимков прошли, изменился только номер
последовательности. Перед повтором наборов Р7 очищены обе case_src,
удалено состояние in_retention и восстановлены настройки двух потоков.
Загрузки 1–7, прежние состояния, цели и история оставлены для сверки.

```bash
cat >"$TMPDIR/probes.py" <<'PY'
from capture import *
from access import UNEXPECTED

tables[':"app"'] += ("retention_dst",)
before = capture("before_cr")
print(pg("""
    BEGIN;
    CALL etl.log_load_error('in',now(),'error','probe','pg2oracle');
    CALL etl.log_load_error('in',now(),'error','probe');
    UPDATE etl.table_config SET profile='State-full' WHERE id='in_history_diff';
    CALL etl.log_load_error('in_history_diff',now(),'error','probe','oracle2pg');
    DELETE FROM etl.table_config WHERE id='in_history_diff';
    CALL etl.log_load_error('in_history_diff',now(),'unknown','probe','oracle2pg');
    SELECT run_id,profile,direction,status,inserted,updated,deleted,new_versions
    FROM etl.run_log WHERE error='probe' ORDER BY run_id;
    ROLLBACK;
"""))
for status in ('ok','running'):
    error = pg(f"CALL etl.log_load_error('in',now(),'{status}','probe');", failure=True)
    assert "требуются статус" in error
names = """etl.load_columns(etl.table_config), etl.validate_history_target(etl.table_config),
           etl.validate_relations(etl.table_config), etl.retention_bound(text,interval,timestamptz),
           etl.retention_profile(etl.table_config), etl.retention_target(regclass)"""
try:
    pg(f'GRANT EXECUTE ON FUNCTION {names} TO :"runner";')
    print("manual", pg(UNEXPECTED))
    for i in (1,2):
        initialize(setup)
        print("init", i, pg(UNEXPECTED))
finally:
    pg(f'REVOKE EXECUTE ON FUNCTION {names} FROM :"runner";')
check_contract()
after = capture("after_cr")
del before["sequence"], after["sequence"]
compare(before,after)
PY
python3 -u "$TMPDIR/probes.py"
cat >"$TMPDIR/restore.py" <<'PY'
from capture import *
from retention_fixtures import check_objects

tables[':"app"'] += ("retention_dst",)
baseline = json.loads((tmp / "installed.json").read_text())
pg("""
    BEGIN;
    UPDATE etl.table_config SET enabled=false,retention_batch=DEFAULT,retention_interval='30 days'
    WHERE id IN ('in_retention','in_retention_full');
    DELETE FROM etl.table_state WHERE id='in_retention';
    COMMIT;
""")
seed_case("empty")
check_objects()
check_contract()
current = capture("baseline")
for k in [':"app".case_src', ':"src".case_src']:
    baseline[k] = []
for k in ["sequence", "etl.run_log"]:
    del current[k], baseline[k]
compare(baseline,current)
print("ready for suites")
PY
python3 -u "$TMPDIR/restore.py"
run_suites access retention_fixtures retention_batch retention_calendar retention retention_transactions
```

### Результаты на обновлённом XE

Все шесть наборов вернули код 0. Сценарий 12 и Д5 повторены на
обновлении, остальные сценарии §12 оценивались в основной серии.
Перед последним init с исходной конфигурацией Р7 совпали 29 наборов
с эталоном перед шестью наборами, за исключением продвижения
последовательности. После init совпала и последовательность.
В журнале осталось шесть ok и одна error. Ни одного нарушения порядка
времени. Оба потока снова отключены с rolling и лимитом 10000.

Для OID 17253 при лимите 2 получены следующие данные в
`retention_transactions`. XID относятся к трём непустым порциям,
четвёртая проверка вернула ноль.

| Режим | T | PID | XID при 2/2/1 |
|---|---|---|---|
| rolling | 15.11.2026 11:49:18.968743 UTC | 45774 | 2523, 2528, 2531 |
| calendar_month | 01.11.2026 00:00 МСК | 46750 | 2554, 2559, 2561 |
| calendar_year | 01.01.2025 00:00 МСК | 47719 | 2586, 2593, 2595 |

При ошибке FK 23503 T равнялся 15.11.2026 11:49:41.666445 UTC,
при повторе 11:49:43.618481. Остались fresh и NULL. Временные
**загрузки** 16, 17, 18 (до отката), 19 дали 1/1/0/0, 2/0/0/0,
1/1/0/0, 1/1/0/0 соответственно. В 20 и 21 по 1/0/0/0 с продвижением
метки 01 → 02 января 2001, в 22 и 23 при полном чтении 1/0/0/0
и 2/0/0/0. Строки проб удалены при восстановлении.

Дополнительно повторены пробы Р7.2а. Внутри `experiment()` установлены
два года, заполнены обе case_src, цель и маркер table_state.
Принудительный RuntimeError дошёл до вызывающего кода, `saved()`
совпал с исходным. В отдельных транзакциях созданы индексы по каждому
полю. С `enable_seqscan=off` и `plan_cache_mode=force_generic_plan`
EXPLAIN подготовленной выборки одной порции показал Index Scan и
Index Cond по `changed_at`, `business_date` с переводом параметра
в Europe/Moscow и по `observed_at < $1`. Индексы откатили. Это
подтверждает применимость индекса при таких настройках, выбор плана
на рабочих данных зависит от статистики.

## Аудит Д1–Д9

| Проверка | Доказательство и границы |
|---|---|
| Д1 | `full_oracle` сохранил строку вне снимка. В обоих направлениях наборы полного upsert и проверок отношений отклоняют некорректное чтение без изменения данных и состояния. |
| **Д2** | Трассы auto_explain в наборах загрузок и дельты подтверждают одно чтение источника для полных и инкрементальных путей. В 164/165, 196/198 и после удаления максимума метка не откатилась. У retention собственное чтение локальной цели, без обращения за данными к Oracle. |
| Д3 | `keys` проверил точный PK/UNIQUE, INCLUDE, явную проекцию, пересечение и составной ключ. В 31, 33, 35 перед откатом по 2/0/1/0 при разных допустимых значениях опции key. Служебные поля проверены на истории. Генерация DDL впереди. |
| Д4 | Два предиката видны в плане и трассе. Реакцию `check.py` на отсутствие каждого проверять в Р8. |
| **Д5** | Верхнеуровневый CALL, обе очередности загрузки и очистки, COMMIT и ROLLBACK, повтор после 23503, смена OID и правил, отказ при неверной конфигурации прямой порции. Подтверждено на XE. |
| Д6 | Десять комбинаций, оверрайды, отрицательные пробы и четыре счётчика в dispatch. Отдельное журналирование вызывающей стороной и тестовым DAG. Открыты CR-010, слияние YAML, cron, timezone и рабочие DAG. |
| Д7 | `servers`, `keys`, `full_oracle`, `incremental` проверяют физический PK, key, бизнес-ключ, NULL и построчный DELETE+INSERT. Только ручная проба unknown. Инъекция сбоя между коммитами и запрет автоматического повтора ещё нужны. |
| **Д8** | `etl.load` сохраняет единый CASE с общей подготовкой и завершением. Новую реализацию можно вызвать из отдельной ветки с расширением проверок осей. SQL 02 и 03 не менялись относительно Р6. Сигнатура load и имена аргументов сохранены, у новой процедуры один p_id. Единственная добавленная колонка конфигурации имеет DEFAULT. Снимки и повторные init проверены на обеих установках. Сценарий 16 впереди. |
| **Д9** | Проверены версии, §7, минимальные выдачи Oracle, привязки, права на отношения, колонки, последовательность, схемы, FDW и операции. В четырёх разрешённых сигнатурах три SECURITY DEFINER и одна SECURITY INVOKER. Для PUBLIC выдач на проверенных объектах нет, у runner нет доступа к таблицам и FDW. Ограничения восстановления ручных ACL описаны выше. |

В SQL 04 функция одной порции фиксирует `search_path=pg_catalog, pg_temp`.
Имя цели собрано из двух идентификаторов через `%I`, имя колонки также через
`%I`. В шаблон подставлены подготовленное имя и выбранное из констант
выражение границы. Значения T, лимита и OID передаются через USING.
В PL/pgSQL Р7 проверены префиксы p_ и v_, русские комментарии и сообщения
с id потока при отказе порции. Публичный API и порядок установки описаны
[в инструкции](../../etl/README.md#обновление-с-р6). Файлы проверены в UTF-8.
Параметры входа и полные трассы в протокол не включены.

## Итоговый журнал

После восстановления фикстур на основном XE оба init сохранили все
29 наборов и последовательность `410|t`. Размеры table_config, table_state,
row_state и run_log равны 24, 14, 1 и 129. В PostgreSQL / Oracle осталось
4/4 строки state_dst, 3/6 keyed_dst, 29/29 event_dst, 0/0 catalog_dst.
Обе case_src пусты. На чистом проекте после проверок обе цели истории,
view и retention_dst пусты. Оба потока очистки отключены, режим rolling
и лимит 10000. Контрольных таблиц r74_copy и r74_ref и занятых advisory-ключей
ядра не обнаружено.

[CSV](stage7-runs.csv) содержит 129 строк в порядке run_id, включая
106 ok и 23 ожидаемых error. В каждой строке заданы профиль, направление,
id и четыре счётчика. Все ошибки с нулевыми счётчиками. В message записана
первая строка сообщения, подробность ORA-02290 в 130 приведена выше
из вывода теста. Пропуски номеров связаны с откатами и восстановлением
фикстур. Временные потоки со снятой конфигурацией могут остаться в журнале.

Команда из `docker/` с окружением **чистого** проекта после серии и сверки
снимков. Не используйте для этой выгрузки окружение проекта обновления.

```bash
docker compose exec -T postgres psql -XqAt -v ON_ERROR_STOP=1 -U "$PG_ADMIN" -d lab \
    >"$TMPDIR/stage7-runs.csv" <<'SQL'
COPY (SELECT run_id,id,profile,direction,started_at,finished_at,status,inserted,updated,deleted,new_versions,
             split_part(error,chr(10),1) AS message
      FROM etl.run_log ORDER BY run_id) TO STDOUT WITH CSV HEADER;
SQL
```

Во всех сохранённых строках started_at ≤ finished_at. Во время серии
с интервалом около 10 мс опрашивали time.time_ns() на хосте и
EPOCHREALTIME в контейнере PostgreSQL. По 48 шагов назад, минимальные
разности −59,568 и −58,241 мс соответственно. В двух отдельных выборках
`SELECT clock_timestamp(), pg_sleep(.01) FROM generate_series(1,N)`
на 18 000 и 90 000 показаний во время тестов отрицательных разностей
не было. Это не непрерывное наблюдение всей серии. Причину прежних
нарушений порядка времени установить не удалось.

## Решение

По результатам XE можно приступать к Р8. Для Р8 остаются YAML, генератор
DDL и валидатор, для Р9 рабочая оркестрация, расписания и обработка
неопределённого коммита. Сценарии 15 и 16 отложены. Открыты CR-010,
CR-017 и проверка воспроизводимости ошибок Oracle и времени. Для полной
приёмки §13 требуются целевой контур, проверка поставки и все 23 сценария
на Oracle 19c. Пропуски не засчитаны.

## Контрольные суммы

SHA-256 итоговых SQL, init, настроек запуска, тестов, контрольного плана и выгрузки.

```text
cba60974f00fc5be0967153176ba23f0f7bd94d356535582ecdca970a1fa0776  docker/Dockerfile.pg
a7b5535d3573793aa04a011ffbd6347d987175c636e24bd96418276bf90ec0a1  docker/airflow.sh
3e6f41bdf904eaa86d82deb65cf5c96bee530e198e119a90d07c26d200c6c205  docker/docker-compose.yml
f902d578ccde4561becbf4c35789025db3c0e07af08104ad99377928d33b7681  docker/oracle/init/01_lab.sh
3fbc6e11cc36c7a4bb9d20b0960f5a56a520a0a6940ae393c1eb2fcd0b53ad9d  docker/oracle/init/lab.sql.in
30c387da9b2330d5ab8bda3f3f5003356549fe3e855654b1d9707fd7b4b2afc4  docker/postgres/init/01_lab.sh
118e6a5fcf4c0fb42ab0a4d3579a23b5ded0ef5f626af1eb35164fad68303ad9  docker/postgres/init/sql/lab.sql
dc8707bd7746e3e5a6f7cdfdd93db7836b008392599c51a1b39595c1f4d88fd4  docker/xe.env.example
2c01c50b481f077a39d1deb4e74fdc2d41dd37a81aafa5824b546ee98edb9185  etl/sql/01_schema.sql
f1b936c65cb19ec888d48b6e09f4de2b7ebda9a552bcaaad1d510e74c9056f30  etl/sql/02_load_oracle2pg.sql
c6870f4ab4747b6763fdcd13abe438baec1cbfb1e8831bf8afcc14b2d49fc90e  etl/sql/03_load_pg2oracle.sql
404d226dd8d1397c462bb750bd5ff8c18555fe211c16393e3bf1db364f151d03  etl/sql/04_retention.sql
a7f557054e0e9c261ab583332ae2877393447cc34aaee3e36a5d79e980998a39  tests/integration/access.py
8a1f11811a59982cef31086ef65752e58d88ecdb912c5155d1d5cd73e6f21104  tests/integration/concurrency.py
548f12b99b50854d29bfdc6cdebe0f2f3c2b8b0307083ffdd87f04f0f8c506da  tests/integration/delta.py
2042892f9311c1dc90fd305e876b310209aedc27dd1880562c3794b7841c2ab2  tests/integration/dispatch.py
189dad4d8cf9a8e69a037e5c41046012dbe8ed08a16aa38290fe09ac90934b7c  tests/integration/events.py
96d51af10b3606fd8696ec24e33c7cae6ce56a43e2a2e3e4301384172a5127e5  tests/integration/failure_dag.py
ce5307f0a60786950527a066e126089cbc3f1861112d43ff4da16213ba5268a8  tests/integration/fixtures.py
1d930b237aca5df815b38cd61a64ace25899ceccae0b5bb2dd620129a89a9dae  tests/integration/full_oracle.py
4c7a2cbede0e9888780fc990e9ce4dbe78a3414f0ff9a5a272cdbe6d2ba979a1  tests/integration/full_pg.py
d4428c6b64f45809c7c1d788b7f8cae66ea38b0d8bfe81188afc326f6729faf6  tests/integration/history_core.py
dacc77d7d65a74b561910ad240afd46df1c9fd9e037065b1c59e4f8728288c70  tests/integration/history_diff.py
933a1fec772ba2e524aa866c17ac895ac9f8b733f1d9a3865b058367b4644339  tests/integration/history_fixtures.py
d52ed1170cc9a477fd1680694862e11aa6a6fa8d44c35ef481c2c109b01f4cfb  tests/integration/history_generation.py
fa340df0f7083ceec52600e5b81c2c11206a4d1107a8be05ffb4dd05c4531628  tests/integration/history_load.py
b187502dba127b6a2dc32d6675f4e6b424be492a4d7a56a199a75ea03142fc3b  tests/integration/history_transactions.py
4df679795299077be50da6a75a19a5c2d292f337002ad720fdfe1f17a033897e  tests/integration/incremental.py
02a0d402fb5f069c13a75154e9ed0a54da756f35a136a39de27e9b53df96eaf6  tests/integration/integrity.py
d87e6c3885287017a0271bf95adfbf6fa433e20a6613d533575a817f0d8b305f  tests/integration/keys.py
1e2201f5942c499693693b1f9894e47d1b9d2b8b728eb6571c34aadb2b188653  tests/integration/lab.py
10cda651cf27b0db557d641691fcc5a3b9e1a12cddf9065382a7921a46a20500  tests/integration/load_trace.py
d3b1395add54d3202866d193aaec02ed72d867e074e5ef2affc700642fc9a612  tests/integration/relations.py
9faa0f68876992e12ef91e98e20acb1d4b52c76ea8193c64b67180037cb920d1  tests/integration/replace.py
40e2ad747dd822634e8ca105b790c38f7995f3b6cc2fc001276b53157b6009da  tests/integration/retention.py
04939709f8c3103ccdad0510120618bbfb011dd674b26087f49db22eca216491  tests/integration/retention_batch.py
2e037ea90fbbf3a5a5969dff3f598bea3d644e4bbc2cef310d3ecc1f847031b9  tests/integration/retention_calendar.py
0fa391bbf15b8817e91a846f458df94c5862dfac185f4bde5bef9f5e8ae3d96a  tests/integration/retention_fixtures.py
37dbb7812be2f16584815c727ce0b78bcd20f7836ca122d8355a0a5364ab2abf  tests/integration/retention_transactions.py
c69c69c1234250f2c3a5970986e54cdff1a67e68288092a0cf7956978ef64462  tests/integration/servers.py
b0767eae5cf8eacd7257a871a4ede544bf9295dedbeacff17dc059b14e7a3ea1  tests/integration/transactions.py
1d77b596286c78a77e4e9205d8a2d3b22191088863cb189d225d0d653d61eb6f  tests/unit/test_delta.py
a86369fc4199928ac8adaae861abcf9baba6a235eef39d02a55557a3166e58d3  tests/unit/test_history_fixtures.py
9ccad764082614063f00048fd341e3e3c0a717c21cbce963e4eff91bdcd8694d  tests/unit/test_history_transactions.py
33513c61ec8e2bb12d2cdbd97be4f0bade2a0ee8b7824e6683b9f43a86507ba6  tests/unit/test_replace.py
3c297de1be9ea27d5fd865eff334f7f35be163d21d6bf47948c05a0d026a6df2  tests/unit/test_retention.py
47611a9f30e4e214414465ad50f185f801b5a2ae2e35b0558c011994039da449  tests/unit/test_retention_fixtures.py
9225a1a8b43096e6aae6e62f3f7fdaa687fc47e15bcc209332c8319590521f9b  tests/unit/test_retention_transactions.py
334f295745839c34db634b3355a762047f5d3125c7db454a78af223cd51302a6  tests/acceptance/delta-plan.json
b92855a44ab149fee487ff2abae536fc5c2eab3949dcede3c7d135a8ba37321b  tests/acceptance/stage7-runs.csv
```
