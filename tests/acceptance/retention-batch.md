# Р7.2 · Одна порция retention · 15 декабря 2026

[Контракт](../../docs/implementation-plan.md#чек-лист-р7--retention-в-postgresql) ·
[Прямой API](../../etl/README.md#одна-порция-retention--р72) ·
[Тесты](../integration/retention_batch.py)

База `a379180eb6993e2ed6133b86cdcf93c1b350e4fb` содержит [фикстуры Р7.1](retention-fixtures.md).
[Результат Р6](stage6.md) на XE остаётся прежним, 20 применимых сценариев.
Здесь проверяется функция. Верхнеуровневый CALL, сценарий 12 и конкуренция
очистки с загрузкой остаются в Р7.3–Р7.4.

## Стенд и повтор

Docker Engine 20.10.23, Compose 2.15.1. Оба варианта прошли `docker compose config -q`.
Локального образа Oracle 19c нет. Из `docker/` выполнен
`docker pull container-registry.oracle.com/database/enterprise:19.3.0.0`.
Реестр вернул `unauthorized: authentication required` на запрос манифеста, код 1.
**Запуск и все интеграции на 19c пропущены** до получения доступа.
Для повтора на 19c нужен [отдельный проект](../../etl/README.md#запуск) без `--xe`.

На XE использованы готовые образы. Перед запуском проверены отсутствие
контейнеров и томов проекта и свободные порты. Созданы новые тома
`etlr72k9q_ora-data` и `etlr72k9q_pg-data`. Все три сервиса healthy.
SQL*Plus показал 21.3.0.0.0. PostgreSQL 17.5 и `oracle_diag()` подтвердили
oracle_fdw 2.7.0 и клиент 21.13.0.0.0. Airflow 2.9.3, Python 3.11.9,
LocalExecutor, scheduler и metadatabase healthy, один живой SchedulerJob.
Оба потока отключены, OID 16591, лимит 10000, цель пустая.

Команды воспроизведения из корня в Bash. Выберите новое имя проекта и свободные
порты. Нужны вымышленные данные на новых томах. Запускайте наборы по одному.

```bash
set -e
python3 -m unittest discover -s tests/unit -v
docker run --rm --network none --entrypoint python3 -w /check \
  -v "$PWD/tests:/check/tests:ro" -v "$PWD/docker:/check/docker:ro" \
  -v "$PWD/etl/sql:/check/etl/sql:ro" apache/airflow:2.9.3-python3.11 \
  -m unittest discover -s tests/unit -v
cd docker
export COMPOSE_PROJECT_NAME=etlr72k9q ORA_PORT=21572 PG_PORT=25472 AF_PORT=28072
export APP_SCHEMA=lab72 READ_SCHEMA=src72 WRITE_SCHEMA=dst72 FILTER_SCHEMA=flt72
export READ_SERVER=read72 WRITE_SERVER=write72
export LAB_OWNER=DEMO72 LAB_READER=READER72 LAB_WRITER=WRITER72
export ETL_RUNNER=run72 ETL_OWNER=core72 APP_OWNER=app72 AF_USER=flow72 WEB_USER=web72
export TMPDIR="$(mktemp -d)"
docker compose config -q
set -a
. ./xe.env.example
set +a
docker compose config -q
docker compose up -d --no-build oracle
docker compose up -d --no-build --wait
docker compose ps
docker compose exec -T airflow python --version
docker compose exec -T airflow airflow version
docker compose exec -T airflow airflow config get-value core executor
docker compose exec -T airflow curl -fsS localhost:8080/health
docker compose exec -T airflow airflow jobs check --job-type SchedulerJob --local
PYTHONPATH=../tests/integration python3 - <<'PY'
from lab import pg, oracle
print(oracle("select version_full from product_component_version where product like 'Oracle Database%';"))
print(pg("""SELECT version(),oracle_diag();
SELECT pg_get_function_arguments(oid),proconfig FROM pg_proc WHERE proname='retention_batch';
SELECT id,enabled,target::oid,retention_batch FROM etl.table_config WHERE id LIKE 'in_retention%';
SELECT count(*) FROM :"app".retention_dst;"""))
PY
for suite in retention_fixtures access keys replace relations integrity concurrency retention_batch
do
    python3 -u "../tests/integration/$suite.py" --xe
done
```

## Ожидания и результаты

На хосте с Python 3.10.12 и в отдельном контейнере с Python 3.11.9
прошли по 27 модульных тестов без оптимизации. В пробе с подменой контрольной
суммы `/etl/04_retention.sql` проверка остановилась до init. Версии СУБД
в модульных тестах имитируются.

| Набор XE | Ожидание | Фактически |
|---|---|---|
| retention_fixtures | Сохранить данные и права при повторном init | Совпали семь снимков с 9 строками цели и 3 в каждом источнике, затем с пустыми таблицами. 24 конфигурации, по записи в остальных таблицах §7. Исходные настройки восстановлены |
| access | Ровно три разрешённые сигнатуры | Проверены до и после init. Обнаружены пробные выдачи EXECUTE на перегрузку runner и на load для PUBLIC, а также USAGE сервера для APP_OWNER |
| keys | Сохранить проверки ключей и внутренних функций | Подтверждены опции key, отказ в доступе к load_columns и повторная проверка ключа после ожидания |
| replace | Замена, повтор, откат и очистка в обеих БД | Успехи 20–23, ожидаемые ошибки Airflow 25 и 27 с сохранением двух прежних строк в каждой цели. После 28 и 29 цели пусты. Повторный init сохранил оба набора |
| relations | Не допустить неверный источник и наследование, проверить DDL | Отказы подтверждены, конкурентная проверка DDL прошла, run_id 30 |
| integrity | Отказы при RLS, нарушении снимка и побочных изменениях | Отклонены также правило, отложенный триггер и пустая строка для Oracle. Проверка читателя прошла, run_id 42 |
| concurrency | Сохранить сериализацию загрузок по OID | 32 пары, 16 COMMIT и 16 ROLLBACK первой сессии. OID 16584 и 16507, номера попыток 43–106 |
| retention_batch | Только просроченные строки, отдельная транзакция, сверка порога и правила | Количество и остаток после каждой порции совпали с ожидаемыми ниже. Проверены отказ без удаления и восстановление фикстур |

### Прямой вызов от runner

Тест чередовал America/Los_Angeles с German, DMY и Asia/Tokyo с ISO, MDY.
T = 1 марта 2025 года, часы в UTC. Для каждой строки таблицы ниже заново
записано девять строк. Порог и маркер возвращались неизменными при продолжении.
Лимит потока 2, у отключённого соседа 3. Сравнивались все шесть полей каждой
строки, в таблице для краткости указаны только оставшиеся ключи.

| Поток | Поле | T | Ожидалось и получено по порциям | Остаток (region_id, id) |
|---|---|---|---|---|
| in_retention | changed_at | 00:00 | 2, 2, 1, 0 | (2,1), (2,2), (2,3), (2,4) |
| in_retention_full | observed_at | 00:00 | 2, 2, 1, 0 | (1,5), (2,1), (2,3), (2,4) |
| in_retention | business_date | 00:00 | 2, 2, 1, 0 | (2,1), (2,2), (2,3), (2,4) |
| in_retention | business_date | 12:00 | 2, 2, 2, 0 | (2,2), (2,3), (2,4) |

В первых двух случаях сохранены равенство, T + 1 мкс, свежая строка и NULL.
С лимитом 1 по observed_at первой удалена (1,2). Для date полночь 1 марта
сохранилась при точном равенстве и попала под удаление в полдень.
При первом прогоне с автоматическим порогом получено
`2026-11-15 09:09:32.359025+00`, ровно за 720 часов до начала команды.
После возврата 2 и ROLLBACK сохранились все девять строк. Повтор с этой парой
порога и маркера удалил первые две. На пустой таблице получена одна запись с нулём.

Отказы проверены по контексту id и причине. Среди них повышенная изоляция,
вторая порция в транзакции, неизвестный и отключённый поток, направление,
профили и оси, конфликт с отключённым соседом, неполное правило, неверное
имя или тип поля, лимит NULL, 0 и −1, бесконечный и неположительный срок,
`-1 year 361 days` со сдвигом вперёд. Отклонены бесконечные и поздний пороги,
маркер без порога, подмена маркера, смена лимита и замена 30 дней месяцем.

Проверены отказы для системной и служебной таблиц, view, foreign table,
секционирования, обеих сторон наследования, RLS, отзыва SELECT или DELETE,
правила и триггера DELETE, входящих FK с CASCADE, SET NULL и SET DEFAULT.
Самоссылочный каскад от (1,1) к свежей (2,3) также отклонён.
При временном удалении read mapping и переименовании таблицы и поля
с пробелами и кавычками удалено ровно две строки. Проба откатилась.
Прямой доступ runner к цели, конфигурации и внутренней функции закрыт.
Снимки обеих case_src и четырёх таблиц §7 совпали до и после вызовов.
Последовательность run_log при вызовах не продвигалась. Контрольную запись
журнала создаёт отдельно администратор стенда.

### Диагностика и повторы

Первые семь наборов проверяли установку с исходной версией 04
(Git blob `19c4194195ec27bfb8c8ccc089bd9e6d2d7e4a39`). Все завершились с кодом 0.
Затем в двух ручных пробах с ICU `und-u-ks-level2`, deterministic=false,
вызов с id `IN_RETENTION` и вызов с переведённым в верхний регистр маркером
неожиданно вернули по одному удалению. Обе транзакции откатили.
Выбор id теперь использует сортировку по умолчанию для базы, маркер сравнивается
с сортировкой C. Обе пробы включены в retention_batch и получили ожидаемые ошибки.
Исправлен также эталон времени в тесте. В America/Los_Angeles вычитание
30 календарных дней из 15 марта 2025 00:00 UTC дало 12 февраля 17:00 −08,
вычитание 720 часов дало правильное для UTC время 16:00 −08.

После исправления прошли retention_batch, retention_fixtures и access.
При обоих повторных init фикстур сохранились 24 конфигурации, 9 строк table_state,
2 строки row_state и 60 строк run_log. Остальные пять наборов проверяли
неизменённый путь загрузки и после исправления сортировки не повторялись.

После добавления четырёх проб ожидания повторён retention_batch, код 0.
Сессия управления держала ключ (4543564, 16591), тест наблюдал ожидающего
через pg_locks и pg_blocking_pids. Отключение, смена OID и лимит 0 дали отказ
с сохранением данных, при новом лимите 1 удалена только старейшая строка.
Автоматический порог в этом прогоне составил `2026-11-15 09:11:00.648064+00`.
После уточнения комментария о восстановлении настроек ещё раз выполнен
retention_batch, код 0, порог `2026-11-15 09:13:50.584918+00`.
После выхода восстановлены фикстуры. Оба запуска модульных тестов на итоговых
файлах также прошли. При повторении будут отличаться время, OID и номера попыток.

## Проверяемая версия после исправлений

Контрольные суммы SHA-256 установщика и изменённых исполняемых файлов.

```text
118e6a5fcf4c0fb42ab0a4d3579a23b5ded0ef5f626af1eb35164fad68303ad9  docker/postgres/init/sql/lab.sql
40e3273787e2cf4d5494ebd90ccceb5d2a0ae854e47d8f164c19ce144ae88db0  etl/sql/04_retention.sql
8a40768826e02c1c6a6c6bf6ea7420ef68fca510fa7b0e808bed19d4242f0d0b  tests/integration/access.py
4f72c9b3f5bac2a1815501922505e105cec4e8ecc9b6bb719e0d133db65771d5  tests/integration/keys.py
1e2201f5942c499693693b1f9894e47d1b9d2b8b728eb6571c34aadb2b188653  tests/integration/lab.py
54dd1d2cb41d45df528c22d850d0f85e830261720f7312fd9a27f1fa010a2ede  tests/integration/replace.py
04939709f8c3103ccdad0510120618bbfb011dd674b26087f49db22eca216491  tests/integration/retention_batch.py
33513c61ec8e2bb12d2cdbd97be4f0bade2a0ee8b7824e6683b9f43a86507ba6  tests/unit/test_replace.py
```
