# Р6.1 · Фикстуры истории · 15 декабря 2026

[План Р6](../../docs/implementation-plan.md#чек-лист-р6--история-oracle--postgresql) ·
[Наборы и условия запуска](../../etl/README.md#фикстуры-history--р61) ·
[Интеграционная проверка](../integration/history_fixtures.py)

База — `83679643a89947ef62ecb94934c4999ce2302c8b`. Проверены объекты стенда
и прямые INSERT от владельца ядра. Сценарии 08 и 09 остаются открытыми.
Диспетчер, публичные процедуры и метаданные ядра по §7 не менялись.

## Стенды

Docker Compose 2.15.1 принял варианты 19c и XE. Локального образа 19c нет.
Запрос `docker manifest inspect container-registry.oracle.com/database/enterprise:19.3.0.0`
вернул `unauthorized: authentication required`. Старт и тесты на **19c пропущены**.
Podman и podman-compose не установлены. Использованы готовые образы без пересборки.

На новых томах `etlr61b1d4` все три сервиса стали healthy. Версии в контуре
XE — Oracle 21.3.0.0.0, PostgreSQL 17.5, oracle_fdw 2.7.0, Instant Client 21.13.
До ручного init в table_config было 22 строки, включены 6. В table_state,
row_state, run_log и обеих новых целях по нулю строк. В history_src были
`leaf` и `stone`. Оба новых потока отключены, читают `src61.history_src`
и ссылаются на разные таблицы схемы `lab61`.

Для повтора из корня выберите новое имя проекта и свободные порты.
Скрипты меняют данные и настройки выделенного стенда. Запускайте их по одному.

```bash
set -e
python3 -m unittest discover -s tests/unit -v
cd docker
docker compose config -q
set -a
. ./xe.env.example
set +a
export COMPOSE_PROJECT_NAME=etlr61b1d4 ORA_PORT=15611 PG_PORT=25611 AF_PORT=18611
export APP_SCHEMA=lab61 READ_SCHEMA=src61 WRITE_SCHEMA=dst61 FILTER_SCHEMA=flt61
export READ_SERVER=read61 WRITE_SERVER=write61
export LAB_OWNER=DEMO61 LAB_READER=READER61 LAB_WRITER=WRITER61
export TMPDIR="$(mktemp -d)"
docker compose config -q
docker compose up -d --no-build --wait
docker compose ps
for suite in servers fixtures relations integrity transactions keys concurrency \
             full_oracle replace events incremental full_pg delta dispatch access history_fixtures
do
    python3 -u "../tests/integration/$suite.py" --xe
done
```

## Обновление Р5

Для отдельного проекта `etlup61b1d4` взяты каталоги docker, etl/sql, etl/dags
и tests/integration из `git archive 8367964`. Порты Oracle, PostgreSQL и Airflow
соответственно 15612, 25612 и 18612. После чистого старта Р5 изменён лаг
`out_case` на девять минут, добавлены состояние, запись row_state и запись
об ошибке с id `upgrade`. Oracle history_src очищена и зафиксирована.
В копии заменён только `docker/postgres/init/sql/lab.sql` на версию Р6.1.
На тех же томах запущен `lab.prepare(True)` из рабочей копии с проверкой
смонтированных файлов и повтором обоих init.

Сравнение полных строк через `fixtures.snapshot` подтвердило сохранение всех
20 прежних конфигураций, в том числе изменённой. Добавились ровно две новые.
В каждой из трёх остальных таблиц §7 сохранилась одна строка. Совпали все
10 000 строк локальной state_src и одна строка catalog_dst. Локальная
event_dst и Oracle history_src остались пустыми.

## Данные и права на XE

- В обоих потоках подтверждены oracle2pg, full, NULL для ключей, watermark
  и load_cols, пересечение `label`. Для diff получены diff_append, by_hash
  и row_hash=true. Для generation получены generation на обеих осях и false.
  Владелец целей — APP_OWNER. Проверены типы и NOT NULL служебных колонок.
- У ETL_OWNER на каждой цели только INSERT и MAINTAIN. В `pg_locks` получен
  ShareRowExclusiveLock, при временном отзыве MAINTAIN получен отказ на обеих
  таблицах. До и после init проверены права PUBLIC, runner и владельца
  прикладной схемы, включая отсутствие доступа к FDW и mappings.
- В SQL*Plus и через FDW совпали A,B → A,B → A,C → A → A,B, отдельные
  B и D, две A, два NULL с A, пустой набор и `valid`, `reject`.
  Для case_src при `load_cols=ARRAY['label']` изменён только id с 1 на 2.
  Остались region_id=6, label=A и время 2025-03-01 12:00:00.
- Прямой INSERT в diff сохранил A с одним и тем же тестовым хэшем `same`
  при load_id 1 и 3. В generation сохранились две одинаковые строки с
  NULL при load_id 1. Время для 1 и 3 соответственно 1 и 3 марта 2025
  в 00:00 UTC. Вставка из источника с `reject` нарушила ограничения
  `history_diff_label` и `history_generation_label` в отдельных пробах.
  Независимое чтение после каждого отказа показало обе прежние строки.
- В первом прогоне проверки чтения цели `json_build_array(t.*)` вернул
  вложенный объект, и Python остановился с `TypeError: unhashable type: 'dict'`.
  После явного перечисления колонок тест пройден повторно.

### Повторный init на обновлённых томах

Для diff временно установлены case_src и явный список полей, для generation
изменён enabled. В трёх таблицах состояния и журнала к данным обновления
добавлены маркеры проверки. До и после каждого init совпали все поля и
кратности строк восьми наборов.

| Наборы | Заполненные, до и после | Пустые источники и цели, до и после |
|---|---|---|
| Oracle history_src и case_src | 2 и 1 | 0 и 0 |
| history_diff_dst и history_generation_dst | 2 и 2 | 0 и 0 |
| table_config, table_state, row_state, run_log | 22, 2, 2, 2 | 22, 2, 2, 2 |

Проверка прошла как при исходно пустой history_src, так и с `leaf`, `stone`.
После очистки тестовых маркеров все четыре таблицы §7 совпали с исходными.
В дополнительной пробе внесена строка `saved` с load_id=7. Запуск скрипта
остановился с сообщением «Нужна пустая history_diff_dst». Все восемь наборов
сохранились, включая эту строку.

В двух отдельных транзакциях временно включён каждый новый поток и вызван
`etl.load` от runner. В обоих случаях получен отказ «неподдерживаемые параметры»
с соответствующими осями. Значения last_value и is_called последовательности
журнала до и после — 5 и true. До записи running дело не дошло.

## Регрессия

На хосте с Python 3.10.12 и в образе Airflow 2.9.3 с Python 3.11.9
пройдены по 19 модульных тестов без пропусков. Два новых теста проверили
обнаружение потери дубля при чтении SQL*Plus и FDW, подмены хэша,
изменения кратности поколения и заполнения пустого источника при init.
Для запуска в образе использована [команда Р5.10](stage5.md#стенды-и-воспроизведение).

На чистом проекте `servers` сверил по каталогам шесть источников и четыре
приёмника Oracle, выдачи, порядок полей и ключи FDW. Подмена сервера, пользователя,
таблицы, порядка колонок или ключа привела к ожидаемому отказу. В `fixtures`
прошла сверка 11 наборов case_src и 18 полных наборов до и после init
с заполненными и пустыми целями Р5. В `concurrency` выполнены 32 опыта
с общим OID цели и завершением первой транзакции через COMMIT либо ROLLBACK.

Все 15 наборов Р1–Р5 из цикла выше завершились с кодом 0. В 101 у
State-full на Oracle получены 1 вставка и 1 обновление, физически один
DELETE и два INSERT. В 102 повтор прошёл без DML. В 128 и 130 получены
ожидаемые отказы positive_id в PostgreSQL и ORA-02290 в Oracle. После
отката в целях остались соответственно ключи 80, 81 и 90, 91.
В 153 и 154 после пустой дельты в каждой цели Event осталось по 29 строк.
В 158 и 159 у State-incremental по одной вставке и одному обновлению,
повторы 160 и 161 дали четыре нуля. Диспетчер отклонил 25 проб до running.
Тест прав обнаружил обе временные лишние выдачи и подтвердил контракт после init.

Затем в том же проекте прошёл `history_fixtures`. На обоих повторах init
совпали 22 конфигурации, 15 состояний, 2 записи row_state и 130 строк
журнала с учётом временных маркеров. После очистки остались 22 конфигурации
(6 включены), 14 состояний, одна запись row_state и 129 записей журнала
(106 ok и 23 error из отрицательных проб). Нет running и записей с
finished_at раньше started_at. Обе цели History пусты, в history_src
восстановлены `leaf` и `stone`.
