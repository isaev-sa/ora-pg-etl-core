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
