# ТЗ: ядро ETL «Oracle ↔ PostgreSQL» + тестовый контур Docker

> **Единая точка входа.** Этот файл — самодостаточное техническое задание для агента-разработчика:
> других документов для работы не требуется. Все внешние ссылки — только справочные.
> Реальные потоки, таблицы и данные любой конкретной интеграции — **вне scope** этого ТЗ.
> Все имена таблиц, схем, ролей и данных в тестовом контуре — выдуманные, генерируются разработчиком.

---

## 1. Назначение

Разработать **ядро ETL** — универсальный, конфигурируемый движок переноса таблиц между Oracle и PostgreSQL
в обоих направлениях:

- **oracle2pg** (основное): Oracle → PostgreSQL через `oracle_fdw` (чтение из foreign tables);
- **pg2oracle** (обратное): PostgreSQL → Oracle через `oracle_fdw` (DML-запись в foreign tables).

Ядро оркестрируется Airflow. Поведение каждой таблицы задаётся **профилем в конфигурации**, а не кодом.
Ядро поставляется вместе с локальным тестовым контуром Docker Compose, на котором полностью
проверяется его работоспособность.

**Вне scope:** настройка реальных потоков, подключение реальных БД, CDC, flashback, партиционирование.

## 2. Задача агента

Ты — инженер данных. Разработай и полностью протестируй:

1. **Ядро SQL** — схема `etl`, таблицы метаданных, процедуры `etl.load` / `etl.retention` (PL/pgSQL).
2. **Обвязку** — генератор DDL, валидатор конфигов, YAML-конфигурацию, DAG factory для Airflow.
3. **Тестовый контур Docker** — Oracle 19c + PostgreSQL 17.5 (с `oracle_fdw`) + Airflow 2.9, с выдуманными тестовыми данными.
4. Прогони все сценарии приёмки (раздел 12) и зафиксируй результаты.

## 3. Принципы архитектуры

- **Вычисления — в PostgreSQL.** Фильтрация и watermark-условия pushdown'ятся в Oracle (литералами).
  Airflow только оркеструет — вызывает `etl.load` / `etl.retention`.
- **Поведение задаётся профилем таблицы** в конфиге (`etl.table_config` / YAML), не кодом.
- **Операции независимы:** `etl.load` (загрузка по профилю) и `etl.retention` (физическая чистка) — отдельные операции.
- **Атомарность — на уровне одной загрузки** (одна транзакция); retention — исключение (батчи с COMMIT).
- **Один код → много окружений.** Различия между окружениями — только YAML-конфиг и connections.
- **Ядро расширяемо конфигурацией, код меняется точечно; публичный API стабилен** (см. группу ФТ «Расширяемость»).

## 4. Стек и инструменты

| Компонент | Версия / примечание |
|---|---|
| PostgreSQL | 17.5 |
| Oracle | 19c (контур: образ `gvenzl/oracle-19c:19.3-slim`) |
| `oracle_fdw` | сборка из исходников (github.com/laurenz/oracle_fdw), Oracle instantclient 21 basiclite |
| Airflow | 2.9, LocalExecutor, Python 3.11 |
| Python | 3.11+ (обвязка: `psycopg2`/`psycopg`, PyYAML; в Airflow — PostgresHook) |
| Контур тестирования | Docker Compose (синтаксис совместим с Podman; команды `docker compose` / `podman compose`) |
| PL/pgSQL | динамический SQL, `format()` с `%I`/`%L` |

Имя FDW-сервера, имена схем, ролей и пользователей — **параметры контура/конфига**, не захардкоженные константы.

## 5. Профили загрузки

### 5.1. Оси режимов

| Ось | Значения |
|---|---|
| `direction` | `oracle2pg` (по умолчанию) \| `pg2oracle` |
| `load_mode` (чтение) | `incremental` (по `watermark_col`) \| `full` (полный снимок одним `SELECT`) |
| `write_mode` (запись) | `upsert` \| `diff_append` \| `generation` \| `append_only` \| `replace` |
| `delete_check_mode` (учёт удалений) | `full` \| `window` \| `by_hash` \| `generation` \| `none` |

### 5.2. Разрешённые комбинации — направление `oracle2pg`

| Профиль | load | write | delete_check | Ключ | История target |
|---|---|---|---|---|---|
| **State-incremental** | incremental | upsert | window / full / none | да | по политике |
| **State-full** | full | upsert | full / none | да | по политике |
| **History-diff** | full | diff_append | by_hash | нет | сохраняется |
| **History-generation** | full | generation | generation | нет | сохраняется |
| **Event-append** | incremental | append_only | none | нет | сохраняется |
| **State-replace** | full | replace | none | нет | уничтожается |

Условия применимости:

- **State-incremental / State-full** — есть ключ (PK или натуральный); нужен «текущий срез».
- **History-diff** — полный снимок возможен; нужны версии и учёт исчезновений; ключ не нужен.
- **History-generation** — полный снимок возможен; нужны поколения «на дату»; рост O(N × запуски).
- **Event-append** — только insert-only источники, без обновлений/удалений.
- **State-replace** — история не нужна; ключ не требуется; таблица небольшая; полная перезапись.
- **`delete_check_mode=none`** — режим «без очистки данных»: сверка удалений не выполняется
  (в т.ч. non-destructive full refresh: `load_mode=full` + `write_mode=upsert` + `delete_check=none` —
  только upsert, ничего не помечается и не удаляется).

### 5.3. Разрешённые комбинации — направление `pg2oracle`

| Профиль | load | write | delete_check | Ключ | Особенность |
|---|---|---|---|---|---|
| **State-incremental** | incremental | upsert | none | да | upsert = DELETE по ключам дельты + INSERT |
| **State-full** | full | upsert | none | да | non-destructive full refresh в Oracle |
| **Event-append** | incremental | append_only | none | нет | только insert-only источники |
| **State-replace** | full | replace | none | нет | replace = DELETE + INSERT |

Сверка удалений (`delete_check ≠ none`) и history-профили в обратном направлении **не поддерживаются**.

### 5.4. `diff_append` vs `append_only`

| | History-diff (`diff_append`) | Event-append (`append_only`) |
|---|---|---|
| Чтение | полный снимок | инкремент по watermark |
| Сравнение | с `etl.row_state` по `row_hash` | нет |
| Что пишем | только новые/изменённые версии | всё, что вернул источник |
| Удаления | видны (`by_hash`) | не видны |
| Идемпотентность | да | нет при повторной доставке (документировано) |
| Источник | может менять/удалять строки | только вставляет |

## 6. Функциональные требования (ФТ)

### Группа 1. Поведение профилей (oracle2pg)

- **ФТ-1.** Новые/изменённые строки источника применяются в target согласно профилю; операции
  идемпотентны при повторном запуске без изменений (кроме документированного поведения Event-append).
- **ФТ-2.** Профиль таблицы задаётся конфигом, не кодом.
- **ФТ-3.** Удаления обнаруживаются по `delete_check_mode` в рамках профиля.
- **ФТ-4.** Окно (`window`): по стабильной бизнес-дате, присутствующей в source и target;
  граница фиксируется на запуск **литералом** (pushdown-safe); не по `watermark_col`.
- **ФТ-5.** Soft-delete (State-профили): `is_deleted=true`, `deleted_at=CLOCK_TIMESTAMP()`.
- **ФТ-6.** Resurrect: `is_deleted=false`, `deleted_at=NULL` при возврате строки в дельте; в State-профилях
  со сверкой — и по снимку в пределах scope/окна.
- **ФТ-7.** History-профили и Event-append: история не удаляется — только `INSERT`, без `UPDATE`/`DELETE`/`TRUNCATE`.
- **ФТ-8.** History-diff (без PK): изменение определяется по `row_hash` (хэш всех колонок строки);
  сравнение с **последним** состоянием в `etl.row_state`, не со всей историей.
- **ФТ-9.** History-generation: каждая загрузка — новый `load_id` + `loaded_at`; «текущее» — view по `max(load_id)`.
- **ФТ-10.** Event-append — только insert-only источники; иначе нужен натуральный ключ или History-diff.
- **ФТ-11.** State-replace: атомарная замена содержимого target; читатель видит «до/после», без пустой таблицы
  в промежутке; история уничтожается.
- **ФТ-12.** Non-destructive full refresh (`full` + `upsert` + `none`): весь снимок применяется upsert'ом;
  `TRUNCATE`/`DELETE` и пометка отсутствующих не выполняются; лишние строки target сохраняются;
  в `run_log` фиксируется режим.

### Группа 2. Инкремент и watermark

- **ФТ-13.** Watermark/состояние хранится в `etl.table_state` (а не `MAX(col)` по target); удаления и retention его не откатывают.
- **ФТ-14.** `last_watermark IS NULL` (первый запуск) = полная загрузка с `1970-01-01`.
- **ФТ-15.** Watermark фиксируется в `etl.table_state` **только после успешного завершения** загрузки.
- **ФТ-16.** Граница дельты = `last_watermark − safety_lag` (конфигурируемое перекрытие, по умолчанию 5 минут):
  защита от строк, закоммиченных в источнике позже их чтения.
- **ФТ-17.** Единый снимок: `full` — один `SELECT`; `incremental` — максимум два чтения.
- **ФТ-18.** Дедупликация дельты по `key_cols` перед upsert (`DISTINCT ON` / `row_number`, свежая версия по
  `watermark_col`): защита от ошибки `ON CONFLICT DO UPDATE command cannot affect row a second time`
  при дублях ключа в дельте.

### Группа 3. Целевые таблицы и DDL

- **ФТ-19.** Для upsert (oracle2pg) target обязан иметь PK или UNIQUE-ограничение ровно по `key_cols`;
  ядро проверяет это в `pg_index`/`pg_constraint` перед загрузкой.
- **ФТ-20.** Служебные колонки target (`is_deleted boolean DEFAULT false`, `deleted_at timestamptz`,
  `load_id bigint`, `loaded_at timestamptz`, `row_hash text`) создаются генератором DDL (см. раздел 9).
- **ФТ-21.** `load_cols = NULL` → переносится пересечение колонок source/target минус служебные.

### Группа 4. Фильтры источника

- **ФТ-22.** Статические бизнес-фильтры — отдельные view (`oracle_filt.*`) поверх foreign tables;
  scope потока = view. Временное окно — параметр загрузки (литерал), не часть view.
- **ФТ-23.** Pushdown обязателен для watermark-условий и фильтров view: проверка `EXPLAIN (VERBOSE)`
  → в плане `Remote SQL` с условием; деградация до полной выгрузки — дефект.

### Группа 5. Транзакции и конкурентность

- **ФТ-24.** Атомарность одной загрузки: все изменения применяются одной транзакцией (retention — исключение).
- **ФТ-25.** Конкурентность: `pg_advisory_xact_lock(hashtext(id))` в начале загрузки + `max_active_runs=1` в Airflow.
- **ФТ-26.** Retention: только State-профили и только если задан `retention_interval`; отдельная операция,
  пакетное физическое удаление (`LOOP` + `LIMIT <batch>` + `COMMIT`), мягко удалённые строки — с grace-периодом.

### Группа 6. Конфигурирование и наблюдаемость

- **ФТ-27.** Конфигурация — YAML (base + оверрайды окружения); тот же состав полей, что у `etl.table_config`.
- **ФТ-28.** Разовый оверрайд без правки конфига:
  `etl.load(p_id text, p_load_mode text DEFAULT NULL, p_delete_check text DEFAULT NULL, p_direction text DEFAULT NULL)`
  — `NULL` = значение из конфига. В Airflow — ручной запуск DAG с `conf: {"load_mode": "...", "delete_check": "...", "direction": "..."}`.
- **ФТ-29.** Каждый запуск — запись в `etl.run_log` с профилем, счётчиками (`inserted`, `updated`,
  `soft_deleted`, `restored`, `new_versions`), `status`, `error`, временем начала/конца.
- **ФТ-30.** Ошибка загрузки: `run_log.status='error'`, `error` = сообщение, повторный `RAISE` наверх;
  watermark и данные target не изменяются (откат транзакции).

### Группа 7. Направление pg2oracle (PostgreSQL → Oracle)

- **ФТ-31.** `direction` задаётся конфигом (`etl.table_config.direction`, по умолчанию `oracle2pg`);
  разовый оверрайд — параметр `p_direction` (ФТ-28).
- **ФТ-32.** Для pg2oracle разрешены только комбинации из раздела 5.3 (upsert / append_only / replace,
  все с `delete_check=none`); остальные — ошибка валидации.
- **ФТ-33.** Upsert в pg2oracle: `DELETE` из foreign table по ключам дельты + `INSERT` дельты, в одной
  транзакции. `ON CONFLICT` на foreign tables недоступен в PostgreSQL — это архитектурное ограничение,
  обходится двухшаговой схемой.
- **ФТ-34.** Replace в pg2oracle: `DELETE` всех строк foreign table + `INSERT` снимка, одной транзакцией
  (`TRUNCATE` на foreign tables oracle_fdw не поддерживается).
- **ФТ-35.** Для pg2oracle: target обязан быть foreign table; для upsert `key_cols` обязательны и существуют
  в target; уникальность ключа гарантируется Oracle-стороней (у foreign tables нет локальных индексов —
  ядро не проверяет PK/UNIQUE, выводит предупреждение в run_log при загрузке).
- **ФТ-36.** Единая инфраструктура для обоих направлений: `etl.table_state` (watermark), `etl.run_log`,
  advisory lock, `safety_lag`, NULL-watermark (ФТ-14), дедуп дельты (ФТ-18) — без дублирования.
- **ФТ-37.** Транзакционность pg2oracle: `COMMIT`/`ROLLBACK` PG-транзакции распространяется на DML в Oracle
  через oracle_fdw; ошибка в середине загрузки оставляет Oracle-приёмник без изменений.
- **ФТ-38.** Ограничение производительности: запись через oracle_fdw — построчная; большие объёмы — вне
  scope ядра (задокументировать в README).

### Группа 8. Расширяемость и стабильность интерфейса

- **ФТ-39.** Новый поток — только конфиг: добавление таблицы в YAML → поток работает, код ядра не меняется.
- **ФТ-40.** Новый профиль — точечная правка: единая точка ветвления (dispatcher) в `etl.load` + одна
  новая ветка; существующие ветки не затрагиваются.
- **ФТ-41.** Стабильный публичный API: сигнатуры `etl.load` / `etl.retention` расширяются только
  опциональными параметрами со `DEFAULT` в конце списка; переименование/удаление параметров запрещено
  (вызовы из Airflow/скриптов не должны ломаться).
- **ФТ-42.** Расширение `etl.table_config`: новые колонки только с `DEFAULT` (существующие потоки не
  затрагиваются); переименование/удаление колонок запрещено.
- **ФТ-43.** DDL ядра идемпотентен: повторное применение init/миграций не разрушает данные и состояние.

## 7. Модель данных ядра

```sql
CREATE TABLE etl.table_config (
  id text PRIMARY KEY,
  direction text NOT NULL DEFAULT 'oracle2pg',    -- oracle2pg | pg2oracle
  source regclass NOT NULL,                       -- oracle2pg: view/foreign table; pg2oracle: локальная таблица PG
  target regclass NOT NULL,                       -- oracle2pg: локальная таблица PG; pg2oracle: foreign table
  profile text NOT NULL,                          -- State-incremental | State-full | History-diff | History-generation | Event-append | State-replace
  key_cols text[],                                -- обязательно для upsert
  load_mode text NOT NULL,                        -- incremental | full
  write_mode text NOT NULL,                       -- upsert | diff_append | generation | append_only | replace
  delete_check_mode text NOT NULL,                -- full | window | by_hash | generation | none
  watermark_col text,
  safety_lag interval DEFAULT '5 minutes',
  load_cols text[],                               -- NULL = пересечение колонок source/target минус служебные
  window_col text,
  window_interval interval,
  row_hash boolean NOT NULL DEFAULT false,
  soft_delete_col text DEFAULT 'is_deleted',
  deleted_at_col text DEFAULT 'deleted_at',
  retention_col text,
  retention_interval interval,
  retention_batch int DEFAULT 10000,
  enabled boolean NOT NULL DEFAULT true
);

CREATE TABLE etl.table_state (
  id text PRIMARY KEY,
  last_watermark timestamp,
  last_load_id bigint,
  last_run_id bigint,
  updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE etl.row_state (                      -- только History-diff
  id text NOT NULL,
  row_hash text NOT NULL,
  first_seen_load bigint,
  last_seen_load bigint,
  PRIMARY KEY (id, row_hash)
);

CREATE TABLE etl.run_log (
  run_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  id text,
  profile text,
  direction text,
  started_at timestamptz,
  finished_at timestamptz,
  inserted bigint,
  updated bigint,
  soft_deleted bigint,
  restored bigint,
  new_versions bigint,
  status text,                                    -- running | ok | error
  error text
);
```

Служебные колонки target (создаются генератором DDL, раздел 9): `is_deleted boolean NOT NULL DEFAULT false`,
`deleted_at timestamptz`, `load_id bigint`, `loaded_at timestamptz`, `row_hash text` — состав зависит от профиля.

## 8. Операции ядра

### 8.1. `etl.load` — сигнатура и каркас

```sql
etl.load(p_id text,
         p_load_mode text DEFAULT NULL,
         p_delete_check text DEFAULT NULL,
         p_direction text DEFAULT NULL)   -- NULL = из конфига
```

Каркас (порядок обязателен):

1. `PERFORM pg_advisory_xact_lock(hashtext(p_id))` — защита от наложения.
2. Чтение конфига и валидация (см. 8.2).
3. `INSERT INTO etl.run_log (...) VALUES (..., status='running')`; запомнить `run_id`.
4. Ветвление: **сначала по direction, затем по профилю** (алгоритмы — 8.3, 8.4).
5. Обновление `etl.table_state` (`last_watermark`, `last_run_id`) — только после успеха ветки.
6. `UPDATE etl.run_log SET status='ok', finished_at=now(), счётчики`.
7. `EXCEPTION` → `UPDATE etl.run_log SET status='error', error=<<сообщение>>`; повторный `RAISE`.

### 8.2. Валидации (до ветвления)

- Конфиг с `p_id` существует; `enabled=true`.
- `direction` ∈ {`oracle2pg`, `pg2oracle`}; `profile` — разрешённая комбинация осей для направления (5.2 / 5.3).
- `load_mode=incremental` → `watermark_col` задан и существует в source.
- **oracle2pg**, write=upsert → `key_cols` не пусты; в target есть PK/UNIQUE ровно по этому набору колонок.
- **pg2oracle** → target является foreign table (`pg_foreign_table`); write=upsert → `key_cols` не пусты,
  колонки существуют в source и target; предупреждение про отсутствие локального PK/UNIQUE (ФТ-35).
- `delete_check=window` → `window_col` и `window_interval` заданы.

### 8.3. Ветки oracle2pg

- **State-incremental:** дельта `watermark > last_watermark − safety_lag` (NULL → `1970-01-01`), pushdown-литерал;
  дедуп по `key_cols` (ФТ-18); `INSERT ... ON CONFLICT (key_cols) DO UPDATE SET ... EXCLUDED` +
  `is_deleted=false, deleted_at=NULL` (resurrect); при `delete_check ≠ none` — сверка удалений
  (`full` — вся таблица, `window` — в пределах окна литеральной границей) + восстановление вернувшихся.
- **State-full:** снимок одним `SELECT` → staging (временная таблица); в одной транзакции: upsert из staging +
  пометка отсутствующих (`is_deleted=true`) + восстановление; вариант `none` — только upsert (ФТ-12).
- **History-diff:** снимок → staging с `row_hash = md5(row(...)::text)`; `INSERT` версий, чьих хэшей нет в
  `etl.row_state`; исчезнувшие — фиксация в `row_state` (последний `last_seen_load`); обновление `last_seen_load`.
- **History-generation:** `INSERT` снимка с новым `load_id` (из `etl.table_state.last_load_id + 1`) и `loaded_at`;
  «текущее» — view `max(load_id)`; ничего не удаляется и не обновляется.
- **Event-append:** `INSERT` дельты по watermark; без сравнения и дедупа; повторная доставка → дубли (документировано).
- **State-replace:** staging → `TRUNCATE target; INSERT ... SELECT FROM staging` в одной транзакции
  (или staging + swap через `ALTER TABLE ... RENAME` — короткая блокировка).

### 8.4. Ветки pg2oracle (все записи — через foreign table)

- **upsert (incremental):** дельта из локальной PG-таблицы по `watermark − safety_lag`; дедуп по `key_cols`;
  подсчёт существующих ключей; `DELETE FROM <ft> WHERE (key_cols) IN (SELECT ... FROM дельта)`;
  `INSERT INTO <ft> (load_cols) SELECT ... FROM дельта`; одна транзакция; фиксация watermark.
- **upsert (full):** то же без watermark-условия (снимок целиком; `none` — non-destructive).
- **append_only:** `INSERT INTO <ft> SELECT ... FROM дельты`; фиксация watermark.
- **replace:** `DELETE FROM <ft>` (все строки) + `INSERT` снимка; одна транзакция.

### 8.5. `etl.retention(p_id)`

Только State-профили и только при заданном `retention_interval` (иначе — ошибка валидации):

```sql
LOOP
  DELETE FROM target WHERE ctid IN (
    SELECT ctid FROM target
     WHERE <retention_col> < now() - <retention_interval>
        OR (<soft_delete_col> AND <deleted_at_col> < now() - <grace>)
     LIMIT <retention_batch>);
  EXIT WHEN NOT FOUND;
  COMMIT;
END LOOP;
```

## 9. Обвязка

| Инструмент | Назначение |
|---|---|
| `etl/scripts/generate_ddl.py` | DDL target-таблиц для oracle2pg: по описанию foreign table (`information_schema`) + профиль/ключ: PK/UNIQUE по `key_cols`, служебные колонки по профилю, `load_cols`. Для pg2oracle DDL Oracle-приёмников **не генерирует** (создаются вне ядра). |
| `etl/scripts/check.py` | Сверка YAML ↔ `etl.table_config` ↔ source/target: существование, состав колонок, watermark, ключи; для oracle2pg — PK/UNIQUE target; для pg2oracle — target является foreign table; проверка pushdown: `EXPLAIN (VERBOSE)` → `Remote SQL` содержит watermark-условие. |
| `etl/config/integrations.base.yaml` + `etl/config/envs/<env>.yaml` | Перечень потоков (поля = колонки `etl.table_config`), расписания, connections; base + оверрайды окружения. |
| `etl/dags/factory.py` | DAG factory: DAG `etl_load_<id>` на поток; расписание из YAML; `max_active_runs=1`, `catchup=False`, `retries=2`, TZ из конфига; поддержка ручного запуска с `conf`-оверрайдами (ФТ-28); вызов `CALL etl.load(...)` через PostgresHook. Ночной DAG `etl_retention` для потоков с retention. |

Пример записи YAML (имена выдуманные):

```yaml
- id: demo_contact
  direction: oracle2pg
  source: oracle_filt.demo_contact_v
  target: app_schema.demo_contact_mv
  profile: State-incremental
  key_cols: [contact_id]
  watermark_col: last_update_date
  safety_lag: "5 minutes"

- id: demo_events_out
  direction: pg2oracle
  source: app_schema.demo_event_out
  target: ft_demo_event_in
  profile: Event-append
  watermark_col: created_at
  safety_lag: "5 minutes"
```

## 10. Структура артефактов

```
etl/
  sql/
    01_schema.sql              -- схема etl, роли, DDL раздела 7
    02_load_oracle2pg.sql      -- etl.load: каркас + ветки oracle2pg
    03_load_pg2oracle.sql      -- etl.load: ветки pg2oracle (вызываются из общего dispatcher)
    04_retention.sql           -- etl.retention
  scripts/
    generate_ddl.py
    check.py
  config/
    integrations.base.yaml
    envs/<env>.yaml
  dags/
    factory.py
docker/
  docker-compose.yml
  Dockerfile.pg               -- multi-stage: postgres:17.5 + сборка oracle_fdw + instantclient
  oracle/init/*.sql           -- тестовые пользователи и данные Oracle (выдуманные)
  postgres/init/*.sql         -- роли, схемы, FDW, foreign tables, view, тестовые источники PG
etl/README.md                 -- как поднять контур, инициализировать, прогнать тесты
```

## 11. Тестовый контур Docker

### 11.1. Сервисы (docker-compose.yml)

- **oracle** — `gvenzl/oracle-19c:19.3-slim`, порт 1521, healthcheck, том `./oracle/init`.
- **postgres** — сборка из `Dockerfile.pg`: stage 1 — `postgres:17.5` + `postgresql-server-dev-17` +
  Oracle instantclient 21 basiclite + сборка `oracle_fdw`; stage 2 — чистый `postgres:17.5` + расширение;
  порт 5432, том `./postgres/init`.
- **airflow** — `apache/airflow:2.9.x` (Python 3.11), LocalExecutor, `depends_on: postgres`,
  volume `../etl/dags:/opt/airflow/dags`, init (db, user), webserver + scheduler.

### 11.2. Инициализация Oracle (выдуманные объекты)

- Read-only пользователь (только `SELECT` на тестовые схемы-источники) — для user mapping чтения.
- Write-пользователь (`INSERT`, `DELETE` на таблицы-приёмники) — для user mapping записи.
- Таблицы-источники, покрывающие все профили oracle2pg: с PK + watermark-колонкой (State);
  без PK (History-diff); insert-only с watermark (Event-append); маленькая справочная (State-replace).
- Таблицы-приёмники для pg2oracle: с PK/UNIQUE по ключу (upsert), произвольные (append/replace).
- Генерация данных: 10–50 тыс. строк с разбросом watermark; дубли ключей с разными watermark;
  строки с watermark внутри `safety_lag` («поздние коммиты»); строки под удаление и возврат.
- Все скрипты идемпотентны (ФТ-43).

### 11.3. Инициализация PostgreSQL

- Роли: `etl_owner` (владелец объектов `etl.*`), `etl_runner` (только `EXECUTE` на `etl.load`/`etl.retention`),
  роль-владелец схем-приёмников.
- Схемы: `etl`, схема-приёмник (например `app_schema`), `oracle_filt`.
- `CREATE EXTENSION oracle_fdw`; `CREATE SERVER` (имя — параметр контура) + user mappings
  (read — read-only пользователь, write — write-пользователь).
- Foreign tables на Oracle-источники (oracle2pg) и Oracle-приёмники (pg2oracle); имена колонок 1:1.
- View `oracle_filt.*` со статическим бизнес-фильтром поверх foreign tables.
- Локальные тестовые PG-таблицы-источники для pg2oracle (PK, watermark, данные).

## 12. Сценарии приёмки

### Направление oracle2pg

| # | Сценарий | Ожидание |
|---|---|---|
| 1 | State-incremental + `none` | вставка+обновление применены; повторный запуск — 0 изменений; строка, удалённая в Oracle, в PG не тронута |
| 2 | State-incremental + `full` | soft-delete отсутствующих (`is_deleted=true`, `deleted_at`); возврат строки → resurrect |
| 3 | State-incremental + `window` | помечаются только удаления в пределах окна |
| 4 | Дедуп дельты | две версии одного ключа в дельте → взята свежая по watermark, ошибки нет (ФТ-18) |
| 5 | safety_lag | строка с watermark внутри лага подтягивается, не теряется (ФТ-16) |
| 6 | Первый запуск | NULL-watermark → полная загрузка с 1970-01-01 (ФТ-14) |
| 7 | State-full + `none` | полный upsert без пометок и удалений (ФТ-12) |
| 8 | History-diff | изменение → новая версия (`row_hash`); возврат старых значений → ещё версия; исчезновение → отражено в `row_state` |
| 9 | History-generation | две загрузки → два `load_id`; view `max(load_id)` = текущее |
| 10 | Event-append | дописаны только новые события; повторная доставка → дубль (документировано) |
| 11 | State-replace | атомарная подмена; «пустой» таблицы в промежутке нет |
| 12 | retention | физически удаляются только строки за границей; батчи работают |
| 13 | Конкурентность | два параллельных `etl.load` одного id — второй блокируется advisory lock |
| 14 | Pushdown | `EXPLAIN (VERBOSE)`: фильтр watermark в `Remote SQL` |
| 15 | Airflow | DAG'и из YAML; ручной запуск с conf-оверрайдами; `max_active_runs=1` |
| 16 | Новый поток через конфиг | добавление тестового потока в YAML → поток работает, код ядра не менялся (ФТ-39) |

### Направление pg2oracle

| # | Сценарий | Ожидание |
|---|---|---|
| 17 | upsert + повторный запуск | новые/изменённые строки PG-источника применены в Oracle (DELETE+INSERT); повторный запуск — 0 изменений |
| 18 | upsert: дедуп дельты | две версии одного ключа в дельте → взята свежая, дублей в Oracle нет (ФТ-18) |
| 19 | append_only + повторная доставка | дописаны только новые события; повторная доставка → дубль (документировано) |
| 20 | replace | таблица Oracle = снимок PG-источника; атомарность (в одной транзакции) |
| 21 | safety_lag / NULL-watermark | первая загрузка полная; строки в пределах лага не теряются |
| 22 | Конкурентность + счётчики | advisory lock на тот же id; счётчики `inserted`/`updated` в `run_log` корректны |
| 23 | Откат при ошибке | ошибка в середине загрузки → ROLLBACK, Oracle-приёмник не изменился (ФТ-37) |

## 13. Критерии приёмки

- `docker compose up -d` поднимает контур с одного раза; init-скрипты идемпотентны.
- Все 23 сценария пройдены; по каждому — фактические счётчики `etl.run_log` в отчёте.
- `check.py` и `generate_ddl.py` отрабатывают без ошибок.
- Сценарий 16 подтверждает ФТ-39 (новый поток — только конфиг).
- `etl/README.md`: как поднять контур, инициализировать, прогнать тесты; задокументированы
  ограничения pg2oracle (построчная запись, ФТ-38).

## 14. Конвенции и ограничения

**Конвенции кода:**
- PL/pgSQL: динамический SQL — только `format()` с `%I`/`%L`; параметры процедур — префикс `p_`,
  локальные переменные — `v_`; комментарии на русском; ошибки — `RAISE` с контекстом.
- Все новые файлы — UTF-8.
- Пароли только тестовые, явно помеченные как тестовые; реальных секретов не хранить.

**Безопасность:**
- Read-mapping в Oracle — только `SELECT` на схемы-источники; write-mapping — только
  `INSERT`/`DELETE` на таблицы-приёмники.
- `etl_runner` — только `EXECUTE` на процедуры ядра; без `GRANT ... TO public`;
  FDW-объекты недоступны прикладным ролям.

**Ограничения (принятые):**
- Без CDC и flashback; без партиционирования.
- pg2oracle: построчная запись через oracle_fdw; `ON CONFLICT` и `TRUNCATE` на foreign tables
  недоступны (обход — ФТ-33/ФТ-34); крупные объёмы — вне scope (ФТ-38).
- Foreign tables создаются вручную/init-скриптами (или `IMPORT FOREIGN SCHEMA`), имена колонок 1:1 с Oracle.
- Реальные таблицы и данные любого конкретного проекта в контуре не использовать.
