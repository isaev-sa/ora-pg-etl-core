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

Airflow запускает каждый поток по собственному расписанию. Профиль и расписание задаются в конфигурации.
В первой версии для обоих направлений обязателен профиль `State-replace` для атомарной полной перезагрузки.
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
- `etl.load` выполняет одну загрузку в одной транзакции. Опциональная `etl.retention` удаляет данные
  по сроку хранения отдельными транзакциями по батчам.
- **Один код → много окружений.** Различия между окружениями — только YAML-конфиг и connections.
- **Ядро расширяемо конфигурацией, код меняется точечно; публичный API стабилен** (см. группу ФТ «Расширяемость»).

## 4. Стек и инструменты

| Компонент | Версия / примечание |
|---|---|
| PostgreSQL | 17.5 |
| Oracle | 19c, образ `container-registry.oracle.com/database/enterprise:19.3.0.0` для тестового контура |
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
| `delete_check_mode` (учёт удалений) | `by_hash` \| `generation` \| `none` |

### 5.2. Разрешённые комбинации — направление `oracle2pg`

| Профиль | load | write | delete_check | Ключ | История target |
|---|---|---|---|---|---|
| **State-incremental** | incremental | upsert | none | да | не ведётся |
| **State-full** | full | upsert | none | да | не ведётся |
| **History-diff** | full | diff_append | by_hash | нет | сохраняется |
| **History-generation** | full | generation | generation | нет | сохраняется |
| **Event-append** | incremental | append_only | none | нет | сохраняется |
| **State-replace** | full | replace | none | нет | только загруженный снимок |

Условия применимости:

- **State-incremental / State-full** обновляют данные по ключу. Строки, отсутствующие в источнике, сохраняются в приёмнике.
- **History-diff** — полный снимок возможен; нужны версии и учёт исчезновений; ключ не нужен.
- **History-generation** — полный снимок возможен; нужны поколения «на дату»; рост O(N × запуски).
- **Event-append** — только insert-only источники, без обновлений/удалений.
- **State-replace** заменяет все строки в существующей таблице одним снимком. Параметр `key_cols` для этого профиля необязателен.
- `delete_check_mode=none` отключает сверку отсутствующих строк. Полная замена при `write_mode=replace`
  выполняется по ФТ-11.

### 5.3. Разрешённые комбинации — направление `pg2oracle`

| Профиль | load | write | delete_check | Ключ приёмника | Особенность |
|---|---|---|---|---|---|
| **State-incremental** | incremental | upsert | none | PK Oracle и `key_cols` | upsert = DELETE по ключам изменённых строк + INSERT |
| **State-full** | full | upsert | none | PK Oracle и `key_cols` | строки вне снимка сохраняются |
| **Event-append** | incremental | append_only | none | нет | только insert-only источники |
| **State-replace** | full | replace | none | PK Oracle | `DELETE` всех строк + `INSERT` снимка |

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

### Группа 1. Поведение профилей

- **ФТ-1.** Профиль определяет, как применяются новые и изменённые строки. `State-incremental`, `State-full`
  и `History-diff` при повторной загрузке тех же данных оставляют строки приёмника неизменными.
  Повторный запуск `State-replace` с тем же снимком даёт то же содержимое переносимых колонок и заново
  учитывает фактически удалённые и вставленные строки.
  Поведение `History-generation` и `Event-append` определено в ФТ-9 и ФТ-10.
- **ФТ-2.** Профиль таблицы задаётся конфигом, не кодом.
- **ФТ-3.** `State-incremental` и `State-full` сохраняют в приёмнике строки, отсутствующие в источнике.
  `History-diff` отражает исчезновение строк в `etl.row_state`, сохраняя загруженные версии.
- **ФТ-7.** History-профили и Event-append: история не удаляется — только `INSERT`, без `UPDATE`/`DELETE`/`TRUNCATE`.
- **ФТ-8.** History-diff (без PK): изменение определяется по `row_hash` (хэш всех колонок строки);
  сравнение с **последним** состоянием в `etl.row_state`, не со всей историей.
- **ФТ-9.** History-generation: каждая загрузка — новый `load_id` + `loaded_at`; «текущее» — view по `max(load_id)`.
- **ФТ-10.** `Event-append` применяется к insert-only источникам. Повторная доставка той же строки создаёт дубль.
- **ФТ-11.** `State-replace` обязателен в обоих направлениях. Ядро одним `SELECT` читает полный снимок
  источника во временную таблицу в PostgreSQL, выполняет `DELETE` всех строк существующего приёмника
  и вставляет снимок по списку `load_cols` (ФТ-21). Все три шага входят в одну транзакцию загрузки.
  Успешный пустой снимок очищает приёмник.
  Ошибка чтения или вставки до фиксации сохраняет прежние данные. Снимок читателя, открытый до коммита,
  видит прежний набор строк. Снимок, открытый после коммита, видит новый набор целиком.
  Для приёмника Oracle граница гарантии описана в ФТ-37.
- **ФТ-12.** `State-full` применяет весь снимок через upsert и сохраняет строки приёмника, отсутствующие
  в источнике. Режим фиксируется в `run_log`.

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
- **ФТ-20.** Генератор DDL создаёт служебные колонки исторических профилей `load_id bigint`,
  `loaded_at timestamptz` и `row_hash text` согласно профилю (см. раздел 9).
- **ФТ-21.** `load_cols = NULL` → переносится пересечение колонок source/target минус служебные.

### Группа 4. Фильтры источника

- **ФТ-22.** Статические бизнес-фильтры задаются представлениями `oracle_filt.*` поверх foreign tables.
  Представление определяет набор строк источника для потока. Граница дельты по watermark задаётся литералом.
- **ФТ-23.** Для watermark-условий и фильтров представлений обязателен pushdown. В выводе `EXPLAIN`
  предикат должен присутствовать в поле `Oracle query`. Передача всей таблицы для локальной фильтрации считается дефектом.

### Группа 5. Транзакции и конкурентность

- **ФТ-24.** Изменения одной загрузки выполняются в одной транзакции. Для `pg2oracle` действуют условия ФТ-37.
- **ФТ-25.** Ядро берёт транзакционную advisory-блокировку PostgreSQL по OID объекта `target` до чтения
  состояния потока и снимка. Потоки с разными `id` и общим приёмником выполняют запись последовательно.
  Для одного физического Oracle-приёмника, который обслуживает ядро, все потоки используют одну foreign table.
  Гарантия полного снимка предполагает, что ядро управляет записью в приёмник. В Airflow каждый DAG имеет `max_active_runs=1`.
- **ФТ-26.** `etl.retention` опционально удаляет строки по сроку хранения из локальных PostgreSQL-приёмников
  профилей `State-incremental` и `State-full`. Для включения операции требуются `retention_col` и
  `retention_interval`. Каждая порция фиксируется в отдельной транзакции и использует блокировку по ФТ-25.

### Группа 6. Конфигурирование и наблюдаемость

- **ФТ-27.** YAML состоит из базовой конфигурации и оверрайдов окружения. Помимо полей `etl.table_config`,
  для каждого потока задаются `schedule` (cron) и `timezone` (часовой пояс IANA). Airflow создаёт отдельный
  DAG для каждого потока и планирует его независимо по этим полям.
- **ФТ-28.** Разовый оверрайд задаётся параметрами процедуры
  `etl.load(p_id text, p_load_mode text DEFAULT NULL, p_delete_check text DEFAULT NULL, p_direction text DEFAULT NULL)`.
  При `NULL` используется значение из конфигурации. `p_delete_check` принимает `none`, `by_hash` или
  `generation` согласно матрице профилей. Для ручного запуска Airflow использует ключи `load_mode`,
  `delete_check` и `direction` в `conf`. Итоговая комбинация валидируется до изменения данных.
- **ФТ-29.** `etl.run_log` содержит профиль, направление, счётчики `inserted`, `updated`, `deleted` и
  `new_versions`, статус, сообщение об ошибке и время начала и окончания попытки. `State-replace`
  учитывает фактически удалённые и вставленные строки в `deleted` и `inserted`. Для upsert `inserted`
  и `updated` отражают добавленные и изменённые строки, включая логические обновления при `DELETE` + `INSERT`.
- **ФТ-30.** `etl.load` записывает успешный результат в транзакции загрузки и передаёт ошибку вызывающей
  стороне. При подтверждённом откате Airflow записывает `status='error'` и исходное сообщение отдельной
  транзакцией, затем завершает попытку с ошибкой. Счётчики зафиксированных изменений при откате равны нулю.
  Прямой вызов `etl.load` следует тому же контракту: запись о неуспехе сохраняет вызывающая сторона.

### Группа 7. Направление pg2oracle (PostgreSQL → Oracle)

- **ФТ-31.** `direction` задаётся конфигом (`etl.table_config.direction`, по умолчанию `oracle2pg`);
  разовый оверрайд — параметр `p_direction` (ФТ-28).
- **ФТ-32.** Для pg2oracle разрешены только комбинации из раздела 5.3 (upsert / append_only / replace,
  все с `delete_check=none`); остальные — ошибка валидации.
- **ФТ-33.** Для upsert в `pg2oracle` ядро сравнивает переносимые колонки по ключу, удаляет прежние
  версии изменённых строк и вставляет только новые и изменённые строки. `DELETE` и `INSERT` выполняются
  в одной транзакции. Этот алгоритм нужен для записи через `oracle_fdw`, где `ON CONFLICT` недоступен.
- **ФТ-34.** Для `State-replace` в `pg2oracle` ядро применяет `DELETE` всех строк foreign table и
  `INSERT` снимка по ФТ-11. Обе операции выполняются в одной транзакции Oracle через `oracle_fdw`.
- **ФТ-35.** Приёмник `pg2oracle` задаётся foreign table. Для `upsert` и `replace` на всех колонках
  первичного ключа Oracle требуется опция `key` в определении foreign table. При `upsert` дополнительно
  задаются `key_cols`, доступные в источнике и приёмнике. Уникальность `key_cols` обеспечивает Oracle.
  Валидатор проверяет локальные колонки и опции FDW. Соответствие ключа схеме Oracle проверяется при
  настройке foreign table, поскольку у неё нет локального индекса PK/UNIQUE.
- **ФТ-36.** Единая инфраструктура для обоих направлений: `etl.table_state` (watermark), `etl.run_log`,
  advisory lock, `safety_lag`, NULL-watermark (ФТ-14), дедуп дельты (ФТ-18) — без дублирования.
- **ФТ-37.** При откате до фиксации `oracle_fdw` откатывает DML в Oracle. `oracle_fdw` фиксирует транзакцию
  Oracle перед коммитом транзакции PostgreSQL. При сбое между этими коммитами данные Oracle могут
  разойтись с `etl.table_state` и `etl.run_log`. Если результат коммита определить невозможно, Airflow
  фиксирует `status='unknown'` с сообщением о сбое и `NULL` в счётчиках. Повторный запуск в этом случае
  выполняется после сверки Oracle-приёмника с журналом и состоянием потока.
  [Порядок фиксации в oracle_fdw](https://github.com/laurenz/oracle_fdw#7-internals)
- **ФТ-38.** Ограничение производительности: запись через oracle_fdw — построчная; большие объёмы — вне
  scope ядра (задокументировать в README).

### Группа 8. Расширяемость и стабильность интерфейса

- **ФТ-39.** Новый поток — только конфиг: добавление таблицы в YAML → поток работает, код ядра не меняется.
- **ФТ-40.** Новый профиль — точечная правка: единая точка ветвления (dispatcher) в `etl.load` + одна
  новая ветка; существующие ветки не затрагиваются.
- **ФТ-41.** Стабильный публичный API: сигнатуры `etl.load` / `etl.retention` расширяются только
  опциональными параметрами со `DEFAULT` в конце списка; переименование/удаление параметров запрещено
  (вызовы из Airflow/скриптов не должны ломаться).
- **ФТ-42.** После первой поставки новые колонки `etl.table_config` добавляются только с `DEFAULT`.
  Переименование и удаление колонок запрещены.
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
  delete_check_mode text NOT NULL,                -- by_hash | generation | none
  watermark_col text,
  safety_lag interval DEFAULT '5 minutes',
  load_cols text[],                               -- NULL = пересечение колонок source/target минус служебные
  row_hash boolean NOT NULL DEFAULT false,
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
  deleted bigint,
  new_versions bigint,
  status text,                                    -- running | ok | error | unknown
  error text
);
```

Генератор DDL создаёт служебные колонки `load_id`, `loaded_at` и `row_hash` по требованиям исторического профиля.

## 8. Операции ядра

### 8.1. `etl.load` — сигнатура и каркас

```sql
etl.load(p_id text,
         p_load_mode text DEFAULT NULL,
         p_delete_check text DEFAULT NULL,
         p_direction text DEFAULT NULL)   -- NULL = из конфига
```

Порядок выполнения:

1. Прочитать конфиг, применить оверрайды и выполнить валидацию по разделу 8.2.
2. Взять `pg_advisory_xact_lock` по OID `target` в зарезервированном для ETL пространстве ключей.
3. Прочитать `etl.table_state` и создать запись `etl.run_log` со статусом `running` в транзакции загрузки.
4. Выбрать ветку по `direction`, затем по профилю (разделы 8.3–8.4).
5. После успеха обновить `etl.table_state` и сохранить в `etl.run_log` счётчики, время окончания и `status='ok'`.
   Для `State-replace` в `etl.table_state` обновляются `last_run_id` и `updated_at`.
6. Вернуть управление вызывающей стороне для фиксации транзакции. При ошибке передать исходную ошибку
   вызывающей стороне. Откат и запись о неуспехе выполняются по ФТ-30 и ФТ-37.

### 8.2. Валидации (до ветвления)

- Конфиг с `p_id` существует; `enabled=true`.
- `direction` ∈ {`oracle2pg`, `pg2oracle`}; `profile` — разрешённая комбинация осей для направления (5.2 / 5.3).
- `load_mode=incremental` → `watermark_col` задан и существует в source.
- **oracle2pg** → `target` является локальной таблицей. Для `upsert` обязательны непустые `key_cols`
  и ровно соответствующий им PK/UNIQUE в приёмнике.
- **pg2oracle** → `target` является foreign table (`pg_foreign_table`). Для записи `upsert` или `replace`
  проверяется наличие колонок с опцией `key` по ФТ-35. Для `upsert` проверяется наличие `key_cols` в
  источнике и приёмнике.

### 8.3. Ветки oracle2pg

- **State-incremental.** Прочитать дельту `watermark > last_watermark − safety_lag` с литеральной границей
  (`NULL` → `1970-01-01`) и дедуплицировать её по `key_cols` (ФТ-18). Применить
  `INSERT ... ON CONFLICT (key_cols) DO UPDATE`, обновляя только строки с отличиями в переносимых колонках.
- **State-full.** Прочитать полный снимок одним `SELECT` во временную таблицу и применить тот же upsert
  (ФТ-12).
- **History-diff.** Прочитать снимок во временную таблицу с `row_hash = md5(row(...)::text)`.
  Вставить версии, отсутствовавшие в предыдущем успешном снимке. В предыдущий снимок входят хэши,
  у которых `etl.row_state.last_seen_load` равно предыдущему `etl.table_state.last_load_id`.
  После вставки обновить `last_seen_load` для хэшей текущего снимка и `last_load_id` потока.
- **History-generation:** `INSERT` снимка с новым `load_id` (из `etl.table_state.last_load_id + 1`) и `loaded_at`;
  «текущее» — view `max(load_id)`; ничего не удаляется и не обновляется.
- **Event-append:** `INSERT` дельты по watermark; без сравнения и дедупа; повторная доставка → дубли (документировано).
- **State-replace.** Прочитать снимок одним `SELECT` во временную таблицу. Выполнить `DELETE FROM target`
  и `INSERT INTO target ... SELECT ... FROM staging` в той же транзакции (ФТ-11).

### 8.4. Ветки pg2oracle (все записи — через foreign table)

- **upsert (incremental).** Прочитать и дедуплицировать по `key_cols` дельту из локальной PG-таблицы
  по `watermark − safety_lag`. Сопоставить строки с приёмником по ключу и сравнить переносимые колонки
  с учётом `NULL`. Подсчитать новые и изменённые строки, удалить только прежние версии изменённых строк
  и вставить новые и изменённые. Зафиксировать watermark по ФТ-15.
- **upsert (full).** Прочитать весь снимок и применить тот же upsert. Сохранить строки приёмника,
  отсутствующие в снимке.
- **append_only:** `INSERT INTO <ft> SELECT ... FROM дельты`; фиксация watermark.
- **replace.** Прочитать снимок локального источника одним `SELECT` во временную таблицу. Выполнить
  `DELETE FROM <ft>` и `INSERT INTO <ft> ... SELECT ... FROM staging` в той же транзакции (ФТ-34).

### 8.5. `etl.retention(p_id)`

ФТ-26 определяет допустимые профили и условия включения. Процедура вызывается верхнеуровневым `CALL`
в режиме autocommit и фиксирует порог возраста один раз для всего запуска. Для каждого батча отдельная
привилегированная операция проверяет конфигурацию, берёт блокировку по ФТ-25, удаляет строки и возвращает
число удалённых. Управление транзакциями выполняет вызывающая процедура с правами вызывающей стороны.

```sql
LOOP
  -- Удалить не более retention_batch строк с retention_col < v_cutoff.
  -- Батч выполняется под блокировкой приёмника.
  v_deleted := etl.retention_batch(p_id, v_cutoff);
  EXIT WHEN v_deleted = 0;
  COMMIT;
END LOOP;
```

## 9. Обвязка

| Инструмент | Назначение |
|---|---|
| `etl/scripts/generate_ddl.py` | DDL target-таблиц для oracle2pg: по описанию foreign table (`information_schema`) + профиль/ключ: PK/UNIQUE по `key_cols`, служебные колонки по профилю, `load_cols`. Для pg2oracle DDL Oracle-приёмников **не генерирует** (создаются вне ядра). |
| `etl/scripts/check.py` | Сверяет YAML, `etl.table_config` и объекты БД. Проверяет колонки, ключи, watermark, параметры расписания и опции `key` по ФТ-35. Проверяет предикаты watermark и бизнес-фильтров в поле `Oracle query` вывода `EXPLAIN`. |
| `etl/config/integrations.base.yaml` + `etl/config/envs/<env>.yaml` | Перечень потоков с полями `etl.table_config`, `schedule`, `timezone` и connections. Оверрайды окружения переопределяют базовую конфигурацию. |
| `etl/dags/factory.py` | Создаёт `etl_load_<id>` на поток с его `schedule` и `timezone`, `max_active_runs=1` и `catchup=False`. Выполняет один `CALL etl.load(...)` на попытку через PostgresHook. Обрабатывает ручные `conf`-оверрайды (ФТ-28) и ведёт журнал неуспешных попыток (ФТ-30, ФТ-37). Настраивает `retries=2` для обычных ошибок. При неопределённом исходе фиксации повтор отключается. Ночной DAG `etl_retention` включает потоки с настроенным сроком хранения. |

Airflow применяет `schedule` как cron и использует `CronTriggerTimetable` с указанным `timezone`.
Поля расписания используются только Airflow. [Расписания Airflow 2.9](https://airflow.apache.org/docs/apache-airflow/2.9.3/authoring-and-scheduling/timetable.html#crontriggertimetable)

Задача загрузки фиксирует транзакцию после успешного `CALL`. При подтверждённом откате или
неопределённом исходе фиксации задача записывает результат отдельной транзакцией через ограниченную
процедуру `etl.log_load_error`. Процедура записывает только статусы `error` и `unknown` в `etl.run_log`.

Пример записи YAML (имена выдуманные):

```yaml
- id: demo_contact
  direction: oracle2pg
  source: oracle_filt.demo_contact_v
  target: app_schema.demo_contact
  profile: State-incremental
  load_mode: incremental
  write_mode: upsert
  delete_check_mode: none
  key_cols: [contact_id]
  watermark_col: last_update_date
  safety_lag: "5 minutes"
  schedule: "*/15 * * * *"
  timezone: Europe/Moscow

- id: demo_catalog_out
  direction: pg2oracle
  source: app_schema.demo_catalog_out
  target: oracle_write.demo_catalog_in
  profile: State-replace
  load_mode: full
  write_mode: replace
  delete_check_mode: none
  schedule: "0 2 * * *"
  timezone: Europe/Moscow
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

- **oracle** — `container-registry.oracle.com/database/enterprise:19.3.0.0`, порт 1521 и healthcheck.
  Смонтировать `./oracle/init` в `/opt/oracle/scripts/setup`. Перед первым скачиванием образа подготовить
  доступ к Oracle Container Registry и войти в реестр.
  [Инструкция Oracle](https://docs.oracle.com/cd/G30554_01/books/DeployCont/c-Setting-Up-Oracle-Database.html)
- **postgres** — сборка из `Dockerfile.pg`: stage 1 — `postgres:17.5` + `postgresql-server-dev-17` +
  Oracle instantclient 21 basiclite + сборка `oracle_fdw`; stage 2 — чистый `postgres:17.5` + расширение;
  порт 5432, том `./postgres/init`.
- **airflow** — `apache/airflow:2.9.x` (Python 3.11), LocalExecutor, `depends_on: postgres`,
  volume `../etl/dags:/opt/airflow/dags`, init (db, user), webserver + scheduler.

### 11.2. Инициализация Oracle (выдуманные объекты)

- Read-only пользователь (только `SELECT` на тестовые схемы-источники) — для user mapping чтения.
- Write-пользователь получает `SELECT`, `INSERT` и `DELETE` на таблицы-приёмники для user mapping записи.
- Таблицы-источники, покрывающие все профили oracle2pg: с PK + watermark-колонкой (State);
  без PK (History-diff); insert-only с watermark (Event-append); маленькая справочная (State-replace).
- Oracle-приёмники для `upsert` и `replace` имеют первичный ключ для операций `DELETE` через FDW.
  Для `upsert` Oracle также обеспечивает уникальность `key_cols`. У `append_only` ключ необязателен.
- Подготовить 10–50 тыс. строк с разными watermark, дубли ключей для дедупликации, строки внутри
  `safety_lag` и данные для проверки исчезновения в `History-diff`. Для `State-replace` подготовить
  прежние строки приёмника, отличный от них снимок, пустой снимок и данные, нарушающие ограничение
  при вставке после успешного удаления.
- Все скрипты идемпотентны (ФТ-43).

### 11.3. Инициализация PostgreSQL

- Роли: `etl_owner` (владелец объектов `etl.*`), `etl_runner` (`EXECUTE` на разрешённые
  процедуры загрузки, retention и журнала по разделу 14), роль-владелец схем-приёмников.
- Схемы: `etl`, схема-приёмник (например `app_schema`), `oracle_filt`.
- Установить `oracle_fdw` и настроить два FDW-сервера с параметризованными именами. User mapping
  сервера чтения использует read-only пользователя, сервера записи — write-пользователя.
- Создать foreign tables с именами колонок 1:1 для источников `oracle2pg` и приёмников `pg2oracle`.
  Для `upsert` и `replace` указать `OPTIONS (key 'true')` на всех колонках первичного ключа Oracle.
- View `oracle_filt.*` со статическим бизнес-фильтром поверх foreign tables.
- Локальные тестовые PG-таблицы-источники для pg2oracle (PK, watermark, данные).

## 12. Сценарии приёмки

### Направление oracle2pg

| # | Сценарий | Ожидание |
|---|---|---|
| 1 | State-incremental + `none` | вставка+обновление применены; повторный запуск — 0 изменений; строка, удалённая в Oracle, в PG не тронута |
| 2 | State-replace с пустым снимком | Изначально непустой приёмник после коммита пуст, `deleted` равен прежнему числу строк, `inserted=0` (ФТ-11, ФТ-29) |
| 3 | State-replace с ошибкой вставки | После успешного `DELETE` вставка нарушает ограничение. Airflow завершает попытку с ошибкой, прежний набор строк и состояние потока сохранены. Отдельно зафиксирован `run_log.status='error'` с исходным сообщением (ФТ-11, ФТ-30) |
| 4 | Дедуп дельты | две версии одного ключа в дельте → взята свежая по watermark, ошибки нет (ФТ-18) |
| 5 | safety_lag | строка с watermark внутри лага подтягивается, не теряется (ФТ-16) |
| 6 | Первый запуск | NULL-watermark → полная загрузка с 1970-01-01 (ФТ-14) |
| 7 | State-full + `none` | Применён полный upsert. Строки, отсутствующие в источнике, сохранены (ФТ-12) |
| 8 | History-diff | изменение → новая версия (`row_hash`); возврат старых значений → ещё версия; исчезновение → отражено в `row_state` |
| 9 | History-generation | две загрузки → два `load_id`; view `max(load_id)` = текущее |
| 10 | Event-append | дописаны только новые события; повторная доставка → дубль (документировано) |
| 11 | Чтение при State-replace | Загрузка приостановлена после `DELETE`. Во втором сеансе обычный `SELECT` возвращает полный прежний набор до снятия паузы. После коммита `SELECT` с новым снимком читает новый набор целиком. Оба набора непустые и различаются (ФТ-11) |
| 12 | Retention по возрасту | Для локального `State-incremental` с заданным сроком хранения за несколько батчей удаляются только строки старше фиксированного порога (ФТ-26) |
| 13 | Конкурентность | Два параллельных вызова с разными `id` и одним приёмником. Второй ждёт завершения первой транзакции до чтения снимка (ФТ-25) |
| 14 | Pushdown | `EXPLAIN` показывает предикаты watermark и бизнес-фильтра в `Oracle query` (ФТ-23) |
| 15 | Независимые расписания Airflow | Два демонстрационных потока из YAML с разными cron на разные приёмники имеют отдельные DAG и запускаются по своим расписаниям. Проверяются `timezone`, `max_active_runs=1`, `catchup=False` и ручной запуск с допустимым `conf` (ФТ-25, ФТ-27, ФТ-28) |
| 16 | Новый поток через конфиг | добавление тестового потока в YAML → поток работает, код ядра не менялся (ФТ-39) |

### Направление pg2oracle

| # | Сценарий | Ожидание |
|---|---|---|
| 17 | upsert + повторный запуск | новые/изменённые строки PG-источника применены в Oracle (DELETE+INSERT); повторный запуск — 0 изменений |
| 18 | upsert: дедуп дельты | две версии одного ключа в дельте → взята свежая, дублей в Oracle нет (ФТ-18) |
| 19 | append_only + повторная доставка | дописаны только новые события; повторная доставка → дубль (документировано) |
| 20 | State-replace в Oracle | После коммита набор переносимых колонок Oracle-приёмника полностью совпадает со снимком PG-источника. Зафиксированы фактические `deleted` и `inserted` (ФТ-11, ФТ-29, ФТ-34) |
| 21 | safety_lag / NULL-watermark | первая загрузка полная; строки в пределах лага не теряются |
| 22 | Конкурентность + счётчики | Две попытки записи в один Oracle-приёмник сериализуются по OID общей foreign table. Счётчики `inserted` и `updated` в `run_log` отражают результат upsert (ФТ-25, ФТ-29) |
| 23 | Откат State-replace в Oracle | Вставка нарушает ограничение после `DELETE` и до фиксации. После отката Oracle-приёмник содержит прежний набор, а попытка отмечена как `error` (ФТ-30, ФТ-37) |

Вторая сессия в сценарии 11 и демонстрационные потоки в сценарии 15 относятся к тестовому контуру.

## 13. Критерии приёмки

- После подготовки доступа к Oracle Container Registry команда `docker compose up -d` поднимает контур
  с первого запуска. Скрипты инициализации идемпотентны.
- В отчёте есть фактические результаты всех 23 сценариев и счётчики `etl.run_log` для выполненных загрузок.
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
- Read-mapping в Oracle получает `SELECT` на настроенные источники. Write-mapping получает `SELECT`,
  `INSERT` и `DELETE` на настроенные приёмники.
- `etl_runner` получает только `EXECUTE` на `etl.load`, `etl.retention`, операцию одного батча
  `etl.retention_batch` и `etl.log_load_error`. Операция батча ограничена правилами ФТ-26 при любом вызове.
  Прикладные роли не получают доступ к FDW-объектам. Выдача прав `PUBLIC` запрещена.

**Ограничения (принятые):**
- Без CDC и flashback; без партиционирования.
- pg2oracle: построчная запись через oracle_fdw; `ON CONFLICT` и `TRUNCATE` на foreign tables
  недоступны (обход — ФТ-33/ФТ-34); крупные объёмы — вне scope (ФТ-38).
- Foreign tables создаются вручную/init-скриптами (или `IMPORT FOREIGN SCHEMA`), имена колонок 1:1 с Oracle.
- Реальные таблицы и данные любого конкретного проекта в контуре не использовать.
