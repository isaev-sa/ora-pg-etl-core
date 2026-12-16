# Ядро ETL · Профили State, Event и History

В обоих направлениях доступны `State-replace`, `State-full`,
[`State-incremental`](../tests/acceptance/incremental.md) и [`Event-append`](../tests/acceptance/events.md).
Для инкрементальных профилей используется [общее чтение дельты](../tests/acceptance/delta.md).
В направлении Oracle → PostgreSQL доступны [History-diff](#history-diff--р63)
и [History-generation](#history-generation--р64). [Протокол Р9](../tests/acceptance/stage9.md)
содержит матрицу §12, проверку обновления с Р8 и контрольные суммы.
Для локальных State-upsert доступны [очистка по сроку хранения](#очистка-по-сроку-хранения--р73)
и [ночной DAG](#ночная-очистка-р96).
Проверка на 19c остаётся открытой.
[Чек-лист](../docs/implementation-plan.md)
и протоколы [первого этапа](../tests/acceptance/stage1.md), [диспетчера](../tests/acceptance/dispatch.md),
[фикстур State и Event](../tests/acceptance/fixtures.md),
[ключей](../tests/acceptance/keys.md) и полного upsert
[в PostgreSQL](../tests/acceptance/full_pg.md) и [в Oracle](../tests/acceptance/full_oracle.md)
описывают результаты проверки на Oracle XE.

## Установка Р10

Для новой [многопроектной поставки](../docs/airflow-dags.md) нужна одна
установка `etl` в каждой самостоятельной БД PostgreSQL. Отдельно подготовьте
[контур Р10](../docker/README.md#стенд-р10). В рабочей среде установку,
подготовку объектов, выдачу прав и контроль данных выполняйте через
утверждённые процессы Airflow. Следующий пример рассчитан на локальный
Compose Р10 с подготовленными ролями и без активных задач.

### Установка и повторный init

Из корня при выбранном проекте Р10 с `R10_SQL=multi` и `COMPOSE_FILE`
команда для `dwh` устанавливает только SQL ядра. Повторите для каждой БД
с её полными списками. Для `analytics` в примере передайте `["billing_read"]`,
`[]`, `["filter_billing"]` в том же порядке. Готовый
[сценарий БД](../docker/r10/postgres/database.psql) включает оба варианта.

```bash
docker compose exec -T postgres psql -X -U postgres -d dwh -v ON_ERROR_STOP=1 -1 \
  -v read_servers='["crm_read","billing_read"]' \
  -v write_servers='["crm_write","billing_write"]' \
  -v filter_schemas='["filter_crm","filter_billing"]' \
  -f /etl/01_schema.sql -f /etl/02_load_oracle2pg.sql \
  -f /etl/03_load_pg2oracle.sql -f /etl/04_retention.sql
```

* Остановите вызовы и дождитесь завершения транзакций до установки.
  Если нужны другие имена ролей, задайте `-v etl_owner=...` и `-v etl_runner=...`.
  Три JSON-массива должны быть заданы вместе, с точным регистром имён,
  без повторов и пересечения серверов чтения и записи. Пустой массив
  выключает соответствующее направление или фильтры. Установка 01–04
  идёт одной транзакцией. При отказе проверьте сохранность прежних настроек.
* У владельца ядра сверьте одну строку `etl.oracle_policy` с `project_mode=true`
  и ожидаемыми списками. После подготовки объектов проверьте разрешённые OID
  в `etl.oracle_sources` и `etl.oracle_targets`, назначения в `etl.oracle_routes`.
  Для исключения сервера повторите установку с новым полным комплектом.
  Удаление сервера из списков само по себе не отзывает права или mappings.
* Не применяйте штатный init Р9 к проектной БД. Параметры `rs`, `ws`, `filt`
  переводят ядро в одиночный режим. [Проверка обновления](../tests/acceptance/r10-13.md#обновление-заполненных-томов)
  показывает сохранение состояния, прав и журнала на тестовых томах Р9.
  Миграция действующих потоков за рамками поставки.

### Объекты и минимальные права

1. Разделите роли как в [настройке кластера](../docker/r10/postgres/cluster.psql).
   Дайте логинам `CONNECT` только в нужную БД. Runner наследует `etl_runner`
   с `USAGE` схемы `etl` и `EXECUTE` только на `etl.load`, `etl.retention`,
   `etl.retention_batch` и `etl.log_load_error`. Закройте прямой доступ
   runner к таблицам, FDW и внутренним функциям. У admin отдельно `USAGE`
   схемы `etl` и право `SET LOCAL ROLE` на владельца без наследования.
   Исключите выдачи `PUBLIC`, прикладным ролям доступ к FDW не давайте.
2. В [Oracle](../docker/r10/oracle/r10.sql.in) подготовьте таблицы, ключи
   и отдельные учётные записи по направлениям. Для чтения нужен `SELECT`
   на источники, для записи `SELECT`, `INSERT`, `DELETE` на свои приёмники.
   В PostgreSQL установите `oracle_fdw`, создайте серверы, явные user mappings
   и foreign tables с соответствующей проекцией и типами. Исключите `dblink`
   и подмену схемы или таблицы. Не помещайте реквизиты в YAML и журналы.
3. Для `oracle2pg` подготовьте прямую foreign table или доверенное
   фильтрующее представление из разрешённой схемы. Проверьте SQL фильтра
   и зависимости. `USAGE` сервера, mapping и чтение таблицы нужны владельцу
   обычного view, при `security_invoker` или прямом чтении — владельцу ядра.
   Заранее создайте локальную цель по [профилю](#профили-и-параметры-yaml).
   Можно получить заготовку через `generate_ddl` в admin после подготовки
   источника. Проверьте типы, ключи и служебные поля до выполнения DDL.
4. Для `pg2oracle` подготовьте локальную таблицу источника и общую foreign
   table на единственном разрешённом маршруте к Oracle-приёмнику.
   По `ALL_CONSTRAINTS` и `ALL_CONS_COLUMNS` фактической PDB сверьте
   все колонки действующего первичного ключа. Для upsert и replace укажите
   на каждой из них `OPTIONS (key 'true')`. Отдельно для upsert проверьте
   доступность `key_cols` с обеих сторон и уникальность именно этих полей
   по PK или UNIQUE Oracle. Локальная проверка FDW не устанавливает состав
   реального PK. В Р10 запись построчная, крупные объёмы вне области ядра.
5. Владелец ядра получает `TEMPORARY` в БД, доступ к используемым схемам,
   `public.oracle_close_connections()`, чтение источников и права на цели
   по профилю. Например, для локального upsert нужны `SELECT, INSERT, UPDATE`,
   для очистки дополнительно `DELETE`. Для записи дайте `USAGE` сервера,
   собственный mapping, `SELECT` и `INSERT` на foreign table. Для upsert
   и replace добавьте `DELETE`. Сверьте
   [политику и подключения](../docs/airflow-dags.md#доступ-к-подключениям).
   При регистрации через `apply` в `etl.oracle_bindings` подтверждается
   назначение `pg2oracle`. Без подтверждения запись отклоняется.
   После `check` независимо проверьте данные первой загрузки.

[Проверки Р10](../tests/README.md#проверки-р10) ·
[Ручная сверка Р10](../docs/airflow-dags.md#сверка-после-unknown).
Дальнейшие примеры CLI и DAG Р9 используют отдельный демонстрационный контур.

## Конфигурация YAML

Для автономного чтения нужен Python 3.11+ без оптимизации
и база часовых поясов IANA. Из корня проекта подготовьте окружение.

```bash
python3 -m venv .venv
source .venv/bin/activate
python3 -m pip install -r etl/scripts/requirements.txt
```

PyYAML разбирает файлы, для расписаний используются croniter и стандартный
`zoneinfo`. Если системной базы IANA нет, установите `python3 -m pip install tzdata`.
Драйвер PostgreSQL и Airflow для этого интерфейса не требуются.
Для полного комплекта CLI и тестов в том же окружении выполните
`python3 -m pip install -r etl/scripts/requirements-db.txt` и
`python3 -m pip check`. Этот файл включает зависимости YAML, драйвер
psycopg2 и pglast для проверки планов.

### Выбор команды

Запускайте из `etl/scripts/` через `python3`. Для каждой команды укажите
`--env <имя>`. В примерах используется `dev`. Параметр `--config-dir` указывает каталог с базой и
подкаталогом `envs/`, по умолчанию `etl/config/`. Для check и apply
без `--id` выбраны все записи, включая отключённые. Для генератора нужен
ровно один `--id`. Код 0 означает успех в выбранном режиме, 1 — отказ
при обработке, 2 — ошибка разбора аргументов.

| Команда | Когда использовать | Доступ |
|---|---|---|
| `check.py --env dev --offline` | Проверить файлы, cron, IANA и параметры после слияния | Без БД |
| `generate_ddl.py --env dev --id in_state` | Получить SQL для владельца новой локальной таблицы | READ ONLY |
| `apply_config.py --env dev --dry-run` | Сверить объекты, соседей, состояние и изменения до записи | READ ONLY |
| `apply_config.py --env dev` | Зарегистрировать выбранные id в одной транзакции | Запись в table_config |
| `check.py --env dev` | Сверить уже зарегистрированные потоки и планы чтения | READ ONLY |

Административные команды используют [libpq и роль владельца](#сверка-готовых-объектов).
Они не выполняют загрузку или очистку. Имя Connection из YAML используют
задачи [загрузки](#задача-загрузки-р93) и [очистки](#ночная-очистка-р96).
Секреты передавайте вне YAML и командной строки.

### Чтение из Python

По умолчанию `load_config()` читает только `etl/config/integrations.base.yaml`.
Для своего примера создайте файлы в отдельном каталоге,
например `/tmp/etl-example`. Оба файла содержат по одному списку
словарей в UTF-8. Пример `integrations.base.yaml` для вымышленного потока

```yaml
- id: in_state
  source: oracle_filt.active_state
  target: app_schema.state_dst
  profile: State-incremental
  key_cols: [id]
  watermark_col: changed_at
  schedule: "*/15 * * * *"
  timezone: Europe/Moscow
  enabled: false
```

Файл `envs/qa.yaml` меняет расписание и проекцию этого потока.

```yaml
- id: in_state
  schedule: "0 * * * *"
  load_cols: [id, label]
```

Вызов из Python в корне проекта

```python
from etl.scripts.config import ConfigError, load_config

try:
    flows = load_config("qa", config_dir="/tmp/etl-example")
except ConfigError as exc:
    raise SystemExit(str(exc)) from None
for flow in flows:
    print(flow.table.id, flow.table.enabled, flow.planning.schedule)
```

Результат — кортеж неизменяемых `Integration` в порядке базы, включая
отключённые потоки. Для примера получим `in_state False 0 * * * *`.
`flow.table` (`TableConfig`) содержит только поля `etl.table_config`.
Имена объектов и интервалы остаются строками, нулевой лаг допускает
также запись `0`. Массивы представлены кортежами. В `flow.planning`
(`Planning`) остаются `schedule`, `timezone` и `postgres_conn_id`
(по умолчанию `lab` для стенда). Реквизиты доступа храните отдельно
в окружении и Connections.

Имя среды допускает латинские буквы, цифры, дефис и подчёркивание.
Оверрайд может изменять только существующие `id`. Пропущенное поле
наследуется, список заменяется целиком. Явный `null` очищает только
поля, допускающие NULL в БД. Логические значения задавайте как
`true` и `false`. Значения по умолчанию применяются после слияния.
Проверяются все потоки, включая `enabled: false`.

При ошибке чтения, включая отсутствие выбранной среды, неверной структуре,
повторе ключа или `id`, неизвестном поле или неверном типе функция
вызывает `ConfigError`. Сообщение указывает файл и, когда запись удалось
разобрать, поток и поле. При синтаксической ошибке доступны координаты
парсера. Чтение не применяет изменения в БД.

### Профили и параметры YAML

Функция `load_config(env=None, *, config_dir=...)` проверяет типы каждого
файла до слияния. Обязательные поля и совместимость параметров проверяются
у итоговой записи. Обязательны `id`, `source`, `target`, `profile`,
`schedule` и `timezone`. По умолчанию `direction: oracle2pg`, `enabled: true`.

Для `id` и `postgres_conn_id` используйте латинские буквы, цифры, точку,
дефис и подчёркивание. Для `id` предел **237 символов**. В Airflow 2.9.3
в поле длиной 250 должна поместиться строка разрешения `DAG:etl_load_<id>`.
Перед переходом с Р8 проверьте и отключённые записи. Валидатор теперь
отклоняет id длиной от 238 до 241 символа. Смена id создаёт другой поток, состояние и
признак сверки автоматически не переносятся. Не сокращайте id действующего
потока без сверки и отдельного плана переноса состояния.
Для имени подключения предел 250 символов. Расписание задаётся строкой cron из пяти полей, например
`"0 9 * * MON-FRI"`, часовой пояс — именем IANA, например `Europe/Moscow`.
Идентификатор подключения остаётся в YAML. Его наличие в Airflow
при чтении файлов не проверяется. На стенде доступно [подключение lab](#подключение-airflow).

| Профиль | `load_mode` | `write_mode` | `delete_check_mode` | Направления |
|---|---|---|---|---|
| State-incremental | incremental | upsert | none | оба |
| State-full | full | upsert | none | оба |
| State-replace | full | replace | none | оба |
| Event-append | incremental | append_only | none | оба |
| History-diff | full | diff_append | by_hash | oracle2pg |
| History-generation | full | generation | generation | oracle2pg |

Оси режимов вычисляются по итоговому профилю. `row_hash` равен `true`
только для History-diff. Если указать эти поля явно, как в §9 ТЗ,
значения должны совпадать с вычисленными. При смене профиля в оверрайде
учитываются явные значения из базы. При конфликте `ConfigError` показывает
ожидаемое и фактическое значения. Например, следующая запись задаёт
обратное направление со всеми тремя осями.

```yaml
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

- `source` и `target` имеют вид `схема.объект` в PostgreSQL.
  Можно использовать двойные кавычки, например `'src."Same name"'`.
  Для колонок укажите точные имена в каталоге. Предельная длина каждого
  имени — 63 байта UTF-8.
- Для upsert обязательны `key_cols`, для incremental — `watermark_col`.
  В списках допустимы только непустые имена без повторов и NULL. Явный
  `load_cols` задаёт порядок, включает ключи и может опускать техническую
  метку источника. В History запрещены служебные `load_id`, `loaded_at`
  и `row_hash`. При `load_cols: null` ядро берёт [пересечение](#ключи-и-переносимые-колонки--р53)
  без этих полей. Пустые списки запрещены.
- Лаг `safety_lag` неотрицателен, по умолчанию `5 minutes`. При явном
  NULL в модели остаётся `None`, при загрузке ядро использует пять минут.
  Для лага и положительного срока `rolling` используйте строки с числом
  и английской единицей времени, например `30 days`, `1 day 2 hours`
  или время `"00:05:00"`. Компоненты со знаком минус не допускаются.
- Очистку включает пара `retention_col` и `retention_interval` у локальных
  State-upsert. Для сброса задайте обоим полям `null`.
  `retention_batch` по умолчанию равен 10000, допустимы целые от 1 до
  2147483647 и NULL при отсутствии очистки. `retention_mode` по умолчанию
  `rolling`. Для [календарных режимов](#календарный-retention--р72а)
  `calendar_month` и `calendar_year` укажите целые годы и/или месяцы
  с положительной суммой месяцев. Для года сумма должна делиться на 12.

[Протокол автономных проверок](../tests/acceptance/r8-yaml.md).

### Заготовка локальной таблицы

Этот шаг нужен только владельцу схемы, которому удобно начать с описания
источника. Готовую таблицу сразу подключайте через [применение YAML](#применение-yaml).
Для `pg2oracle` приёмник Oracle и его foreign table готовит администратор.

Настройте [подключение libpq и права на источник](#сверка-готовых-объектов).
Для примера выше с файлами в отдельном каталоге выполните из корня

```bash
python3 etl/scripts/generate_ddl.py --config-dir /tmp/etl-example --env qa --id in_state
```

Если файлы уже находятся в `etl/config/` и настроена среда dev, используйте
`python3 etl/scripts/generate_ddl.py --env dev --id in_state`.
Укажите ровно один поток. Общий загрузчик проверяет итоговый YAML.
В транзакции READ ONLY утилита сверяет доверенный источник через
`etl.oracle_sources`, mapping, права и каталоги PostgreSQL. Она не читает
строки Oracle и не проверяет доступность удалённого сервера. Цель и запись
потока в `etl.table_config` могут отсутствовать. При отказе код ненулевой,
причина в stderr, stdout пуст. При успехе stdout содержит один CREATE TABLE.
Команда ничего не создаёт и не выдаёт права.

- При явном `load_cols` порядок задаёт список. В примере qa метка
  `changed_at` остаётся только в источнике.
- При `load_cols: null` новая таблица получает поля источника в его порядке.
  Для существующей таблицы берётся пересечение в порядке цели. В обоих
  случаях исключаются `load_id`, `loaded_at`, `row_hash`. Типы и их
  модификаторы всегда берутся из источника.
- Для State-full и State-incremental добавляется PRIMARY KEY в порядке
  `key_cols`. Для State-replace, Event-append и History ключ не добавляется.
  В обоих History ядро заполняет обязательные `load_id bigint` и
  `loaded_at timestamptz`, в History-diff также `row_hash text`.

Заготовка не является миграцией. Для существующего объекта используйте её
только для сравнения. Перед ручным созданием **новой** таблицы владелец
проверяет схему и имя, порядок полей, размер и точность типов, допустимость
NULL, уникальность ключей, правила хранения и дополнительные ограничения.
Служебные колонки должны быть доступны для INSERT. Для History-generation
выделите отдельную цель.

Дайте фактическому владельцу ядра USAGE на прикладную схему и права только
на нужную цель по образцу [init стенда](../docker/postgres/init/sql/lab.sql).
Для State-upsert нужны SELECT, INSERT, UPDATE, при очистке также DELETE.
Для State-replace нужны SELECT, INSERT, DELETE. Для Event-append и History
нужны INSERT и MAINTAIN для блокировки в PostgreSQL 17. Права runner и PUBLIC
оставьте без изменений. Сверьте готовые объекты в той же среде. Для примера
qa из корня выполните

```bash
python3 etl/scripts/apply_config.py --config-dir /tmp/etl-example --env qa --id in_state --dry-run
```

После сверки примените тот же поток без `--dry-run`. Генератор при этом не вызывается.
[Проверки Р8.5](../tests/acceptance/r8-ddl.md).

### Сверка готовых объектов

Для работы с БД установите в активном окружении
`python3 -m pip install -r etl/scripts/requirements-db.txt`. Обновите SQL ядра
01–04 штатным init, включая внутренние функции из 02 и 04. Подготовьте отдельно
таблицы, foreign tables, представления и права. Используйте административное
подключение libpq через `PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER` и защищённый
`PGPASSFILE` или параметры сервиса. Роль входа должна иметь право выполнить
`SET LOCAL ROLE` фактического владельца ядра. Указанный `ETL_OWNER` должен
с ним совпадать. Для нестандартного сервера записи экспортируйте `WRITE_SERVER`
(по умолчанию `demo_write`). Подключение Airflow от runner для этого не подходит.

Пример продолжает чтение YAML выше. Сверка объектов работает и до регистрации.
Сравнение с БД вызывается отдельно.

```python
from etl.scripts.config_db import check_objects, differences, registered, transaction

with transaction() as cur:
    projects, errors = check_objects(cur, [flow.table for flow in flows])
    if errors:
        raise SystemExit("\n".join(errors.values()))
    old = registered(cur)
    for key, project in projects.items():
        print(key, project.columns, differences(project, old.get(key)))
```

По умолчанию транзакция работает в READ ONLY. Каталоги и функции ядра проверяют
проекцию, ограничения, схему, привязки FDW и права. PostgreSQL разбирает
совместимость записи через `PREPARE` без исполнения. Дополнительные колонки
могут получать NULL, DEFAULT, identity или вычисляемое значение. Содержимое
строк, переполнение, результат DEFAULT, ограничения CHECK и поведение
триггеров при фактической записи требуют отдельных проверок на данных.

Общая цель определяется по OID с учётом новых версий выбранных потоков
и всех остальных соседей, в том числе отключённых. Для generation нужна
отдельная цель. При включённой очистке действуют правила Р7, месяц отличается
от 30 дней. Проверка локальной опции `key` и наличия mapping оставляет
[проверку PK и UNIQUE в каталоге Oracle](#ключи-и-переносимые-колонки--р53)
администратору при настройке FDW. На стенде её выполняет `servers.py`.
[Протокол Р8.3](../tests/acceptance/r8-config.md).

### Применение YAML

Запускайте из корня с отдельным [административным подключением](#сверка-готовых-объектов).
Подготовьте `etl/config/integrations.base.yaml` и `etl/config/envs/dev.yaml`
или укажите другой каталог через `--config-dir`. Для примера из начала
инструкции используйте `--config-dir /tmp/etl-example --env qa`.

```bash
python3 etl/scripts/apply_config.py --env dev --dry-run
python3 etl/scripts/apply_config.py --env dev --id in_state --dry-run
python3 etl/scripts/apply_config.py --env dev --id in_state
python3 etl/scripts/apply_config.py --env dev
```

До запуска проверьте адрес и имя БД по настройкам libpq. В предпросмотре
сверьте id и различия по полям. Для новых и изменённых ссылок указан OID.
Выберите для записи либо конкретный `--id`, либо весь файл. Команда загружает
и проверяет общий YAML, далее сверяет с БД выбранные потоки и ограничения
соседей. Неизвестный id даёт ошибку. Предпросмотр выполняется в отдельной
транзакции READ ONLY. Вывод для новой записи включает все 18 полей.
При повторном применении неизменившиеся строки пропускаются. Чтобы отключить
поток, задайте `enabled: false`. Пропущенные id сохраняются. Поля расписания,
часовой пояс и подключение Airflow остаются в YAML.

Запись на время сверки и upsert берёт ACCESS EXCLUSIVE на `etl.table_config`
и SHARE на обе таблицы состояния без ожидания. Это кратковременно блокирует
чтение конфигурации для всех потоков. При уже выполняющейся загрузке, порции
очистки или конкурирующей записи возможен явный отказ. Дождитесь завершения
операции и повторите предпросмотр. Блокировки не сохраняются между командами,
поэтому перед записью все проверки выполняются заново.

При наличии хотя бы одной строки в `table_state` или `row_state` сохраняйте
OID источника и цели, направление, профиль, состав ключей и watermark-колонку.
Переименование того же объекта и перестановка ключей допустимы. Замена
объекта под старым именем и привязка оставшегося состояния к новому потоку
требуют нового id либо отдельной миграции. Состояние не сбрасывается.
Изменение `load_cols` может потребовать дозагрузки. Меняйте общие правила
хранения согласованно в одном запуске, включая отключённых соседей.

| Изменение | Что проверить перед следующим запуском |
|---|---|
| `enabled`, cron, timezone, Connection | В БД меняется только enabled. Пауза сохраняет состояние, после включения дельта продолжится с прежней метки |
| `safety_lag` | Новая граница вычисляется от сохранённой метки. Больший лаг расширяет окно повторной доставки событий |
| `load_cols`, состав колонок при пересечении | Новые поля старых строк могут потребовать отдельной дозагрузки. Сверьте порядок, ключи, типы, NULL и DEFAULT |
| Интервал, режим, размер порции | Проверьте все потоки общей цели и ожидаемую границу. Изменение настройки само по себе ничего не удаляет |

Ошибка проверки или записи завершает команду с ненулевым кодом и отменяет
весь набор. Если при фиксации потеряна связь, сначала снова выполните
`--dry-run` и установите, какие значения сохранились. Для возврата к прежним
настройкам после успешной фиксации проверьте и примените предыдущую версию
YAML с явным отключением добавленных id. Та же защита состояния действует
при возврате. Утилита не восстанавливает данные после загрузок или очистки.

### Проверка потоков и pushdown

Из корня проекта с [окружением YAML](#конфигурация-yaml) выполните
автономную проверку. Для примера в начале инструкции замените `--env dev`
на `--config-dir /tmp/etl-example --env qa` во всех командах.
В репозитории поставляется [комплект для dev](#подключение-готовой-таблицы).

```bash
python3 etl/scripts/check.py --env dev --offline
```

Проверяются оба файла, оверрайды, десять сочетаний направления и профиля,
ключи, метка, интервалы в синтаксисе YAML, хранение, cron и IANA timezone.
Подключения, объекты, точные значения PostgreSQL и планы остаются
непроверенными. Драйвер БД и Airflow не нужны.

После [регистрации](#применение-yaml) установите зависимости из
`etl/scripts/requirements-db.txt`, включая pglast 7 для разбора SQL.
Используйте то же [подключение libpq](#сверка-готовых-объектов).

```bash
python3 etl/scripts/check.py --env dev
python3 etl/scripts/check.py --env dev --id in_state
```

Сначала читаются все записи YAML. При ошибке одной записи валидатор
продолжает проверять остальные доступные потоки. `--id` ограничивает
выбор для отчёта и сверки в БД. Отключённые потоки проверяются полностью.
Код 0 означает успех в выбранном режиме, 1 — ошибку проверки, 2 — ошибку
аргументов. В stdout выводятся статусы и итог, в stderr — ошибки.

Полная проверка работает в READ ONLY от владельца ядра, без загрузки,
очистки, регистрации и DDL. Сравниваются все 18 полей БД, включая OID,
NULL, порядок списков и интервалы с различением месяцев, дней и времени.
Настройки Airflow остаются в YAML. Дополнительные записи в БД допустимы,
правила общей цели учитывают и соседей вне выборки. Для pg2oracle
проверяются локальные объекты и опции key. Физический PK и уникальность
проверяет администратор при настройке FDW по ФТ-35.

Для oracle2pg проверяется `EXPLAIN (FORMAT JSON)` без ANALYZE для SELECT
снимка. Используются порядок явных полей либо пересечение, вся строка
для History-diff и дополнительная колонка watermark при необходимости.
Граница из `etl.delta_predicate` учитывает состояние на момент проверки,
лаг и микросекунды. При NULL используется 1970-01-01. При изменении
состояния или конфигурации повторите проверку.

#### Границы распознавания

- Поддерживается одна прямая foreign table или простая доверенная view над
  ней. Валидатор сверяет зависимость в каталогах, FROM в `pg_get_viewdef`,
  Relation Name в единственном Foreign Scan и имя Oracle по опциям schema
  и table. Имена колонок соответствуют 1:1 по §14. Обычным строчным именам
  PostgreSQL соответствуют прописные в Oracle, смешанный регистр и
  специальные имена сохраняются. Проверьте позиции колонок при настройке FDW.
- Разбирается общее для PostgreSQL и вывода oracle_fdw подмножество SQL.
  Поддержаны псевдонимы, кавычки, скобки, AND, OR, NOT, IS [NOT] NULL,
  сравнения поля с числом, строкой или timestamp без часового пояса,
  приведения без потери точности, например varchar в text и int в numeric.
  Порядок частей AND и OR несущественен. Обязательные условия должны
  совпасть в WHERE одного `Oracle query`, включая операторы и значения.
  Для full требуется весь статический фильтр view. У прямой таблицы
  статического фильтра нет.
- Локальный Filter, упоминание в SELECT и параметры вместо литералов
  не подтверждают перенос. JOIN, подзапросы в FROM, составные запросы,
  функции в условиях, неизвестные преобразования, несколько сканирований
  или иная неподтверждённая форма дают ошибку. Алгебраические переписывания
  оптимизатора могут потребовать отдельной сверки и расширения разбора.

Примеры фрагментов отчёта для отключённой записи и двух независимых отказов

```text
in_state (oracle_filt.active_state → app_schema.state_dst) — отключён, OK
etl.table_config.safety_lag — ожидается NULL, получено '00:05:00'
pushdown — ожидаются источник и условия в Oracle query, получено — в WHERE не подтверждены статический фильтр view
```

1. Исправьте файл и оверрайд в указанной среде. Повторите `--offline`.
2. Проверьте имя БД, роль, OID и права. Для отсутствующей регистрации или
   расхождений сначала изучите `apply_config.py --dry-run` и правила защиты
   состояния. Примените только согласованные изменения.
3. При ошибке pushdown проверьте определение view, типы полей, mappings и
   удалённый WHERE под той же ролью. Передайте исправление представления
   или foreign table администратору. Не копируйте фильтр в YAML.
4. Повторите полную сверку сначала с `--id`, затем для всего набора.
   [Протокол Р8.6 и Д4](../tests/acceptance/r8-check.md).

## Подключение готовой таблицы

[База](config/integrations.base.yaml) содержит все десять сочетаний профиля и
направления и пару с общим правилом retention. В базе всё отключено.
[Оверрайд dev](config/envs/dev.yaml) включает два справочника для Р9.
Для `in` задано расписание `*/15 * * * *` в Europe/Moscow,
для `out` — `5 * * * *` в UTC. Цели разные. Для `in` переносится пересечение,
для `out` — только `label, id`. В dev состояния активности всех двенадцати
записей совпадают с начальным SQL. Init не читает YAML. Записи для проверки
пустого снимка и ошибок остаются в БД вне комплекта.

1. Владелец схемы готовит цель, ключи и выдачи. Администратор настраивает
   foreign table, mapping и при необходимости фильтрующее представление.
   Сверьте ключи с каталогом Oracle. Генератор можно пропустить.
2. Добавьте запись с новым `id` в базу по образцу `in_state`. Укажите имена
   готовых объектов в PostgreSQL, профиль, ключи и метку, cron, зону и
   `postgres_conn_id`. Бизнес-фильтр оставьте в представлении. Включите
   запись в нужной среде. Для примера ниже подразумевается `id: branches`.
3. Подготовьте [окружение и подключение](#сверка-готовых-объектов).
   Из корня выполните команды по порядку, перед записью проверьте OID и поля.

```bash
cd etl/scripts
python3 check.py --env dev --offline
python3 apply_config.py --env dev --id branches --dry-run
python3 apply_config.py --env dev --id branches
python3 check.py --env dev --id branches
```

4. Для запуска через Airflow проверьте [сериализованное расписание](#фабрика-dag-загрузки-р95)
   и параметры задачи `load` для `etl_load_branches`. Убедитесь, что включение
   безопасно с учётом ближайшей даты запуска. Из `etl/scripts/` выполните

```bash
cd ../../docker
docker compose exec -T airflow airflow dags list-import-errors -o json
docker compose exec -T airflow airflow dags unpause etl_load_branches
docker compose exec -T airflow airflow dags list-runs -d etl_load_branches
```

5. После первого успешного запуска из другого сеанса сверьте все строки,
   состояние и журнал. [Сценарий 16](../tests/integration/airflow_e2e.py)
   также проверяет повторное применение YAML. При [прямой загрузке](../tests/integration/config_demo.py)
   от runner выполните один параметризованный `CALL etl.load(%s)` в новой
   транзакции READ COMMITTED и зафиксируйте успех. При ошибке соблюдайте
   [контракт вызова](#контракт-загрузки). Учитывайте уже выполненные
   плановые запуски, особенно при повторной доставке событий.

Чтобы проверить комплект целиком, используйте четыре команды без
`--id branches` на отдельном стенде с исходными объектами. Если у стенда
другие имена, переопределите ссылки **всех** затронутых записей в копии
`envs/dev.yaml` и передайте каталог копии через `--config-dir` каждой команде.
Например, для `in_state` в окружении со схемами `flt88` и `lab88` добавьте

```yaml
- id: in_state
  source: flt88.active_state
  target: lab88.state_dst
```

## Запуск

Команды выполняются из корня проекта в Bash. Для штатного варианта нужен доступ
к образу Enterprise 19c в Oracle Container Registry. Вход выполняется интерактивно.
На этой машине реестр потребовал авторизацию, поэтому запуск на 19c пока не проверен.

```bash
cd docker
docker login container-registry.oracle.com
export COMPOSE_PROJECT_NAME=etl19
export LAB_IMAGE=container-registry.oracle.com/database/enterprise:19.3.0.0
export LAB_PDB=ORCLPDB1 LAB_SETUP=/opt/oracle/scripts/setup
docker compose config -q
docker compose up -d --build
docker compose ps
```

Для отдельного прогона на XE 21c используйте другой проект и тома. Ниже приведён
проверенный вариант из корня проекта. Откройте отдельную оболочку Bash для XE
и закройте её после проверки. Одновременно запускать проекты можно только с разными портами.

```bash
bash
cd docker
set -a
. ./xe.env.example
set +a
export COMPOSE_PROJECT_NAME="etlxe-$(date +%s)"
docker compose config -q
docker build -t ora-pg-etl-postgres:17.5 -f Dockerfile.pg .
docker compose up -d --no-build
docker compose ps
```

Дождитесь `healthy` у трёх сервисов. Журналы доступны через `docker compose logs`.
Для проверки синтаксиса Podman используйте `podman-compose -f docker-compose.yml config`.
Порты на localhost задаются через ORA_PORT (1521), PG_PORT (5432), AF_PORT (18080).
Тестовая учётная запись Airflow — `lab`, тестовый пароль — `TestWeb421`.

Задавайте имена до первого запуска в [Compose](../docker/docker-compose.yml)
или через переменные окружения. LAB_PDB, LAB_OWNER, LAB_READER и LAB_WRITER —
простые имена Oracle в верхнем регистре. Для PostgreSQL предусмотрены PG_ADMIN,
ETL_OWNER, ETL_RUNNER, APP_OWNER, APP_SCHEMA, FILTER_SCHEMA, READ_SCHEMA, WRITE_SCHEMA,
READ_SERVER и WRITE_SERVER. AF_USER и WEB_USER задают пользователей Airflow.
Используйте разные роли, схемы и имена серверов чтения и записи.
При повторном init несовпадение привязок foreign tables и пользователей Oracle
прерывает установку. Проверить отказы можно из `docker/` командой
`python3 -u ../tests/integration/servers.py` (на XE добавьте `--xe`). Смена имён на существующем томе потребует миграции.

### Подключение Airflow

У `AF_USER` своя БД метаданных `airflow`. Для задач используйте
`PostgresHook(postgres_conn_id="lab")`. [LabBackend](../docker/lab_secrets.py)
формирует JSON подключения к БД `lab` из `ETL_RUNNER` и `RUNNER_PASS` в каждом
процессе Airflow, включая `docker compose exec`. Запись в БД метаданных
для этого подключения не нужна. Используйте только тестовые пароли.
Задайте разные имена для runner, владельцев и администратора. Для нового
проекта допустимо, например, `export ETL_RUNNER='etl runner@r9'`.
Оставьте тестовый пароль по умолчанию или задайте его до создания томов.
Для проверки используйте Hook без печати URI, окружения и реквизитов.

В образе с Python 3.11 переменная `PYTHONPATH=/opt/airflow` позволяет читать
конфигурацию из любого рабочего каталога. Пример для кода в контейнере

```python
import os
from etl.scripts.config import load_config

base = load_config()
flows = load_config(os.environ["ETL_ENV"])
```

В `/opt/airflow/etl/scripts` и `/opt/airflow/etl/config` доступны модули Р8 и YAML
только для чтения. В `/opt/airflow/dags` монтируется только `etl/dags/`.
Запуск контейнера и импорт [фабрики](dags/factory.py) не применяют YAML в БД.
Регистрацию выполняйте [отдельно](#применение-yaml).

По умолчанию `ETL_ENV=dev`. Для проверки своей копии из `docker/` в оболочке
выделенного проекта с активной .venv до `up` выполните

```bash
export ETL_CONFIG_DIR="$(mktemp -d)" ETL_ENV=dev
cp -R ../etl/config/. "$ETL_CONFIG_DIR/"
chmod 755 "$ETL_CONFIG_DIR"
python3 ../etl/scripts/check.py --env "$ETL_ENV" --config-dir "$ETL_CONFIG_DIR" --offline
docker compose config -q
docker compose up -d --no-build --wait
```

Используйте абсолютный путь к каталогу с вымышленными данными, доступными
для чтения пользователю контейнера. Сохраните экспорты для Compose и тестов,
передавайте CLI хоста те же `--env` и `--config-dir`. Внутри контейнера
путь к YAML остаётся штатным. После смены пути или окружения повторите
`docker compose up -d --no-build --wait`. Чтобы вернуться к штатному YAML,
снимите обе переменные и снова выполните `up` перед удалением временной копии.

Проверка готовности со штатными базой и dev из `docker/`

```bash
docker compose ps
docker compose exec -T airflow curl -fsS localhost:8080/health
docker compose exec -T airflow airflow jobs check --job-type SchedulerJob --local
docker compose exec -T airflow airflow dags list-import-errors -o json
docker compose exec -T airflow python /opt/airflow/tests/airflow_probe.py
```

Ожидаются три healthy, healthy у metadatabase и scheduler, один живой SchedulerJob
и `[]` ошибок импорта. Проба проверяет версии Airflow и Python, зависимости,
загрузчик и обе сессии. В `lab` ожидаются runner, READ COMMITTED и шесть отказов
42501 при прямом чтении. [Протокол Р9.1](../tests/acceptance/r9-environment.md).

### Фабрика DAG загрузки Р9.5

[factory.py](dags/factory.py) читает базу и оверрайд `ETL_ENV` через общий
`load_config`. Ошибка даже в отключённой записи прерывает импорт всего файла.
Каждый включённый id даёт отдельный `etl_load_<id>` с одной задачей `load`.
В базе все потоки выключены. Для dev ожидаются такие DAG

| DAG | Направление | Cron | Часовой пояс | Connection |
|---|---|---|---|---|
| `etl_load_in` | oracle2pg | `*/15 * * * *` | Europe/Moscow | lab |
| `etl_load_out` | pg2oracle | `5 * * * *` | UTC | lab |

`CronTriggerTimetable` использует локальное время потока с 1 января 2025 года.
`max_active_runs=1` действует в пределах одного DAG. За сериализацию записей
в общий приёмник отвечает ядро. Новые DAG создаются на паузе. Повторный
разбор сохраняет выбор оператора, в том числе для уже известного id.

**До включения** убедитесь, что Connection ведёт в нужную БД от runner.
Подготовьте [подключение администратора](#сверка-готовых-объектов). Из корня
сверьте тот же комплект dev, который смонтирован в Airflow. Проверьте
результат каждого шага и различия в предпросмотре до записи.

```bash
python3 etl/scripts/check.py --env dev --offline
python3 etl/scripts/apply_config.py --env dev --dry-run
python3 etl/scripts/apply_config.py --env dev
python3 etl/scripts/check.py --env dev
```

Дальнейшие команды выполняйте из `docker/`. Проверьте [готовность](#подключение-airflow),
отсутствие ошибок импорта, состав DAG и фактически сохранённые расписания.

```bash
docker compose exec -T airflow airflow dags list-import-errors -o json
docker compose exec -T airflow airflow dags list -o json
docker compose exec -T airflow python - <<'PY'
from airflow.models import DagModel
from airflow.models.serialized_dag import SerializedDagModel
for name in ("etl_load_in", "etl_load_out"):
    row = DagModel.get_current(name)
    dag = SerializedDagModel.get_dag(name)
    if row is None or dag is None:
        raise SystemExit(f"{name} ещё не зарегистрирован или не сериализован")
    print(name, row.last_parsed_time, row.is_active, row.is_paused,
          dag.timetable.serialize(), dag.get_task("load").op_kwargs)
PY
```

CLI читает файлы, а метаданные scheduler обновляются с задержкой. Проверьте
свежесть `last_parsed_time`, активность и совпадение полей с YAML. Если через
две минуты версия ещё старая или отсутствует, оставьте паузу и проверьте
SchedulerJob, монтирования, `ETL_ENV`, ошибки импорта и журнал обработки
`/opt/airflow/logs/scheduler/*/factory.py.log`. При ошибке разбора
прежние записи могут оставаться в метаданных.

**Запуск.** Снимайте паузу по одному DAG после сверки. При `catchup=False`
нет перебора всех пропущенных дат, но последний плановый запуск может
начаться сразу. В Airflow 2.9.3 перед первым включением посмотрите
`DagModel.get_current(name).next_dagrun` и `next_dagrun_create_after`.
Для ежедневного cron до сегодняшнего часа там может стоять вчерашняя дата.
При смене расписания дождитесь пересчёта этих полей и проверьте время в UTC.
Перед отдельным ручным запуском убедитесь, что он нужен,
нет незавершённых попыток и [признака сверки](#остановка-до-сверки-р94).
Пример для out с JSON без реквизитов

```bash
docker compose exec -T airflow airflow dags unpause etl_load_out
docker compose exec -T airflow airflow dags list-runs -d etl_load_out
docker compose exec -T airflow airflow dags trigger etl_load_out \
  --conf '{"load_mode":"full","delete_check":"none","direction":"pg2oracle"}'
docker compose exec -T airflow airflow dags list-runs -d etl_load_out
```

Сверьте результат с целью, `etl.table_state` и `etl.run_log`. Для in
используйте `etl_load_in` и `oracle2pg`. Ручной запуск на паузе останется
в очереди. [Правила conf и повторы](#задача-загрузки-р93) общие для всех DAG загрузки.

**Смена расписания или отключение.** Прекратите ручные и внешние запуски.
Дождитесь окончания работы на старой версии. До изменения файлов поставьте
DAG на паузу и ещё раз проверьте очередь и выполняющиеся запуски.

```bash
docker compose exec -T airflow airflow dags pause etl_load_out
docker compose exec -T airflow airflow dags list-runs -d etl_load_out --state queued
docker compose exec -T airflow airflow dags list-runs -d etl_load_out --state running
```

Пауза не прерывает уже выполняющуюся задачу. Если запуск попал в этот
промежуток, проверьте `airflow tasks states-for-dag-run etl_load_out <run_id>`.
Завершите работу с ним на старой версии до удаления DAG. Для продолжения
запланированных задач может понадобиться временное снятие паузы с повторной
проверкой. При `unknown` сначала выполните [сверку](#сверка-после-unknown).

- Для изменения расписания обновите `schedule` и `timezone` в YAML. Как и
  `postgres_conn_id`, эти поля остаются в файле. Повторите проверки выше,
  дождитесь нужной версии scheduler и только тогда снимите паузу.
- Для отключения явно задайте `enabled: false`, примените и проверьте YAML.
  Убедитесь, что DAG исчез из свежего разбора. Пропуск id при применении
  оставляет запись в БД со старым значением `enabled`. Сохраните состояние,
  журнал и историю Airflow. Перед возвратом id проверьте паузу, затем
  повторите процедуру с `enabled: true`.

### Ночная очистка Р9.6

[Фабрика](dags/factory.py) создаёт один `etl_retention`, если хотя бы у одного
включённого потока `oracle2pg` с профилем `State-incremental` или `State-full`
заданы `retention_col` и `retention_interval`. В штатном dev такого DAG нет.
На выделенном стенде в [копию dev](#подключение-airflow) можно добавить

```yaml
- id: in_retention
  enabled: true
- id: in_retention_full
  enabled: true
```

У обоих потоков в базе указаны `changed_at`, `30 days`, режим `rolling` и
один приёмник `app_schema.retention_dst`. Включение потока также создаёт его
DAG загрузки. Часовые пояса и cron загрузок остаются прежними.
Для очистки действует `CronTriggerTimetable` на 03:00 по Москве
(`0 3 * * *`, `Europe/Moscow`) с 01.01.2025, `catchup=False`,
`max_active_runs=1`. При первом создании DAG на паузе.

Перед изменением правил или списка задач остановите запуски очистки
и затронутых загрузок [по порядку Р9.5](#фабрика-dag-загрузки-р95).
Проверьте Connection каждого потока. Примените и сверьте именно
смонтированный комплект YAML, включая отключённых соседей общей цели.
Локальность и пригодность таблицы проверяют валидатор и PostgreSQL.
Для отключения только очистки укажите `null` для обоих полей хранения.
После удаления последнего правила из активных потоков DAG исчезнет
из нового разбора. Перед возвратом проверьте прежнюю паузу в метаданных.

В списке задач ожидаются `clean_in_retention` и `clean_in_retention_full`.
Фабрика перечисляет их по id, Airflow может исполнять их параллельно.
Каждая [задача](dags/etl_retention.py) берёт свой `postgres_conn_id`,
открывает через PostgresHook новый сеанс READ COMMITTED с autocommit
и передаёт id единственному верхнеуровневому `CALL etl.retention(%s)`.
У каждого CALL свой порог. [Процедура Р7](#очистка-по-сроку-хранения--р73)
заново берёт блокировку OID в каждой порции и сама фиксирует её.
Аргументы из ручного `conf` не используются. XCom выключен.

Перед снятием паузы дождитесь свежего разбора и сверьте расписание и
задачи в метаданных. Из `docker/` для включённого правила выполните

```bash
docker compose exec -T airflow python - <<'PY'
from airflow.models import DagModel
from airflow.models.serialized_dag import SerializedDagModel
row = DagModel.get_current("etl_retention")
dag = SerializedDagModel.get_dag("etl_retention")
if not row or not row.is_active or not dag:
    raise SystemExit("Проверьте монтирования, SchedulerJob и ошибки импорта")
print(row.last_parsed_time, row.is_paused, dag.timetable.serialize())
for task in dag.tasks:
    print(task.task_id, task.op_kwargs)
PY
docker compose exec -T airflow airflow dags list-runs -d etl_retention
```

**При ошибке** смотрите статус и лог конкретной задачи в Airflow.
Очистка не расходует номер загрузки, не вызывает `etl.log_load_error`
и не меняет watermark. При отказе SQL текущая порция откатывается,
прежние коммиты сохраняются. При потере связи проверьте также, завершился
ли CALL. Сверьте оставшиеся ключи и значения колонки хранения в цели
от роли с доступом к данным. Учитывайте другие задачи на том же OID,
возможные загрузки между порциями и сохранность строк на границе и NULL.

Автоповторов нет (`retries=0`). После устранения причины проверьте очередь
и повторите нужную задачу через Clear в Airflow. При необходимости снимите
паузу с учётом возможного планового запуска. Новый запуск всего DAG
повторит очистку для всех его потоков. Каждый повтор вычислит порог заново,
поэтому за это время могут устареть дополнительные строки.
[Протокол Р9.6](../tests/acceptance/r9-retention.md) показывает отказ
второй порции и повтор после исправления.

### Задача загрузки Р9.3

До запуска [примените YAML](#применение-yaml) и [сверьте его с БД](#проверка-потоков-и-pushdown)
для нужного окружения. Используйте тот же комплект файлов в Airflow.
На время изменения настроек остановите запуски и дождитесь завершения
активных задач. У runner нет доступа к таблице настроек для самостоятельной
сверки. Храните реквизиты в Connection и не передавайте их в `conf`.

В контейнере [фабрика Р9.5](dags/factory.py) вызывает `load_task(flow)` внутри
контекста DAG для включённой записи `Integration` из `load_config`.
[Исполнитель](dags/etl_load.py) создаёт PythonOperator с task_id `load`,
`retries=2` и `do_xcom_push=False`. Аргументы задачи содержат четыре строки
из YAML — id, профиль, базовое направление и `postgres_conn_id`. При импорте
и создании задачи подключение не открывается.

`execute_load` получает `dag_run` и `ti` от Airflow. Только для ручного запуска
читаются `load_mode`, `delete_check` и `direction`. Например, для `out`
допустимо `{"load_mode":"full","delete_check":"none","direction":"pg2oracle"}`.
Для пропущенного поля и JSON null передаётся SQL NULL. Другие типы кроме
строк и null вызывают TypeError до подключения. Остальные поля игнорируются.
При плановом запуске все три значения равны NULL. Итоговые режимы проверяет БД.

`run_load` получает `PostgresHook.get_conn` для открытия новых соединений.
Перед единственным `CALL etl.load(%s, %s, %s, %s)` исполнитель сохраняет
в `Attempt` id, время UTC, профиль и направление с учётом оверрайда.
Каждый сеанс работает в READ COMMITTED с выключенным autocommit.

| Исход | Действие исполнителя |
|---|---|
| Признак сверки установлен или проверка недоступна | Останавливает задачу до открытия сеанса загрузки, без CALL и записи в журнал |
| Другая ошибка до CALL | Передаёт исключение без записи об откате |
| Успех | Один явный commit сохраняет данные, состояние и единственный `ok` ядра. Исполнитель снимает свой признак. Сбой снятия останавливает задачу с диагностикой подтверждённого успеха |
| Ошибка CALL или сохранения признака, полный rollback подтверждён | Закрывает первый сеанс. В новом передаёт все шесть параметров [процедуре журнала](#журнал-неуспешной-попытки) и фиксирует `error`. Передаёт исходное исключение даже при сбое этой записи |
| Нет подтверждения commit загрузки или rollback | Оставляет признак, в новом сеансе пишет `unknown` и останавливает задачу. В цепочке исключений доступны `UncertainLoad` с `attempt` и `phase` и исходная причина |

Если у исключения CALL нет текста, в журнал передаётся имя его типа.
При сбое журнала исходное исключение получает примечание с типом второй
ошибки. Прерывание закрытия ресурсов даёт предупреждение и сохраняет
исход попытки. Обычными повторами управляет Airflow.

### Остановка до сверки Р9.4

[Признак сверки](dags/etl_reconcile.py) хранится в Airflow Variable по SHA-256
пары `ETL_ENV` и id. Все процессы должны использовать одно окружение и общую
БД метаданных. Перед каждой загрузкой исполнитель читает запись напрямую
через ORM Airflow. Кэш и внешние источники секретов в проверке не участвуют.
После CALL, **до отправки COMMIT**, отдельная транзакция создаёт запись
с идентификаторами DagRun и попытки, номером попытки, временем UTC и причиной.
Конфликт ключа или сбой сохранения приводит к rollback загрузки.
При неподтверждённом rollback исполнитель также пытается установить признак.
Если это не удалось, немедленно остановите поток вручную.

При остановке `AirflowFailException` отключает повторы текущей задачи.
Перезапуск Airflow, очистка задачи, ручной и плановый запуски признак
не снимают. Даже если процесс оборвался до записи `unknown`, сохранённый
признак требует [сверки](#сверка-после-unknown). После потери ответа
дополнительный rollback не устанавливает исход COMMIT. Правило действует
для всех профилей в обоих направлениях. Другие id, включая потоки
с общей целью, автоматически не останавливаются.

[Р9.3](../tests/acceptance/r9-load.md) проверяет отдельные попытки,
[Р9.4](../tests/acceptance/r9-unknown.md) — изолированные DAG с scheduler.
В [Р9.5](../tests/acceptance/r9-factory.md) проверена сохранность признака при разборе рабочих DAG.

## Проверка и повторная инициализация

Из каталога `docker/` на выделенном тестовом контуре выполните команду ниже.
Нужен Python 3.11+ без оптимизации с базой часовых поясов IANA.
До первого вызова тест проверяет версии Oracle и PostgreSQL, сверяет SHA-256 смонтированных файлов
с рабочей копией и применяет оба init. Тест перезаписывает
оба демонстрационных `catalog_dst` и оставляет их пустыми. Он сверяет полный набор
после каждого вызова, запускает две ожидаемо падающие задачи через `airflow tasks test`,
повторяет init обеих баз и проверяет сохранность результатов. Тестовый DAG находится
в `tests/integration` и не планируется scheduler.

```bash
# Для Oracle 19c
python3 -u ../tests/integration/replace.py
# Для XE 21c в отдельной оболочке
python3 -u ../tests/integration/replace.py --xe
```

Для ручного повтора init выполните команду Oracle для выбранной версии и затем команду
PostgreSQL. Параметры Oracle передаёт скрипт `01_lab.sh`. Расширение `.sql.in` исключает
повторный автоматический запуск шаблона без параметров.

```bash
# Oracle 19c
docker compose exec -T oracle bash /opt/oracle/scripts/setup/01_lab.sh
# Либо Oracle XE
docker compose exec -T oracle bash /container-entrypoint-initdb.d/01_lab.sh
# PostgreSQL
docker compose exec -T postgres bash /docker-entrypoint-initdb.d/01_lab.sh
```

Остановить контур с сохранением данных можно через `docker compose stop`.
Возобновить работу — через `docker compose start`.

## Обновление с Р8

Остановите загрузки, сохраните резервную копию и снимки данных, конфигурации,
состояния, журнала и прав. Сохраните имена ролей, схем и серверов. На стенде
пересоздайте контейнеры с новыми монтированиями на тех же двух томах.
В обеих оболочках задайте прежнее `COMPOSE_PROJECT_NAME` и тот же вариант Oracle.
В `docker/` версии Р8 выполните `docker compose down` без `--volumes`.
В `docker/` версии Р9 выполните

```bash
docker compose config -q
docker compose up -d --wait
docker compose ps
docker compose exec -T airflow airflow dags list -o json
docker inspect --format '{{range .Mounts}}{{if eq .Type "volume"}}{{.Name}} {{.Destination}}{{end}}{{end}}' \
  "$(docker compose ps -q oracle)" "$(docker compose ps -q postgres)"
```

Сверьте тома с сохранёнными перед остановкой, проверьте версии, файлы
и паузы DAG. Init на заполненных томах выполняйте [вручную для обеих СУБД](#проверка-и-повторная-инициализация).
В автоматической проверке [Р9.8](../tests/README.md#итоговая-проверка-р9)
это делает `config_upgrade.py` после сравнения исходных снимков.
Установщик PostgreSQL применяет SQL 01–04 в одной транзакции. При установке
через psql используйте тот же порядок с `ON_ERROR_STOP=1` и `--single-transaction`.

В SQL 02 удаляется только пятиаргументная процедура журнала. Если от неё
зависит другой объект, установка прервётся. Проверьте зависимости до повтора.
У новой процедуры другой OID. Учитывайте это в явных GRANT и ссылках
по точной сигнатуре. Установщик выдаёт EXECUTE настроенному runner.
При повторном init шестипараметрическая процедура сохраняет OID.
Сверьте снимки и [права](../tests/integration/access.py) до возобновления
загрузок. [Протокол Р9.2](../tests/acceptance/r9-logging.md) содержит
проверку отката установки и двух повторных init на заполненных томах.
Сопоставьте настройки БД с YAML, включая изменённые вручную поля и записи
вне YAML. Проверьте длину всех id (до 237 символов) и нужные подключения.
После согласования различий [включайте DAG по одному](#фабрика-dag-загрузки-р95).

## Обновление с Р7

1. Остановите писателей. Сохраните резервную копию, прежнюю конфигурацию,
   снимки данных, состояния и журнала. Сохраните имена ролей, схем, серверов
   и подключений. Для стенда оставьте имя проекта и оба тома.
2. Пересоздайте контейнеры с новыми монтированиями. Проверьте готовность,
   идентичность БД и контрольные суммы монтирований. На старом томе
   PostgreSQL не повторяет init автоматически. Выполните [оба init](#проверка-и-повторная-инициализация)
   явно. В SQL 02 и 04 появились функции для предварительной сверки.
3. Проверьте API и права, включая существующие ручные выдачи. Сравните
   данные и метаданные до применения YAML. Выполните автономную проверку,
   предпросмотр, регистрацию и полную проверку. Убедитесь, что повтор
   пропускает все записи. Результат загрузки проверяйте отдельно.

[Воспроизведение на заполненных томах](../tests/acceptance/stage8.md#обновление-с-р7)
использует только вымышленные данные. В Р9.1 для runner настроено
[подключение lab](#подключение-airflow). С Р9.2 вызывающая сторона может
сохранить [параметры попытки](#журнал-неуспешной-попытки) при ошибке.
[В Р9.3](#задача-загрузки-р93) проверены отдельные попытки,
[в Р9.4](#остановка-до-сверки-р94) — остановка до сверки через scheduler.
[В Р9.5](#фабрика-dag-загрузки-р95) добавлены расписания загрузки,
[в Р9.6](#ночная-очистка-р96) — ночная очистка. [Набор Р9.7](../tests/README.md#сквозная-проверка-airflow-р97)
проверяет плановые запуски рабочих DAG и повторы загрузки на отдельном стенде.

## Обновление с Р6

Сохраните имя проекта Compose, оба тома и прежние параметры окружения.
Остановите загрузки. При переходе между рабочими копиями пересоздайте
контейнеры с монтированиями из новой копии. Проверьте файлы и повторите
[оба init](#проверка-и-повторная-инициализация). На уже заполненных томах
одного запуска контейнеров недостаточно. Установщик PostgreSQL применяет
в одной транзакции файлы `01_schema.sql`, `02_load_oracle2pg.sql`,
`03_load_pg2oracle.sql`, `04_retention.sql` именно в этом порядке.

Сверьте снимки обеих БД и четырёх таблиц §7. У прежних потоков появится
`retention_mode text NOT NULL DEFAULT 'rolling'`. На стенде добавятся
пустая `retention_dst` и два отключённых потока. Из `docker/` запустите
`python3 -u ../tests/integration/access.py` (на XE добавьте `--xe`).
Роль runner получает USAGE на схему etl и EXECUTE на четыре операции
из таблицы. У неё нет доступа к данным, серверам FDW и внутренним функциям.
Если проверка выявила ручные выдачи, отзовите их и повторите проверку.
[Пример обновления](../tests/acceptance/stage7.md#обновление-с-р6) включает
сверку до и после очистки.

| Сигнатура для GRANT | Исполнение |
|---|---|
| `PROCEDURE etl.load(text,text,text,text)` | SECURITY DEFINER |
| `PROCEDURE etl.log_load_error(text,timestamptz,text,text,text,text)` | SECURITY DEFINER |
| `PROCEDURE etl.retention(text)` | SECURITY INVOKER |
| `FUNCTION etl.retention_batch(text,timestamptz,text)` | SECURITY DEFINER |

## Регрессия Р1–Р5

Сначала из корня выполните `python3 -m unittest discover -s tests/unit -v`.
После [запуска](#запуск) в той же оболочке, из каталога `docker/`, выполните
следующие команды. Нужен выделенный проект с тестовыми данными. Скрипты
перезаписывают источники `case_src`, цели State, Event и замены в обеих БД,
меняют состояние и журнал. Используйте новые тома для чистой приёмки.
Не запускайте другие загрузки до окончания всей серии.

```bash
set -e
export TMPDIR="$(mktemp -d)"
flags=()                    # Oracle 19c
# flags=(--xe)              # Раскомментируйте для отдельного стенда XE
for suite in servers fixtures relations integrity transactions keys concurrency \
             full_oracle replace events incremental full_pg delta dispatch access
do
    python3 -u "../tests/integration/$suite.py" "${flags[@]}"
done
```

Каждый скрипт проверяет версии и смонтированные файлы перед установкой.
`access.py` сверяет сигнатуру и права до и после дополнительного init.
Пробы с перегрузкой функции и лишними правами откатываются.
Журнал и состояние читает администратор стенда. У runner из операций ядра
доступны только `etl.load`, `etl.log_load_error`, [`etl.retention`](#очистка-по-сроку-хранения--р73)
и [`etl.retention_batch`](#одна-порция-retention--р72).
Храните трассы из `TMPDIR`
вне репозитория. Для разбора результатов см. [карту проверок](../tests/README.md).

## Регрессия Р1–Р6

На том же выделенном стенде сразу после [серии Р1–Р5](#регрессия-р1р5)
выполните оставшиеся пять наборов. Сохраните `flags`, `TMPDIR` и параметры
Compose. До конца серии оставьте демонстрационные потоки истории отключёнными,
их цели и состояния пустыми. В Oracle допустимы исходные leaf и stone либо
пустой history_src. Таблица case_src должна быть пустой.

```bash
for suite in history_fixtures history_core history_diff history_generation history_transactions
do
    python3 -u "../tests/integration/$suite.py" "${flags[@]}"
done
```

В [полном протоколе](../tests/acceptance/stage6.md) есть единый цикл для
20 наборов, запуск модульных тестов на Python 3.11, сверка журнала и
[обновление с Р5](../tests/acceptance/stage6.md#обновление-с-р5-на-тех-же-томах).
При обновлении оставьте прежние имена ролей, схем и серверов. Повторите оба
init и проверьте сохранность конфигурации, данных, состояний и журнала до
включения потоков History.

## Регрессия Р1–Р7

Для полного прогона используйте [единый цикл из 25 наборов](../tests/acceptance/stage7.md#запуск-регрессии).
Если [серия Р1–Р6](#регрессия-р1р6) уже пройдена, продолжите в той же оболочке
до ручного включения очистки. У обоих отключённых потоков должны быть
исходные правила и лаг пять минут, без строк в `table_state`. Проверьте,
что обе `case_src` и `retention_dst` пусты. Не занимайте имена
[контрольных объектов](#транзакции-retention--р74).

```bash
for suite in retention_fixtures retention_batch retention_calendar retention retention_transactions
do
    python3 -u "../tests/integration/$suite.py" "${flags[@]}"
done
```

## Контракт загрузки

`CALL etl.load('in')` переносит справочник из Oracle, `CALL etl.load('out')` — в Oracle.
Суффиксы `_empty` и `_bad` задают отдельные потоки с пустым и ошибочным снимками.
У каждого направления общий приёмник для этих трёх вариантов замены.

Вход — `etl.load(p_id text, p_load_mode text DEFAULT NULL, p_delete_check text DEFAULT NULL, p_direction text DEFAULT NULL)`.
NULL оставляет значение из конфигурации. Оверрайд действует один раз.
Диспетчер проверяет итоговые оси **вместе с исходным профилем** до блокировки
и записи `running`. Для полного upsert нужен отдельный поток `State-full`.
Попытка передать `full` для `State-incremental` или `Event-append` завершится ошибкой.
У State и Event проверка удалений — `none`. Для History-diff требуется `by_hash`,
для History-generation — `generation`.

| Профиль | Чтение и запись | Обработка повторов |
|---|---|---|
| State-replace | full / replace | Новые DELETE и INSERT при каждом вызове |
| State-full | full / upsert | Любой дубль ключа в источнике прерывает загрузку |
| State-incremental | incremental / upsert | На максимальной метке ключа равные проекции сворачиваются, разные вызывают ошибку |
| Event-append | incremental / append_only | Каждая копия события записывается, включая повторы внутри лага |
| History-diff (только oracle2pg) | full / diff_append | Одна версия на хэш, отсутствовавший в предыдущем успешном снимке |
| History-generation (только oracle2pg) | full / generation | Новый номер при каждом запуске, все копии строк сохраняются |

Внутренние процедуры `etl.begin_load` и `etl.finish_load` отвечают за подготовку
и завершение попытки в одной транзакции. Ветка передаёт четыре счётчика и
кандидаты watermark и номера снимка через `etl.load_result`. При замене
`updated` и `new_versions` равны нулю, `last_watermark` и `last_load_id` сохраняются.
Для проверки диспетчера из `docker/` выполните `python3 -u ../tests/integration/dispatch.py`
(для XE добавьте `--xe`). Используйте выделенный контур без параллельных загрузок,
так как тест проверяет, выделялся ли номер запуска при отказе.

[Метаданные](sql/01_schema.sql), [общий вход и загрузки в PostgreSQL](sql/02_load_oracle2pg.sql),
[проверки и upsert в Oracle](sql/03_load_pg2oracle.sql) и [очистка](sql/04_retention.sql)
применяются одной сессией psql в порядке номеров. Под транзакционной
блокировкой приёмника `etl.load` читает один
снимок во временную таблицу. При замене затем выполняются DELETE и INSERT.
При успехе вызывающая сторона фиксирует транзакцию. При ошибке прямого
`CALL etl.load(...)` она получает исходное исключение, откатывает транзакцию
и [отдельно записывает результат](#журнал-неуспешной-попытки).

Запись через oracle_fdw построчная и рассчитана на небольшие объёмы. Все потоки
на один Oracle-приёмник используют одну foreign table. Для замены и upsert
укажите `key 'true'` на каждом поле PK. Для событий ключ необязателен.
В oracle_fdw 2.7.0 значения `true`, `yes` и `on` равнозначны в любом регистре.
При изменении строки через upsert сохраняются поля вне `load_cols`, видимые
в foreign table. Для новых строк проверьте локальные DEFAULT и передачу NULL
по [правилам записи в Oracle](#state-full-из-postgresql-в-oracle--р55).
При неопределённом результате коммита [проведите сверку](#сверка-после-unknown).

Для одиночного режима Р9 передайте в psql `rs` и `filt` с именами
сервера чтения и доверенной схемы фильтров. Для записи нужен также `ws`.
В [проектном режиме Р10](#установка-р10) передайте все три списка.
Для `oracle2pg` допустимы foreign tables доверенных серверов `oracle_fdw`
и представления разрешённых схем, зависящие непосредственно от таких таблиц.
SQL фильтра проверяет администратор при настройке. Ядро отклоняет приёмники
с потомками. На время загрузки отложите переименование схем и изменение
настроек серверов. Обычный SELECT приёмника доступен во время замены.

Для проверки конкурентного DDL и границ приёмника из `docker/` запустите
`python3 -u ../tests/integration/relations.py`. На XE добавьте `--xe`.

Политики RLS, применимые к владельцу процедуры, приводят к отказу без обхода
политик. Перед отправкой в Oracle загрузка отклоняет пустые строки среди
переносимых текстовых полей. NULL и пробел различаются. Для `State-replace` исключите
правила INSERT/DELETE и пользовательские откладываемые триггеры. При замене ядро проверяет
очистку, число вставок и равенство полных наборов по переносимым полям с учётом
повторов и NULL. Для сверки нужны сопоставимые типы с поддержкой `EXCEPT ALL`.
Это добавляет чтение приёмника, включая обратное чтение через FDW.
Проверка из `docker/` выполняется командой `python3 -u ../tests/integration/integrity.py`
(на XE добавьте `--xe`).

Каждый `CALL etl.load(...)` запускайте в отдельной транзакции READ COMMITTED
без предварительного обращения к FDW. После ошибки нужен полный ROLLBACK.
Пространство двухкомпонентных advisory-ключей с первым ключом 4543564
зарезервировано для ядра. Повторный вызов под такой блокировкой отклоняется.
Чтобы не использовать старый снимок после частичного отката, перед работой
с Oracle процедура закрывает соединения oracle_fdw текущего сеанса. Открытая
запись может привести к отказу расширения. При отдельной установке дайте
владельцу ядра EXECUTE на `public.oracle_close_connections()`, как в init.
Проверка из `docker/` выполняется командой `python3 -u ../tests/integration/transactions.py`
(на XE добавьте `--xe`).

На выделенном контуре `replace.py` также переустанавливает тестовое состояние
шести потоков, добавляет маркер в `row_state` и временную строку 23 в локальный
источник. Контрольные данные приёмника для ошибок и очистки создаются заново
перед каждой попыткой. Оба init повторяются при заполненных и при пустых целях.
Из корня репозитория без Docker можно проверить сам тест командой
`python3 -m unittest discover -s tests/unit -v`.

### Журнал неуспешной попытки

До `CALL` сохраните id, время начала, профиль из конфигурации попытки и
эффективное направление с учётом разового `p_direction`. Возьмите их из
согласованных параметров запуска. У runner нет SELECT на `etl.table_config`.
Пример для psycopg2 с отдельным соединением runner в режиме READ COMMITTED
без autocommit. Здесь `direction` уже учитывает оверрайд.

```python
from datetime import datetime, timezone
import psycopg2

started = datetime.now(timezone.utc)
with conn.cursor() as cur:
    try:
        cur.execute("CALL etl.load(%s, p_direction => %s)", (flow_id, direction))
    except psycopg2.Error as exc:
        conn.rollback()
        cur.execute("CALL etl.log_load_error(%s, %s, 'error', %s, %s, %s)",
                    (flow_id, started, str(exc), direction, profile))
        conn.commit()
        raise
    conn.commit()
```

Пример обрабатывает ошибку самого CALL при подтверждённом откате.
Неопределённый исход фиксации требует [сверки](#сверка-после-unknown).
Для обоих статусов нужны непустое сообщение и отдельная транзакция.
Процедура создаёт новый `run_id`, ставит время окончания и сохраняет
четыре нуля для `error` либо четыре NULL для `unknown`.

Пятый аргумент `p_direction` и шестой `p_profile` имеют тип text и
DEFAULT NULL. Каждое пропущенное или равное NULL поле берётся из **текущей**
настройки, при её отсутствии остаётся NULL. Вызовы с четырьмя аргументами
зависят от обеих настроек, с пятью позиционными — от текущего профиля.
Оба явных значения сохранятся даже после удаления потока.

### Сверка после unknown

Команды ниже используют локальный режим Р9. Для Р10 применяйте
[операции admin и порядок ручной сверки](../docs/airflow-dags.md#сверка-после-unknown).

При записи через oracle_fdw сначала фиксируется Oracle, затем PostgreSQL.
Сбой между двумя фиксациями может оставить новые данные Oracle при прежних
состоянии и журнале PostgreSQL. Общий откат гарантирован до фиксации Oracle.

1. Приостановите DAG потока, другие DAG и все записи в ту же цель.
   Дождитесь завершения активных задач. В нужном проекте из `docker/`
   проверьте окружение и найдите признак по id, например для `out`.
   Ставьте id после `--`, чтобы начальный дефис в имени потока
   не превратил его в параметр команды.

   ```bash
   docker compose exec -T airflow printenv ETL_ENV
   docker compose exec -T airflow python -m dags.etl_reconcile -- out
   ```

   Сохраните `run_id` Airflow, `try_number`, `attempt_id`, `started_at` и причину.
   По задаче и конфигурации установите профиль, эффективное направление,
   границу дельты, ожидаемые строки и исходное сообщение. При выводе `null`
   записи нет. Если ожидаемый признак отсутствует или чтение сорвалось,
   выясните причину, оставив DAG на паузе.

   При прямом вызове SQL вызывающая сторона отдельной транзакцией
   вызывает `CALL etl.log_load_error(%s, %s, 'unknown', %s, %s, %s)`
   с параметрами `(flow_id, started, message, direction, profile)` из попытки.
   Исполнитель Airflow делает это сам. У записи четыре NULL. При подтверждённом
   откате пишите `error` с четырьмя нулями. Если в задаче есть диагностика
   неподтверждённой записи, проверьте фактическое содержимое журнала.
2. В новом соединении Oracle прочитайте приёмник. Для замены сравните весь
   снимок, для upsert сверяйте ключи, изменённые значения и сохранённые поля.
   Для событий посчитайте копии каждой строки с учётом прежнего набора и лага.
3. От роли с правом чтения сопоставьте попытки в `etl.run_log` по потоку
   и времени со значениями `last_run_id`, `last_watermark` и `updated_at`
   в `etl.table_state`. Отдельная запись `unknown` имеет собственный номер.
   Отсутствие `ok` само по себе не подтверждает откат Oracle.
   Если есть и `ok`, и `unknown`, сохраните обе записи. Для oracle2pg
   проверьте фактическую цель PostgreSQL и соответствующие данные источника.
4. Согласуйте расхождения данных и состояния вручную. Автоматического
   восстановления строк, счётчиков или watermark нет. Если результат
   не установлен, **оставьте поток остановленным**.
5. После сверки оцените риск повторной доставки и проверьте очередь запусков.
   Только если возобновление безопасно, подставьте сохранённый `attempt_id`
   проверенной попытки. Команда под блокировкой строки сравнивает идентификатор
   и отказывает при несовпадении. Удалять Variable по одному ключу опасно.

   ```bash
   docker compose exec -T airflow python -m dags.etl_reconcile --release-attempt '<attempt_id>' -- out
   docker compose exec -T airflow python -m dags.etl_reconcile -- out
   ```

   Первая команда возвращает снятую запись. После вывода `null` второй
   командой возобновите согласованные запуски. Проверьте результат
   следующей загрузки и восстановите остальные паузы по исходному состоянию.

## Фикстуры State и Event · Р5.2

Выполняйте команды в каталоге `docker/` на отдельном стенде после старта трёх
сервисов. В примере используется XE. Для 19c уберите `--xe`. Не запускайте другие
тесты параллельно на тех же томах.

```bash
python3 -u ../tests/integration/servers.py --xe
python3 -u ../tests/integration/fixtures.py --xe
```

`servers.py` временно меняет привязку, порядок колонок и часть ключа FDW,
проверяет отказ init и восстанавливает определения. Затем сверяет колонки,
ключи и выдачи прав с каталогами Oracle через SQL*Plus.

**`fixtures.py` перезаписывает обе `case_src` и по три цели в каждой БД**
(`state_dst`, `keyed_dst`, `event_dst`). После успеха они пусты. Временные маркеры
в метаданных удаляются, лаг `out_case` возвращается к пяти минутам.
Администратор стенда меняет источник Oracle и очищает локальные цели.
Для блокировки `SHARE ROW EXCLUSIVE` владельцу ядра на локальной `event_dst`
даны `INSERT` и [`MAINTAIN` в PostgreSQL 17](https://www.postgresql.org/docs/17/sql-lock.html).
Вставку и захват блокировки тест выполняет от владельца ядра.

Конфигурации ниже изначально отключены. Префикс `in_` задаёт Oracle → PostgreSQL,
`out_` задаёт PostgreSQL → Oracle. Для полного upsert можно включить `in_full`,
`in_case_full`, `out_full` и `out_case_full`.

| Суффикс | Профиль | Источник | Цель |
|---|---|---|---|
| `state` | State-incremental | `active_state` в Oracle → PG, `state_src` в PG → Oracle | `state_dst` |
| `full` | State-full | `state_src` | `state_dst` |
| `versions` | State-incremental | `versions_src` | `state_dst` |
| `case`, `peer` | State-incremental | `case_src` | одна `keyed_dst` на направление |
| `case_full` | State-full | `case_src` | `keyed_dst` |
| `event` | Event-append | `event_src` | `event_dst` |

В [fixtures.py](../tests/integration/fixtures.py) функция `seed_case(name)`
устанавливает в обеих БД один набор из `CASES`. Для поздних строк сначала
вызовите `seed_case("anchor")`, затем `seed_case("late", append=True)`.
Каждая БД фиксирует изменения отдельно. Оба `state_src` сохраняют 10 000 строк.

В `keyed_dst` за уникальность логического ключа отвечает `UNIQUE (region_id, id)`.
При записи через FDW опция `key` привязана к физическому PK Oracle
`(batch_no, record_no)`. Для новой строки Oracle задаёт пакет 7, генерирует номер,
подставляет `note='auto'` и `priority=17`. Чтобы сохранить значения при последующей
замене изменённой строки через DELETE и INSERT, нужно прочитать эти четыре поля
до удаления и передать их явно. Тест проверяет это отдельными операциями FDW.

## Фикстуры History · Р6.1

На [выделенном стенде](#запуск) из `docker/` выполните
`python3 -u ../tests/integration/history_fixtures.py --xe` (на 19c уберите
`--xe`). Запускайте отдельно от других тестов. Нужны исходные настройки
двух потоков, пустые цели History и пустая Oracle `case_src`. В Oracle
`history_src` допустимы исходные `leaf`, `stone` либо пустой набор.

| Отключённый поток | Приёмник в APP_SCHEMA | Профиль | Режим записи | Проверка удалений |
|---|---|---|---|---|
| `in_history_diff` | `history_diff_dst` | History-diff | diff_append | by_hash |
| `in_history_generation` | `history_generation_dst` | History-generation | generation | generation |

Оба потока читают `history_src` без ключа и watermark в режиме `full`.
Переносится `label`. Обе цели требуют `load_id` и `loaded_at`, только diff
требует `row_hash`. Повторы хэша допустимы. Владельцу ядра выданы INSERT
и MAINTAIN для блокировки. Реальные данные цели читает администратор стенда.

[Модуль фикстур](../tests/integration/history_fixtures.py) доступен следующим тестам.

- `seed_history(name)` заменяет снимок в Oracle, фиксирует и сверяет все строки через
  SQL*Plus и FDW. Для повтора дважды задайте `initial` (A,B). Для частичного
  исчезновения и возврата задайте `single` (A), затем снова `initial`.
  В `SNAPSHOTS` есть также `changed`, `other`, `next`, `duplicates`, `nulls`,
  `empty` и `error`. В последнем наборе метка `reject` нарушает CHECK обеих целей.
- Для проверки поля вне проекции укажите в конфигурации Oracle `case_src`
  и `load_cols=ARRAY['label']`. Вызовы `seed_excluded(changed=False)` и
  `seed_excluded(changed=True)` заменяют снимок, меняя только `id` с 1 на 2.
- `history_rows("diff")` и `history_rows("generation")` возвращают
  `Counter` кортежей в порядке колонок цели, включая время в UTC.

Скрипт временно меняет обе конфигурации, перезаписывает два источника Oracle,
выполняет прямые вставки PostgreSQL и дважды повторяет init. При выходе
восстанавливает исходные наборы и настройки, очищает тестовые цели и свои
маркеры в метаданных. Номер в последовательности журнала расходуется.
[Результаты Р6.1](../tests/acceptance/history-fixtures.md) относятся к фикстурам.

## Фикстуры retention · Р7.1

На [выделенном стенде](#запуск) из `docker/` запустите
`python3 -u ../tests/integration/retention_fixtures.py --xe`. На 19c уберите
`--xe`. Нужны пустые обе `case_src` и `APP_SCHEMA.retention_dst`, исходные
настройки двух потоков и отсутствие других писателей. Набор заменяет тестовые
данные в обеих БД. Администратор меняет настройки и наполняет таблицы.

Отключённые `in_retention` (State-incremental с watermark `changed_at`) и
`in_retention_full` (State-full без watermark) используют существующую
`READ_SCHEMA.case_src`. В общую цель с ключом `(region_id, id)` при
`load_cols = NULL` переносятся `region_id, id, label, changed_at`.
Локальные `business_date date` и `observed_at timestamptz` остаются вне проекции.
Все три поля времени допускают NULL. Исходное правило для обоих потоков
использует `rolling`, `changed_at`, 30 дней и лимит 10000. На цели у ETL_OWNER есть
SELECT, INSERT, UPDATE и DELETE. У runner нет доступа к самой таблице.

[Модуль фикстур](../tests/integration/retention_fixtures.py) можно использовать
после `lab.prepare(xe)` в следующих тестах.

- Внутри `with experiment() as marker` вызовите `configure("in_retention")`
  для включения потока с лимитом 2. При смене `column` или `days` синхронизируйте
  второй поток отдельным вызовом с `enabled=False`. Лимиты `batch` могут различаться.
- `seed_target(T)` принимает datetime с зоной, фиксирует девять строк и возвращает
  ожидаемые кортежи в порядке ключа. Для московских `timestamp` и `date` передайте
  `local_zone=ZoneInfo("Europe/Moscow")`, по умолчанию используется UTC. Для `changed_at` пять старых ключей идут от
  (1,1) до (1,5), затем следуют T, T + 1 мкс, T + 90 дней и NULL. Для
  `observed_at` порядок отличается. Набор `"repeat"` оставляет свежую строку
  и NULL, `"empty"` очищает цель. `target_rows()` читает все шесть полей,
  `metadata()` снимает четыре таблицы §7 без обращения к Oracle.
- При выходе, включая исключение, контекст возвращает исходные параметры
  `configure`, очищает цель и обе `case_src`, удаляет строки своего маркера и
  сверяет исходный снимок. Другие изменения, включая результаты собственных
  загрузок, тест должен убрать до выхода. Номер маркера в последовательности
  журнала расходуется. После принудительного прерывания используйте новый
  проект с чистыми томами. Повторный init сохраняет данные и ручные настройки.

[Протокол Р7.1](../tests/acceptance/retention-fixtures.md) описывает проверки
фикстур. Саму очистку проверяет [сценарий 12](../tests/acceptance/retention.md).

## Одна порция retention · Р7.2

На выделенном стенде после `retention_fixtures` выполните из `docker/`
`python3 -u ../tests/integration/retention_batch.py --xe` (на 19c без `--xe`).
Требования к исходным данным и восстановлению те же, что у
[фикстур](#фикстуры-retention--р71). [Протокол](../tests/acceptance/retention-batch.md)
описывает прямой вызов. Для полного цикла используйте [процедуру Р7.3](#очистка-по-сроку-хранения--р73).

Установщик подключает `04_retention.sql` после 03 в общей транзакции.
Администратор включает поток и задаёт `retention_col`, положительный
`retention_interval` и `retention_batch` (по умолчанию 10000). Допускаются
только локальные цели `oracle2pg` с `State-incremental / incremental` либо
`State-full / full`, записью `upsert` и режимом удаления `none`. Это касается
всех потоков на одном OID, даже отключённых. У соседа без правила колонка
и срок одновременно NULL. Иначе должны совпадать колонка, точный интервал
и `retention_mode` даже у отключённого соседа.
Месяц и 30 дней различаются. Лимит берётся у вызываемого потока.

Пример для psql от runner после включения `in_retention`. Используйте
autocommit и READ COMMITTED. Каждый SELECT выполняйте в отдельной транзакции.

```sql
SELECT b.p_cutoff, b.p_rule, b.p_deleted
FROM etl.retention_batch('in_retention', NULL) AS b \gset
\echo :p_cutoff :p_deleted
-- Если удалено больше нуля, продолжайте с обоими возвращёнными значениями.
SELECT b.p_cutoff, b.p_rule, b.p_deleted
FROM etl.retention_batch('in_retention', :'p_cutoff', :'p_rule') AS b;
```

Функция возвращает одну строку даже при нуле. Раскрытие составного результата
через `(...).*` может вызвать функцию несколько раз. Первая команда определяет
порог от `statement_timestamp()` по режиму хранения. Явный конечный порог разрешён только
до этой границы включительно. При продолжении передавайте неизменные порог
и маркер. Маркер учитывает режим, права и срок проверяются заново.
После изменения правила начните новый запуск. Отдельные порции фиксирует
вызывающая сторона, откат отменяет только текущую транзакцию.

Под общей с загрузкой блокировкой цели удаляются самые старые строки строго
до порога, при равенстве возраста порядок задаёт `ctid`. Зона для `date` и
`timestamp` зависит от режима. Значение `timestamptz` всегда задаёт момент.
Равенство порогу и NULL сохраняются. Функция не читает Oracle, не расходует
номера запусков и не меняет метаданные. Нужны SELECT и DELETE у владельца
ядра. Операция отклоняет наследование, секционирование, применимую RLS,
включённые правила, пользовательские триггеры DELETE и входящие внешние
ключи с CASCADE, SET NULL или SET DEFAULT при удалении.

## Календарный retention · Р7.2а

При обновлении с Р6 или Р7.2 все прежние потоки получают `retention_mode = 'rolling'`.
Повторный init сохраняет сделанный выбор. Начинайте новый запуск после
обновления, поскольку маркер Р7.2 не содержит режима.

| Режим | Граница, начиная с которой строки остаются | Зона для timestamp и полуночи date |
|---|---|---|
| `rolling` (по умолчанию) | Начало команды минус конечный положительный интервал. Порог строго в прошлом | UTC |
| `calendar_month` | Первое число текущего месяца в 00:00 минус N − 1 месяцев | Europe/Moscow |
| `calendar_year` | 1 января текущего года в 00:00 минус N − 1 лет | Europe/Moscow |

Текущий период входит в N. Для календарных режимов задайте целое положительное
число периодов без дней и времени. PostgreSQL хранит годы и месяцы общим
числом месяцев. Для годового режима оно должно делиться на 12. Так, при запуске
15 июня 2026 года 24 месяца сохраняют строки с 1 июля 2024 года, а два года
с 1 января 2025 года. Часовой пояс сеанса и расписание потока на расчёт не влияют.

Ровно в начале периода при N = 1 порог совпадает с началом команды.
При пороге 1 ноября 2026 года в 00:00 по Москве строка с
`timestamp '2026-10-31 22:00'` удаляется, а `timestamptz '2026-10-31 21:00+00'`
остаётся. Явный порог внутри суток не округляется. Если он позже полуночи,
`date` этих суток уже подлежит удалению.

Администратор задаёт правило через SQL. Для двух потоков стенда включаем
только инкрементальный и синхронизируем правило общей цели одной командой.

```sql
UPDATE etl.table_config
SET enabled = (id = 'in_retention'),
    retention_col = 'changed_at', retention_mode = 'calendar_month',
    retention_interval = interval '2 months', retention_batch = 10000
WHERE id IN ('in_retention', 'in_retention_full');
```

Затем runner запускает [процедуру](#очистка-по-сроку-хранения--р73)
или [одну порцию](#одна-порция-retention--р72).
Смена режима между порциями прерывает запуск даже при том же пороге.
Этот фрагмент записи YAML можно проверить автономно и [применить в БД](#применение-yaml).

```yaml
retention_col: changed_at
retention_mode: calendar_month
retention_interval: 2 months
retention_batch: 10000
```

До ручной настройки на выделенном стенде после `retention_batch` выполните
из `docker/` команду `python3 -u ../tests/integration/retention_calendar.py --xe`.
Для 19c уберите `--xe`. Действуют [условия Р7.1](#фикстуры-retention--р71).
[Протокол Р7.2а](../tests/acceptance/retention-calendar.md) включает обновление
с Р7.2 и сверку границ.

## Очистка по сроку хранения · Р7.3

На тестовом стенде после проверок администратор может включить хранение
за последние 30 дней. Обе конфигурации ссылаются на одну таблицу, поэтому
настройте их вместе. Правило распространяется на все строки таблицы.

```sql
UPDATE etl.table_config
SET enabled = (id = 'in_retention'),
    retention_col = 'changed_at', retention_interval = interval '30 days',
    retention_mode = 'rolling', retention_batch = DEFAULT
WHERE id IN ('in_retention', 'in_retention_full');
```

Проверьте [ограничения общей цели](#одна-порция-retention--р72), в том числе
у отключённых потоков. Для календарного срока используйте
[настройку по Москве](#календарный-retention--р72а). Зафиксируйте изменения
до вызова. В новом сеансе psql под ролью runner выполните команды по отдельности.

```sql
\set AUTOCOMMIT on
SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL READ COMMITTED;
CALL etl.retention('in_retention');
```

Передавайте `CALL` отдельной командой без `BEGIN`, в том числе при запуске
из клиента с автоматическим открытием транзакций. Процедура
`etl.retention(p_id text)` работает с правами вызывающего. В первой порции
функция определяет порог от начала CALL и возвращает маркер правила.
Для всех порций сохраняются оба значения. Строки на границе, более новые
и NULL остаются. Каждая порция заново берёт ту же блокировку по OID, что
и загрузка. COMMIT освобождает её после каждой порции, включая нулевую.
Поэтому вызов внутри явной транзакции завершится ошибкой даже на пустой цели.

Очистка не читает Oracle, не меняет настройки, watermark или `row_state`,
не создаёт `run_id` и записей в `run_log`. При ошибке текущая порция
откатывается, предыдущие коммиты сохраняются. Проверьте остаток в цели,
правила всех соседей и права владельца ядра. После устранения причины
повторите отдельный CALL. Он заново определит порог, поэтому за время
между запусками могли устареть и другие строки. Для `rolling` отсчёт идёт
от начала новой команды в UTC, для календарных режимов он зависит от
текущего месяца или года по Москве.

Между порциями возможна загрузка на том же OID. Удаление максимальной
метки из цели не сдвигает границу следующей дельты. Строка из окна
`safety_lag` может появиться снова, как и строка из полного снимка.
Для проверки результата сверяйте саму цель с учётом последующих загрузок.

Для [сценария 12](../tests/acceptance/retention.md) до ручной настройки
выполните из `docker/` команду `python3 -u ../tests/integration/retention.py --xe`
на Python 3.11+ с базой часовых поясов IANA. На 19c уберите `--xe`.
Нужны [условия Р7.1](#фикстуры-retention--р71) и отсутствие строк
`table_state` у обоих потоков. Тест занимает несколько соединений,
временно заполняет состояния и восстанавливает фикстуры при выходе.
Сценарий 12 пройден на XE. Приёмка на Oracle 19c требует доступа к образу.

## Транзакции retention · Р7.4

После сценария 12 запустите из `docker/` на том же отдельном стенде
`python3 -u ../tests/integration/retention_transactions.py --xe`.
На 19c уберите `--xe`. Сохраните исходный лаг пять минут и освободите
имена `r74_copy`, `r74_ref` в прикладной схеме и id `r74_peer`.
Во время проверки исключите другие записи на стенде. Набор меняет обе
`case_src`, правила и тип колонки цели. При выходе он восстанавливает
фикстуры и удаляет свои записи состояния и журнала. Номера попыток расходуются.

[Межсессионные проверки](../tests/acceptance/retention-transactions.md)
показывают, как между порциями может выполниться другая операция на том же OID.
Если во время первого ожидания изменилось допустимое правило на прежней цели,
первая порция применит его. После её фиксации смена правила прервёт CALL.
Следующая инкрементальная загрузка отсчитывает дельту от сохранённого
watermark даже после удаления максимума. Полный снимок может вернуть
просроченную строку, если она осталась в источнике.

## Работа с историей

Пример для выделенного стенда после завершения тестов. Администратор
проверяет настроенные источник и цели и включает обе конфигурации.
В первой проекции `label` задан явно, во второй выбрано пересечение без
служебных полей. Оба источника читаются целиком. У diff даже непереносимые
поля участвуют в хэше.

```sql
BEGIN;
UPDATE etl.table_config
SET enabled = true,
    load_cols = CASE WHEN profile = 'History-diff' THEN ARRAY['label'] END
WHERE id IN ('in_history_diff', 'in_history_generation')
RETURNING id, direction, source, target, profile, load_mode, write_mode,
          delete_check_mode, load_cols, row_hash;
COMMIT;
```

От runner, с autocommit и READ COMMITTED, выполните два отдельных вызова.
Именованные аргументы показывают допустимые разовые оверрайды.

```sql
CALL etl.load('in_history_diff', p_delete_check => 'by_hash');
CALL etl.load('in_history_generation', p_load_mode => 'full');
```

Администратор может сверить последнюю успешную попытку и узнать, какие
хэши присутствовали в последнем снимке. При неудаче смотрите также более
поздние строки `run_log` по id потока. У runner нет SELECT на метаданные.

```sql
SELECT s.id, s.last_load_id, r.run_id, r.status, r.inserted, r.updated,
       r.deleted, r.new_versions
FROM etl.table_state s JOIN etl.run_log r ON (r.id, r.run_id) = (s.id, s.last_run_id)
WHERE s.id IN ('in_history_diff', 'in_history_generation');

SELECT h.row_hash, h.first_seen_load, h.last_seen_load,
       h.last_seen_load = s.last_load_id AS present
FROM etl.row_state h JOIN etl.table_state s USING (id)
WHERE h.id = 'in_history_diff';
```

На исходных leaf и stone первая загрузка даёт 2/0/0/2 у diff и 2/0/0/0
у generation. Повтор даёт 0/0/0/0 и 2/0/0/0 соответственно. Пустой снимок
даёт четыре нуля и продвигает номер у обоих профилей. У diff все прежние
хэши становятся отсутствующими, у generation видимым остаётся предыдущее
непустое поколение. После подтверждённого отката повтор использует тот же
свободный номер снимка. Номера журнала могут иметь пропуски.
Перед изменением состава или порядка полей источника diff оцените, какие
хэши поменяются. При сохранении истории сохраняйте и состояние потока.

## Внутренний контракт History · Р6.2

Для исторических профилей Oracle → PostgreSQL действует общий порядок в одной
транзакции READ COMMITTED.

1. `etl.begin_load` проверяет объекты и колонки до ожидания и повторно под
   блокировками. Транзакционная advisory-блокировка по OID цели предшествует
   чтению состояния и источника. Процедура возвращает список переносимых
   полей `p_columns`, прежнее состояние `p_state` и номер запуска `p_run_id`.
2. `etl.stage_history` принимает конфигурацию и эти три значения. Возвращает
   имя временной таблицы в `pg_temp`, экранированное имя приёмника, число строк,
   `p_load_id = coalesce(p_state.last_load_id, 0) + 1` и единый `p_loaded_at`.
   Номер и время вычисляются до чтения, в том числе для пустого снимка.
3. Через `stage_snapshot` и `stage_source` выполняется один SELECT. Временная
   таблица diff содержит **все** поля настроенной foreign table или представления
   в порядке источника, включая поля вне `load_cols`. Это вход для хэша.
   Для generation снимок содержит только `p_columns`. В INSERT каждой ветки
   используйте `p_columns` и служебные значения, передавая номер и время
   параметрами для всех строк. Хэш и запись версий относятся к Р6.3.
4. После успешной записи вызовите `etl.finish_load`. Поля `etl.load_result`
   по порядку — `inserted`, `updated`, `deleted`, `new_versions`,
   `watermark_candidate timestamp`, `load_id_candidate bigint`. Все четыре
   счётчика обязательны. История передаёт NULL для watermark и новый номер
   даже при нуле вставок. Профили Р5 передают NULL для номера. NULL сохраняет
   прежнее значение соответствующего поля. Состояние и перевод активного
   запуска в `ok` фиксируются вместе. При ошибке откатите транзакцию целиком.

У каждой конфигурации History-generation должен быть отдельный OID приёмника
среди всех потоков, включая отключённые. Проверка работает с обеих сторон.
Для прочих профилей сохраняется сериализация записей в общую цель.

Для истории нужны доступные владельцу ядра на INSERT поля `load_id bigint`
и `loaded_at timestamptz`, для diff также `row_hash text`. Сверяется базовый тип
колонки. Исключите вычисляемые поля, IDENTITY ALWAYS и применимую к владельцу
ядра RLS. Все три имени зарезервированы в явном `load_cols` обоих профилей.
При обновлении с Р5 установщик добавляет шестое поле через ALTER TYPE
и сверяет порядок, имена и типы. Права runner остаются прежними.

На выделенном стенде с исходными фикстурами из `docker/` выполните
`python3 -u ../tests/integration/history_core.py --xe` (на 19c уберите `--xe`).
[Проверка Р6.2](../tests/acceptance/history-core.md) использует временную цель
и тестовые записи состояния и журнала, создаёт и удаляет `etl.wait_history`,
повторяет init и расходует номера запусков. Запускайте отдельно от других тестов.

## History-diff · Р6.3

Укажите в `etl.table_config` направление `oracle2pg`, профиль `History-diff`,
режимы `full`, `diff_append`, `by_hash` и `row_hash=true`, как у `in_history_diff`.
Ключ источника и watermark не требуются. В стенде администратор может включить
поток командой `UPDATE etl.table_config SET enabled=true WHERE id='in_history_diff';`.
После фиксации запустите CALL от runner в отдельной транзакции.

```sql
CALL etl.load('in_history_diff');
```

Приёмнику нужны [служебные колонки и права](#внутренний-контракт-history--р62).
Не задавайте UNIQUE на `row_hash` в приёмнике. Одинаковая строка после
исчезновения записывается ещё раз с новым `load_id` и общим для снимка
`loaded_at`. Исключите правила INSERT и триггеры, меняющие данные приёмника.
Ядро только добавляет строки и сверяет их число без чтения цели. Подавление
вставки вызывает ошибку, подмена значения триггером при том же числе вставок
останется незамеченной.

1. После блокировки цели `etl.stage_history` читает источник одним SELECT.
   Для `md5(ROW(s.*)::text)` существенны **все поля и их порядок** в настроенной
   foreign table или представлении. Даже изменение поля вне `load_cols` создаёт
   новую версию. Для вычисления хэша ядро временно задаёт `DateStyle='ISO, YMD'`,
   `TimeZone='UTC'`, `IntervalStyle='postgres'`, `bytea_output='hex'`,
   `extra_float_digits=1` и `lc_monetary='C'`.
2. `etl.stage_history_hashes` оставляет одну строку на хэш. Предыдущий снимок
   состоит из записей `etl.row_state` этого потока с `last_seen_load`, равным
   предыдущему `last_load_id`. Для отсутствовавших в нём хэшей
   `etl.append_history_diff` вставляет явный список полей или пересечение
   плюс три служебные колонки. В журнале `inserted = new_versions` по числу
   вставок, `updated = deleted = 0`.
3. Для всех присутствующих хэшей обновляется `last_seen_load`. При первом
   появлении также задаётся `first_seen_load`. Исчезнувшие хэши сохраняют
   оба номера. Пустой снимок и повтор продвигают `last_load_id`. История,
   состояние и успешная запись журнала фиксируются вместе.

Из `docker/` на отдельном стенде с исходными отключёнными потоками выполните
`python3 -u ../tests/integration/history_diff.py --xe` (на 19c уберите `--xe`).
Нужны пустые `history_diff_dst`, состояние diff и Oracle `case_src`.
В `history_src` допустимы исходные `leaf`, `stone` либо пустой набор. Тест
временно включает поток, меняет источники, создаёт триггеры аудита, повторяет
init и очищает свои версии, состояние и записи журнала между сериями.
Номера запусков расходуются. Трассы auto_explain остаются в `TMPDIR`.
[Протокол сценария 08](../tests/acceptance/history-diff.md) содержит результаты на XE.

## History-generation · Р6.4

Для отдельного приёмника задайте в `etl.table_config` направление `oracle2pg`,
профиль `History-generation` и режимы `full / generation / generation`.
Ключ, watermark и хэш не требуются. Нужны [служебные колонки и права](#внутренний-контракт-history--р62).
Цель должна допускать одинаковые строки в одном поколении. Исключите правила
INSERT и триггеры, меняющие данные. Два потока не могут ссылаться на этот
приёмник даже при отключении одного из них.

На стенде администратор включает поток и фиксирует изменение.

```sql
UPDATE etl.table_config SET enabled=true WHERE id='in_history_generation';
```

Затем от runner в отдельной транзакции READ COMMITTED выполните
`CALL etl.load('in_history_generation');`. После COMMIT прикладной владелец
может прочитать последнее непустое поколение. Для стандартного имени схемы
запрос выглядит так.

```sql
SELECT label, load_id, loaded_at FROM app_schema.history_generation_current;
```

Под блокировкой цели ядро берёт следующий номер из состояния потока.
`etl.stage_history` читает полную проекцию одним SELECT во временную таблицу.
`etl.append_history_generation` вставляет все строки, включая NULL и повторы,
с одним `load_id` и одним `loaded_at`. Если триггер подавит часть вставок,
расхождение с размером снимка вызовет ошибку. Подмену значений при том же
числе вставок ядро не выявляет. Объём истории растёт на размер каждого снимка.

При успехе `inserted` равен числу вставленных строк, `updated`, `deleted` и
`new_versions` равны нулю. Сохраняются `last_watermark` и весь `etl.row_state`.
Даже пустой снимок продвигает `last_load_id`. Представление выбирает строки
с `max(load_id)` в `history_generation_dst`. До первой вставки оно пусто.
Например, если пустой снимок получил номер 4 после непустого 3, представление
по-прежнему показывает 3. Следующий успешный снимок получит номер 5.
При откате номер не расходуется. Ошибку записывает вызывающая сторона
по [общему контракту](#контракт-загрузки).

Для [сценария 09](../tests/acceptance/history-generation.md) из `docker/` на
выделенном стенде выполните `python3 -u ../tests/integration/history_generation.py --xe`
(на 19c уберите `--xe`). Оставьте оба потока History отключёнными с исходными
настройками, цель и состояние generation пустыми. В Oracle `history_src` допустимы
`leaf`, `stone` либо пустой набор. Тест сам включает поток, меняет источник,
добавляет маркер в `row_state`, проверяет операции триггерами аудита и повторяет
init. Между сериями очищает тестовую цель, своё состояние, маркер и записи
журнала. Номера запусков расходуются, трассы остаются в `TMPDIR`.

## Ключи и переносимые колонки · Р5.3

Внутри `etl.begin_load` проверка выполняется до ожидания и повторяется под
блокировками до чтения состояния. Для upsert каждый элемент `key_cols` должен
входить в переносимые колонки. Укажите непустой одномерный список точных имён
без NULL и повторов. Явный `load_cols` задаёт порядок полей. При NULL используется
пересечение по именам в порядке приёмника без `load_id`, `loaded_at`, `row_hash`.

- Для PostgreSQL нужен допускающий `ON CONFLICT` первичный ключ или ограничение
  UNIQUE ровно по этим колонкам. Порядок ключей свободный, поля INCLUDE не учитываются.
  Самостоятельного уникального индекса недостаточно. Даже при наличии подходящего
  ограничения второй DEFERRABLE UNIQUE на том же наборе делает запись невозможной.
- Для Oracle ядро ищет хотя бы одну активную опцию `key` у цели для `replace`
  и `upsert`. Для `append_only` она необязательна. При настройке стенда init Oracle
  сверяет физические PK и уникальность бизнес-ключа по каталогу, init PostgreSQL
  проверяет позиции колонок и отметки всех частей PK. После изменения схемы или
  настроек повторите сверку через `servers.py`.

Из `docker/` выполните по очереди на выделенном контуре XE (для 19c уберите `--xe`).

```bash
python3 -u ../tests/integration/servers.py --xe
python3 -u ../tests/integration/keys.py --xe
```

`keys.py` вызывает внутренние операции от владельца с откатом, расходует номера
запусков и временно создаёт `etl.wait_key` для двух сессий. Если Oracle-цель
`catalog_dst` пуста, тест добавляет контрольную строку и удаляет её после опытов.

## State-full из Oracle в PostgreSQL · Р5.4

Для полного upsert укажите `oracle2pg`, `State-full`, `full`, `upsert`, `none`.
Оверрайд `full` для `State-incremental` отклоняется. На выделенном стенде можно
проверить поток из 10 000 строк без сохранения данных и настроек. Выполните
в psql от администратора с переменной `etl_runner`, заданной как в init.

```sql
BEGIN;
UPDATE etl.table_config SET enabled=true WHERE id='in_full';
SET LOCAL ROLE :"etl_runner";
CALL etl.load('in_full');
RESET ROLE;
SELECT * FROM etl.run_log WHERE id='in_full' ORDER BY run_id DESC LIMIT 1;
ROLLBACK;
```

Ядро читает источник одним SELECT. Любой NULL в ключе и повтор ключа даже
у идентичных строк вызывают ошибку с именем потока и значениями ключа.
Снимок и набор изменений хранятся в отдельных временных таблицах до конца
транзакции. Для сравнения нужны сопоставимые типы с поддержкой `IS DISTINCT FROM`
и `EXCEPT ALL`. Учитывайте ограничения INSERT и значения по умолчанию для
пропущенных полей. Исключите правила INSERT/UPDATE, отложенные триггеры
и побочные изменения данных приёмника триггерами.

Новые строки вставляются с проверкой конфликта. Для существующих строк
в SET попадают только изменённые неключевые поля. Каждому набору изменённых
полей соответствует отдельный оператор. При переносе одних ключей возможны
только вставки. Отсутствующие строки остаются в таблице. Ядро сверяет число
записей и значения изменений после DML. Журнал содержит логические `inserted`
и `updated`, два остальных счётчика равны нулю. При успехе меняются только
`last_run_id` и `updated_at` в состоянии потока.

Из `docker/` запустите `python3 -u ../tests/integration/full_pg.py --xe`
(для 19c уберите `--xe`). Запускайте отдельно от других тестов. Тест временно
включает `in_case_full`, перезаписывает его состояние и локальную `keyed_dst`,
заменяет и затем очищает обе `case_src`. Для трассировки в тестовом сеансе
используется `auto_explain`. Процедуру вызывает runner.

## State-full из PostgreSQL в Oracle · Р5.5

Для полного upsert в Oracle задайте направление `pg2oracle`, профиль `State-full`
и оси `full / upsert / none`. Действуют общие правила снимка и ключей выше.
В Oracle обеспечьте уникальность `key_cols` и отметьте все поля физического PK
опцией `key` в общей foreign table. Эти два ключа могут различаться.

После одного чтения источника ядро проверяет ключи и отклоняет переносимые
пустые строки. Сравнение по бизнес-ключу учитывает NULL. До первого DELETE
во временной таблице PostgreSQL уже есть и новые строки, и полные замены
для изменённых. Строки вне снимка и совпавшие версии сохраняются. При повторе
без изменений и пустом снимке DML приёмника нет.

- Для изменённой строки ядро удаляет прежнюю версию и вставляет новую
  со всеми полями foreign table. Вне проекции оно сохраняет видимые через FDW
  значения, в том числе технический PK. Поля Oracle, отсутствующие в определении
  foreign table, ядро прочитать и восстановить не может. При повторной вставке
  значение такого поля определяет Oracle. Отобразите все необходимые поля
  в правильном порядке с типами, допускающими перенос без потерь.
- Новые строки вставляются по переносимым колонкам. Для остальных полей
  foreign table PostgreSQL подставляет локальный DEFAULT либо NULL.
  Обычный DEFAULT в Oracle при переданном NULL не срабатывает. На стенде
  используются `DEFAULT ON NULL` и `GENERATED BY DEFAULT ON NULL AS IDENTITY`.
  Для замены должна быть разрешена явная вставка сохранённых значений.
- Физически удаляется `updated` строк и вставляется `inserted + updated`.
  Ядро проверяет число строк и перечитывает цель для сверки значений через
  `EXCEPT ALL`. В журнале `deleted` и `new_versions` равны нулю. Состояние
  сохраняет `last_watermark` и `last_load_id`.

Используйте небольшие таблицы. Помимо построчного DML, учитывайте чтение
всей цели и возможную блокировку строк за пределами обновляемых ключей
при отборе для DELETE через FDW. Исключите посторонних писателей, правила
INSERT/DELETE и побочные эффекты триггеров или каскадных удалений. До фиксации
ошибка приводит к общему откату. При сбое между коммитами Oracle и PostgreSQL
действует порядок сверки для `unknown` из раздела «Контракт загрузки» (ФТ-37).

На выделенном контуре из `docker/` выполните
`python3 -u ../tests/integration/full_oracle.py --xe` (для 19c уберите `--xe`).
Тест перезаписывает Oracle `keyed_dst`, состояние `out_case_full` и обе
`case_src`, которые затем очищает. Временно включает поток, устанавливает
тестовые триггеры на foreign table и проверяет локальный DEFAULT.
После фиксации и отката сверяет данные через SQL*Plus.

## Внутреннее чтение дельты · Р5.6

В обоих направлениях `etl.begin_load` проверяет конфигурацию до ожидания и
под блокировками. Для `incremental` укажите точное имя поля `watermark_col`
в источнике. Подходит `timestamp without time zone` с любой точностью PostgreSQL
или домен над этим типом. Поле `timestamptz` требует предварительного приведения
к согласованному времени без часового пояса в источнике.

После блокировки приёмника по OID и обновления соединений FDW `begin_load`
читает `etl.table_state`. Внутренняя процедура `etl.stage_source` получает
это состояние и создаёт временную таблицу одним SELECT.

- Если строки состояния нет или `last_watermark IS NULL`, граница равна
  `1970-01-01 00:00:00`. Иначе из `last_watermark` вычитается `safety_lag`.
  По умолчанию и при явном NULL лаг равен пяти минутам. Ноль отключает
  перекрытие. Отрицательный лаг и сдвиг границы вперёд отклоняются.
- В выборку попадают только метки строго больше границы. NULL пропускается.
  `etl.delta_predicate` формирует литерал TIMESTAMP в ISO с сохранением
  микросекунд. При чтении представления действует исходный DateStyle сеанса.
  Бизнес-фильтр остаётся в представлении, например `oracle_filt.active_state`.
- Если метка исключена из `load_cols` или отсутствует в приёмнике,
  она добавляется только во временную таблицу. Для DML используйте список
  переносимых полей из `begin_load`. Техническая метка не может быть частью
  `key_cols`.
- Процедура возвращает максимум меток всей прочитанной дельты до обработки
  версий. После успешного DML `etl.finish_load` принимает кандидата в
  `etl.load_result.watermark_candidate`. Пустая дельта и строки из перекрытия
  не снижают сохранённую метку. Откат отменяет изменения состояния и журнала.

На выделенном контуре из `docker/` запустите
`python3 -u ../tests/integration/delta.py --xe` (для 19c уберите `--xe`).
Скрипт заменяет обе `case_src`, затем очищает их, расходует номера запусков
и временно добавляет строки состояния для двухсеансовых проверок и отката.
Успешные пробы записывают данные во временный приёмник. Ошибку INSERT
тест вызывает на обеих `keyed_dst`. В конце проверяется сохранность конфигурации,
состояния и журнала. Скрипт выводит SELECT из трассировки и
[`EXPLAIN (FORMAT JSON)` для сценария 14](../tests/acceptance/delta-plan.json).

## Event-append в обоих направлениях · Р5.7

Используйте этот профиль только для источника, который добавляет строки
(insert-only). Изменения и удаления прежних событий не синхронизируются.
Задайте `incremental / append_only / none`, поле `watermark_col` и направление
`oracle2pg` или `pg2oracle`. Оверрайд `full` отклоняется до записи `running`.
Для пробы на стенде включите `in_event` или `out_event` и вызовите
`CALL etl.load('in_event')` или `CALL etl.load('out_event')` в отдельной транзакции.

Ядро вставляет всю дельту одним INSERT по переносимым колонкам. Оно сохраняет
одинаковые события и совпадающие метки. `key_cols`, PK и UNIQUE не требуются.
Цель должна допускать повторы. Исключите правила INSERT и триггеры, меняющие
данные. Ядро сверяет число вставок с размером дельты без чтения строк цели.
При расхождении вызов завершается ошибкой. Пустая дельта не вызывает DML
приёмника. При успехе `inserted` равен числу вставок, остальные счётчики нулевые.

**Повторная доставка создаёт дубли.** При метке 12:05 и лаге пять минут
следующий запуск снова вставит все события строго после 12:00, включая
поздно зафиксированные. При нулевом лаге пройдут только метки строго после
12:05. Позднее событие с меткой 12:05 тогда будет пропущено. После ошибки
до фиксации откатите транзакцию. При неопределённом исходе записи в Oracle
перед повтором сверьте также число копий каждого события по ФТ-37.

Из `docker/` запустите `python3 -u ../tests/integration/events.py --xe`
(для 19c уберите `--xe`). На выделенном стенде тест перезаписывает обе
`event_dst` и состояния `in_event`, `out_event`. На время вызовов он подставляет
обе `case_src` вместо штатных источников и затем очищает их. Oracle после
фиксации и отката читается через новое соединение SQL*Plus.

## State-incremental в обоих направлениях · Р5.8

Задайте `incremental / upsert / none`, направление, `watermark_col` и полный
список `key_cols`. Действуют [требования к ключам](#ключи-и-переносимые-колонки--р53)
и [правила границы дельты](#внутреннее-чтение-дельты--р56).
На стенде включите, например, `in_versions` или `out_versions`, затем от runner
вызовите `CALL etl.load('in_versions')` или `CALL etl.load('out_versions')`.
Для полного upsert настройте отдельный поток `State-full`. Разовый `full`
для `State-incremental` отклоняется до начала загрузки.

Ядро читает дельту одним SELECT и вычисляет её общий максимум до выбора версий.
Дальнейшая обработка идёт во временных таблицах PostgreSQL.

1. NULL в любой части ключа строки дельты прерывает загрузку.
2. Для каждого ключа остаются строки с его максимальной меткой. Например,
   две разные строки за 10:00 и одна за 10:05 дают строку за 10:05.
3. Совпавшие по всем переносимым значениям копии с этой меткой дают одну
   строку. Два NULL равны для этой проверки. NULL и значение различаются.
   При различиях ядро сообщает поток и ключ до первого DML приёмника.
   Поля вне проекции не влияют на сравнение.

Ядро сопоставляет результат с приёмником так же, как при полном upsert.
В PostgreSQL используется `ON CONFLICT`. В Oracle только изменённые строки
заменяются через DELETE и INSERT с сохранением остальных полей foreign table.
Для новых строк учитывайте [ограничения DEFAULT и построчной записи](#state-full-из-postgresql-в-oracle--р55).
Строки, исчезнувшие из источника, сохраняются. В журнал попадают логические
`inserted` и `updated`, а `deleted` и `new_versions` равны нулю.

**Свежесть определяется в пределах текущей дельты.** Отдельной метки для
каждого ключа нет. Если в следующей дельте по ключу осталась только старая
версия из перекрытия, она может заменить прежнее значение. Общий watermark
потока при этом не снижается. Более новый максимум продвигает его даже
при нуле изменений, например когда метка исключена из `load_cols`.
Пустая дельта и откат сохраняют watermark.

На выделенном стенде из `docker/` запустите последовательно следующие команды
(для 19c уберите `--xe`).

```bash
python3 -u ../tests/integration/dispatch.py --xe
python3 -u ../tests/integration/incremental.py --xe
```

`incremental.py` заменяет обе `case_src`, обе `keyed_dst` и состояния
`in_case`, `out_case`. Скрипт очищает источники после опытов, возвращает
настройки и оставляет результаты загрузок в целях и журнале. Проба
`in_state` для проверки pushdown откатывается.

## Конкурентность, откаты и счётчики · Р5.9

На выделенном контуре из `docker/` выполните команды по очереди. Для 19c
уберите `--xe`. До старта установите переменные выбранного проекта Compose
из раздела [«Запуск»](#запуск). Не запускайте другие загрузки на этих томах.

```bash
python3 -u ../tests/integration/concurrency.py --xe
python3 -u ../tests/integration/transactions.py --xe
python3 -u ../tests/integration/integrity.py --xe
python3 -u ../tests/integration/replace.py --xe
python3 -u ../tests/integration/full_pg.py --xe
python3 -u ../tests/integration/full_oracle.py --xe
python3 -u ../tests/integration/incremental.py --xe
python3 -u ../tests/integration/events.py --xe
```

`concurrency.py` **перезаписывает обе state_dst и обе case_src**. После проверки
он очищает источники, удаляет свои временные потоки и их состояния, оставляет
результаты в целях и журнале. Для замены в локальной `state_dst` тест выдаёт
владельцу ядра DELETE и отзывает его в той же транзакции. Права runner сохраняются.

Сеансы A и B останавливаются после своих `CALL`. Пока A удерживает блокировку,
тест сверяет PID обоих сеансов, OID цели и блокирующий PID до и после коммита
источника в C. На каждой из двух проверок тест повторяет опрос `pg_locks`
до обнаружения ожидания или истечения 15 секунд. Уже начатый опрос может
идти дольше. Для отдельной команды Compose действует таймаут 120 секунд.
В сеансах A и B на оператор PostgreSQL отведено 30 секунд, на ответ
клиента psql — 35 секунд.
Наблюдатель читает результат A, пока B ещё не зафиксирован.
После коммита B тест снова сверяет все строки, состояние и счётчики.

В опытах с Oracle тестовый администратор создаёт на время проверки построчный
триггер и таблицу аудита в схеме фикстур. Через SQL*Plus тест читает операции,
зафиксированные вместе с изменениями в `keyed_dst` или `event_dst`. Объекты
удаляются при выходе из проверки. Подробности приведены в
[протоколе Р5.9](../tests/acceptance/transactions.md).

Для трассируемых вызовов psql сохраняет планы `auto_explain` в stderr.
Тест выводит путь к каждому файлу `etl-*.stderr` на хосте. Чтобы собрать их
в одном месте, перед запуском в Bash задайте `export TMPDIR="$(mktemp -d)"`.
Планы содержат SQL и значения тестовых данных. Отсутствие плана фактического
чтения приводит к ошибке проверки.
