# Одно ядро ETL для нескольких проектов в Airflow

В каждом окружении проекты используют один экземпляр Airflow и общий
Python-код. **Каждый проект описывает свои подключения PostgreSQL в YAML
для конкретной среды.** Проект может работать с одной или несколькими БД.
Несколько проектов могут использовать одну БД.

В каждой самостоятельной БД PostgreSQL, где выполняются загрузки, один раз
разворачивают SQL-ядро в схеме `etl`. Все проекты, работающие с этой БД,
используют эту установку. Конфигурация потоков, состояние и журнал хранятся
в той БД, где выполняется соответствующий поток.

Это целевая структура рабочего репозитория `airflow-dags`. Структура
репозитория ядра и тестового стенда описана в [§10–11 ТЗ](../specs/ЯДРО-ETL-ТЗ.md).
Все имена проектов, подключений и таблиц в примерах вымышлены.

## Имена DAG и файлов

- Имя DAG в Airflow (`dag_id`) имеет вид `<название проекта>_<смысловое название DAG>`.
  Название проекта берём из имени его каталога в `dags/`. Для загрузок
  используем `load_<flow_id>`, для служебных DAG — `admin` и `retention`.
- Файл DAG называется `dag_<dag_id>.py`. После префикса `dag_` указываем
  полное имя DAG, включая проект. Правило действует и для служебных DAG.
  На модули библиотеки `core/` оно не распространяется.

| Проект | Назначение | `dag_id` | Файл |
|---|---|---|---|
| `crm` | Загрузка клиентов | `crm_load_clients` | `dag_crm_load_clients.py` |
| `billing` | Загрузка клиентов | `billing_load_clients` | `dag_billing_load_clients.py` |
| `billing` | Загрузка платежей | `billing_load_payments` | `dag_billing_load_payments.py` |
| `ora_pg_etl` | Администрирование | `ora_pg_etl_admin` | `dag_ora_pg_etl_admin.py` |
| `ora_pg_etl` | Ночная очистка | `ora_pg_etl_retention` | `dag_ora_pg_etl_retention.py` |

## Размещение файлов после сборки

```text
airflow-dags/
└── dags/
    ├── ora_pg_etl/
    │   ├── __init__.py
    │   ├── .airflowignore
    │   ├── core/
    │   │   ├── __init__.py
    │   │   ├── factory.py
    │   │   ├── etl_load.py
    │   │   ├── etl_retention.py
    │   │   ├── etl_reconcile.py
    │   │   └── scripts/
    │   │       ├── __init__.py
    │   │       ├── config.py
    │   │       ├── config_db.py
    │   │       ├── apply_config.py
    │   │       ├── generate_ddl.py
    │   │       ├── check.py
    │   │       ├── check_db.py
    │   │       └── pushdown.py
    │   ├── etl_admin/
    │   │   └── dag_ora_pg_etl_admin.py
    │   └── etl_retention/
    │       └── dag_ora_pg_etl_retention.py
    ├── crm/
    │   └── etl/
    │       ├── dag_crm_load_clients.py
    │       └── config/
    │           ├── integrations.base.yaml
    │           └── envs/
    │               ├── dev.yaml
    │               ├── stage.yaml
    │               └── prod.yaml
    └── billing/
        └── etl/
            ├── dag_billing_load_clients.py
            ├── dag_billing_load_payments.py
            └── config/
                ├── integrations.base.yaml
                └── envs/
                    ├── dev.yaml
                    ├── stage.yaml
                    └── prod.yaml
```

Планировщику и исполнителям задач доступна одна версия дерева `dags/`.
Файл `ora_pg_etl/.airflowignore` исключает из поиска DAG только каталог
`core/`. Его модули доступны для импорта. Оба служебных DAG остаются
видимыми для Airflow.

Для нового потока достаточно изменить YAML (ФТ-39). При сборке для каждой
записи в `integrations.base.yaml` автоматически формируется файл
`dag_<project>_load_<flow_id>.py`. В Airflow он передаёт общей фабрике
`ora_pg_etl.core.factory` проект, полный идентификатор потока и путь
к соседнему `config/`. Если поток включён в выбранной среде, фабрика
регистрирует его DAG, иначе пропускает его. Так один комплект файлов
подходит для всех трёх окружений.

| Точка входа | Назначение |
|---|---|
| `<project>_load_<flow_id>` | Загружает один поток по его расписанию. Теги DAG — `etl` и `<project>`. |
| `ora_pg_etl_admin` | Один служебный DAG с ручным запуском. Оператор выбирает проект, операцию и при необходимости поток. Доступны подготовка DDL, проверка YAML, предпросмотр, применение конфигурации и полная сверка с БД. |
| `ora_pg_etl_retention` | Один ночной DAG для всех проектов. Каждая задача вызывает `etl.retention` для своего потока с настроенной очисткой. |

Каждый проект разбирается отдельно. Ошибка в YAML проекта CRM должна быть
видна с указанием проекта и файла. Загрузки Billing продолжают формироваться.
Общие служебные DAG также должны явно сообщать об ошибке затронутого проекта.

## Как выбирается окружение

Общий модуль определяет среду по **Airflow Variable `environment`** до выбора
файла настроек. Допустимы ровно три строковых значения в верхнем регистре.

| Значение `environment` | Назначение | Файл относительно `<project>/etl/config/` |
|---|---|---|
| `DEV` | Разработка | `envs/dev.yaml` |
| `STAGE` | Предпромышленная среда | `envs/stage.yaml` |
| `PROD` | Промышленная среда | `envs/prod.yaml` |

Фабрика загрузок, служебные DAG и механизм сверки после сбоя используют
одно и то же окружение. Ручной запуск не может изменить его через
`dag_run.conf`. Если переменная недоступна, отсутствует или содержит иное
значение, выбор конфигурации завершается ошибкой. При отсутствии выбранного
файла проект также сообщает ошибку. Переход на другую среду или запуск
только с базовым YAML исключён.

## Как проект выбирает PostgreSQL

**Целевой формат YAML требует доработки загрузчика.** [Текущий формат](../etl/README.md#конфигурация-yaml)
использует списки потоков в обоих файлах и прямое поле `postgres_conn_id`.
Примеры ниже описывают будущую поставку.

В `dags/<project>/etl/config/integrations.base.yaml` хранится список
потоков. Поле `postgres` каждого потока задаёт логическое имя БД, например
`dwh`. Файл выбранного окружения этого же проекта содержит два раздела.

| Поле в файле окружения | Назначение |
|---|---|
| `postgres` | Словарь логических имён БД проекта. Для каждого имени задана пара идентификаторов Airflow Connections. |
| `postgres.<имя>.conn_id` | Подключение для загрузки, записи ошибок и очистки. |
| `postgres.<имя>.admin_conn_id` | Подключение к той же БД для административных операций с правами, необходимыми для работы с конфигурацией. |
| `integrations` | Список переопределений существующих потоков по `id`. Пропущенные поля наследуются из базового файла. |

После слияния настроек по `id` фабрика ищет значение поля `postgres` потока
в словаре текущего проекта и среды. В `PROD` имя `dwh` у CRM может вести
к `pg_crm_prod`, а у Billing — к `pg_billing_prod`. Если проекты используют
одни и те же подключения, они указывают одинаковые идентификаторы.
Неизвестное имя БД или неполная пара подключений — ошибка конфигурации
с указанием проекта, среды и потока. Подставлять подключение из другого
проекта или окружения нельзя.

Для загрузки и очистки каждого потока используется его `conn_id`.
При администрировании всего проекта `ora_pg_etl_admin` группирует потоки
по логическому имени БД. Предпросмотр, применение и сверка выполняются
отдельно для каждой группы через её `admin_conn_id`. Результат фиксируется
по каждой БД. Ошибка в одной БД не откатывает уже подтверждённые изменения
в другой.

## Имена потоков и состояние

Идентификатор потока уникален среди проектов и имеет вид `<project>__<flow_id>`.
Если для потока задано переопределение, его `id` совпадает с базовым.
Для имени DAG берём часть `<flow_id>` после префикса `<project>__`.
При вызове `etl.load` и `etl.retention` передаём полный идентификатор потока.

| Проект | Идентификатор потока | DAG загрузки | Логическое имя БД | Приёмник |
|---|---|---|---|---|
| CRM | `crm__clients` | `crm_load_clients` | `dwh` | `crm.clients` |
| Billing | `billing__clients` | `billing_load_clients` | `dwh` | `billing.clients` |
| Billing | `billing__payments` | `billing_load_payments` | `analytics` | `billing.payments` |

Полный `id` связывает конфигурацию, состояние и записи журнала в
[общих таблицах ядра](../etl/sql/01_schema.sql). Так у `crm__clients`
и `billing__clients` сохраняется отдельная история запусков. Для сверки после
неопределённого исхода загрузки используются окружение и полный `id`.
Смена `id` создаёт новый поток. При переводе потока в другую БД смена
подключения сама по себе не переносит состояние и журнал.

## CRM с одной базой данных

В `crm/etl/config/integrations.base.yaml` задаём таблицы, ключ и колонку
для инкрементальной загрузки. Поток включаем явно в каждой среде.

```yaml
- id: crm__clients
  postgres: dwh
  direction: oracle2pg
  source: oracle_crm.clients
  target: crm.clients
  profile: State-incremental
  key_cols: [id]
  watermark_col: updated_at
  retention_col: updated_at
  retention_interval: 30 days
  retention_batch: 10000
  schedule: "0 * * * *"
  timezone: Europe/Moscow
  enabled: false
```

В `envs/dev.yaml` загрузка запускается ежедневно в 09:00 по Москве.

```yaml
postgres:
  dwh:
    conn_id: pg_crm_dev
    admin_conn_id: pg_crm_dev_admin

integrations:
  - id: crm__clients
    enabled: true
    schedule: "0 9 * * *"
    retention_interval: 3 days
    retention_batch: 1000
```

В `envs/stage.yaml` загрузка идёт каждые три часа. Размер порции очистки
наследуется из базового файла и составляет 10 000 строк.

```yaml
postgres:
  dwh:
    conn_id: pg_crm_stage
    admin_conn_id: pg_crm_stage_admin

integrations:
  - id: crm__clients
    enabled: true
    schedule: "0 */3 * * *"
    retention_interval: 7 days
```

В `envs/prod.yaml` загрузка идёт каждые 15 минут.

```yaml
postgres:
  dwh:
    conn_id: pg_crm_prod
    admin_conn_id: pg_crm_prod_admin

integrations:
  - id: crm__clients
    enabled: true
    schedule: "*/15 * * * *"
    retention_interval: 365 days
    retention_batch: 50000
```

Поля `schedule` и `timezone` задают расписание загрузки. Время запуска
общего DAG очистки задаётся отдельно. Срок хранения и размер порции
вступают в силу после [применения YAML](../etl/README.md#применение-yaml)
в `etl.table_config`. Импорт DAG сам по себе не обновляет PostgreSQL.
Если несколько потоков пишут в одну таблицу, согласуйте для неё
[единое правило хранения](../etl/README.md#одна-порция-retention--р72).

## Billing с двумя базами данных

В `billing/etl/config/integrations.base.yaml` клиенты загружаются в `dwh`,
а платежи — в `analytics`. В каждой из этих БД нужны собственные объекты
`oracle_fdw` для доступа к соответствующему источнику Oracle.

```yaml
- id: billing__clients
  postgres: dwh
  direction: oracle2pg
  source: oracle_billing.clients
  target: billing.clients
  profile: State-full
  key_cols: [id]
  schedule: "0 2 * * *"
  timezone: Europe/Moscow
  enabled: false

- id: billing__payments
  postgres: analytics
  direction: oracle2pg
  source: oracle_billing.payments
  target: billing.payments
  profile: State-incremental
  key_cols: [payment_id]
  watermark_col: updated_at
  schedule: "0 * * * *"
  timezone: Europe/Moscow
  enabled: false
```

В `envs/dev.yaml` включаем только клиентов. Поток платежей наследует
`enabled: false` из базового файла.

```yaml
postgres:
  dwh:
    conn_id: pg_billing_dev
    admin_conn_id: pg_billing_dev_admin
  analytics:
    conn_id: pg_analytics_dev
    admin_conn_id: pg_analytics_dev_admin

integrations:
  - id: billing__clients
    enabled: true
    schedule: "0 10 * * *"
```

В `envs/stage.yaml` оба потока работают по базовым расписаниям.

```yaml
postgres:
  dwh:
    conn_id: pg_billing_stage
    admin_conn_id: pg_billing_stage_admin
  analytics:
    conn_id: pg_analytics_stage
    admin_conn_id: pg_analytics_stage_admin

integrations:
  - id: billing__clients
    enabled: true
  - id: billing__payments
    enabled: true
```

В `envs/prod.yaml` меняем частоту загрузки платежей на один раз в пять минут.

```yaml
postgres:
  dwh:
    conn_id: pg_billing_prod
    admin_conn_id: pg_billing_prod_admin
  analytics:
    conn_id: pg_analytics_prod
    admin_conn_id: pg_analytics_prod_admin

integrations:
  - id: billing__clients
    enabled: true
  - id: billing__payments
    enabled: true
    schedule: "*/5 * * * *"
```

Для `billing__payments` в `PROD` DAG `billing_load_payments` вызывает
`etl.load` через `pg_analytics_prod`. При регистрации этого же потока
`ora_pg_etl_admin` использует `pg_analytics_prod_admin`. Обе операции
относятся к одной БД `analytics` проекта Billing.

## Подключение нового проекта

1. Добавьте в Git каталог `dags/<project>/etl/config/` с базовым списком
   потоков и тремя файлами окружений. Проверьте уникальность полных
   идентификаторов потоков и итоговых `dag_id` среди всех проектов.
2. Для каждой среды проверьте слияние записей `integrations` по `id`
   и наличие пары подключений для каждого логического имени БД.
   Проверьте, что обе записи Airflow Connections ведут в одну БД нужной среды,
   а в каждой выбранной БД установлено SQL-ядро.
3. Соберите файлы DAG и проверьте для каждого соответствие `dag_<dag_id>.py`.
   Если меняется состав задач общей очистки, согласуйте и приостановите её
   до выкладки. Доставьте код и YAML в Airflow выбранной среды. Сверьте
   `environment`, подключения и список сгенерированных DAG. Оставьте новые
   DAG загрузки на паузе до завершения проверки.
4. Подготовьте объекты БД. При необходимости через `ora_pg_etl_admin` получите DDL
   для локальной таблицы. Генератор только выводит SQL, создание объектов
   выполняется отдельно. В `ora_pg_etl_admin` просмотрите изменения, примените
   настройки и выполните полную сверку для каждой БД проекта, включая
   проверку pushdown для `oracle2pg`.
5. Сверьте расписания, правила хранения и список задач очистки. После
   успешной проверки разрешите запуски затронутых DAG.

### Доступ к подключениям

Все операции с промышленной БД выполняются только из Airflow. В YAML
проекта хранятся логические имена БД и идентификаторы подключений.
Имена ролей PostgreSQL в YAML не дублируются. Адреса БД, логины, пароли
и другие реквизиты хранятся только в Airflow Connections или хранилище секретов.

Для каждого проекта и среды вне проектного YAML задают, какие подключения
разрешены для регулярных задач и какие — для `ora_pg_etl_admin`. Ни правка
YAML, ни параметры ручного запуска не должны расширять этот доступ.
[Административное подключение](../etl/README.md#сверка-готовых-объектов)
должно позволять переключение на роль владельца ядра через `SET LOCAL ROLE`.
В окружении административных задач нужны [зависимости CLI](../etl/scripts/requirements-db.txt),
включая `pglast` для полной проверки. У исполнителя регулярных задач остаются
только права запуска разрешённых процедур ядра.

## Окружение задачи на промышленном стенде Airflow

[Снимок окружения в `specs/req.txt`](../specs/req.txt) получен 16 декабря
2026 года при запуске `BashOperator` на реальном стенде Airflow (`PROD`).
В журнале сохранены версия Python (3.12.4), путь к интерпретатору и вывод
`pip freeze` с 372 пакетами, включая `apache-airflow==2.9.3`.

Снимок описывает окружение конкретного запуска задачи. Версии пакетов
планировщика и других исполнителей могут отличаться. Файл содержит строки
журнала Airflow и не подходит для установки через `pip install -r`.

## Готовность и следующие изменения

| Этап | Состояние |
|---|---|
| [Р8](../tests/acceptance/stage8.md) | Реализованы SQL-ядро, слияние YAML одного каталога, генератор DDL, применение и проверка конфигурации через CLI. |
| Р9, версия `7082623` | На стенде реализованы фабрика для одного комплекта YAML, загрузки, сверка после сбоя и общая очистка в 03:00 по Москве. Окружение задаёт системная переменная `ETL_ENV`. |
| Целевая структура | Предстоит добавить генерацию файлов при сборке, адаптировать импорты и фабрику для отдельных потоков, добавить теги и проверки имён, выделить `ora_pg_etl_retention` и реализовать `ora_pg_etl_admin`. |

В [действующем загрузчике](../etl/scripts/config.py) поле `postgres` потока
и словарь с разделами `postgres` и `integrations` пока не поддерживаются.
При расширении загрузчика нужно сохранить совместимость с прежними
файлами окружений в виде списка и полем `postgres_conn_id`. Действующие
[административные скрипты](../etl/scripts/config_db.py) используют одно
подключение libpq. Выбор `admin_conn_id` и раздельная обработка БД
проекта потребуют адаптации.

Имена в [§9 ТЗ](../specs/ЯДРО-ETL-ТЗ.md) и на стенде Р9 остаются
`etl_load_<id>` и `etl_retention`. Правило с именем проекта в начале
относится к целевой поставке `airflow-dags`. При переходе нужно обновить
проверки имён и исключить одновременные запуски старых и новых DAG
для одного потока.

Переход на Airflow Variable `environment` требует отдельной доработки.
В Р9 тесты запрещают `Variable.get` при импорте фабрики. При переходе нужно
согласовать чтение переменной с проверками разбора DAG, выбора расписания
и сверки после сбоя. До этого стенд Р9 сохраняет `ETL_ENV`.
