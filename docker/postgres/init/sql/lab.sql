-- PostgreSQL усекает длинные идентификаторы. Сравниваем фактические имена до DDL.
SELECT :'rs'::name = :'ws'::name AS same_server \gset
\if :same_server
    DO $$ BEGIN RAISE EXCEPTION 'READ_SERVER и WRITE_SERVER должны различаться'; END $$;
\endif

-- Отдельная база метаданных Airflow, без прав на данные ETL.
SELECT format('CREATE ROLE %I LOGIN PASSWORD %L', :'af_user', :'af_pass')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = :'af_user')
\gexec
SELECT format('CREATE DATABASE airflow OWNER %I', :'af_user')
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'airflow')
\gexec

BEGIN;
\i /etl/01_schema.sql
\i /etl/02_load_oracle2pg.sql
\i /etl/03_load_pg2oracle.sql
\i /etl/04_retention.sql
ALTER ROLE :"etl_runner" LOGIN PASSWORD :'runner_pass';
SELECT format('CREATE ROLE %I NOLOGIN', :'app_owner')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = :'app_owner')
\gexec
CREATE SCHEMA IF NOT EXISTS :"app" AUTHORIZATION :"app_owner";
CREATE SCHEMA IF NOT EXISTS :"src" AUTHORIZATION :"etl_owner";
CREATE SCHEMA IF NOT EXISTS :"dst" AUTHORIZATION :"etl_owner";
CREATE SCHEMA IF NOT EXISTS :"filt" AUTHORIZATION :"etl_owner";
CREATE EXTENSION IF NOT EXISTS oracle_fdw;
-- По умолчанию функции расширения исполнимы для PUBLIC, включая oracle_execute.
SELECT format('REVOKE EXECUTE ON FUNCTION %s FROM PUBLIC', d.objid::regprocedure)
FROM pg_depend d JOIN pg_extension e ON e.oid = d.refobjid
WHERE d.classid = 'pg_proc'::regclass AND d.refclassid = 'pg_extension'::regclass
  AND e.extname = 'oracle_fdw' AND d.deptype = 'e'
\gexec
-- Только владелец загрузки может сбросить снимок oracle_fdw своего сеанса.
GRANT EXECUTE ON FUNCTION public.oracle_close_connections() TO :"etl_owner";
CREATE SERVER IF NOT EXISTS :"rs" FOREIGN DATA WRAPPER oracle_fdw OPTIONS (dbserver :'dbserver');
CREATE SERVER IF NOT EXISTS :"ws" FOREIGN DATA WRAPPER oracle_fdw OPTIONS (dbserver :'dbserver');
GRANT USAGE ON FOREIGN SERVER :"rs", :"ws" TO :"etl_owner";
CREATE USER MAPPING IF NOT EXISTS FOR :"etl_owner" SERVER :"rs" OPTIONS (user :'reader', password :'read_pass');
CREATE USER MAPPING IF NOT EXISTS FOR :"etl_owner" SERVER :"ws" OPTIONS (user :'writer', password :'write_pass');

SET LOCAL ROLE :"etl_owner";
CREATE FOREIGN TABLE IF NOT EXISTS :"src".state_src (id int, label text, changed_at timestamp)
    SERVER :"rs" OPTIONS (schema :'ora', table 'STATE_SRC');
CREATE FOREIGN TABLE IF NOT EXISTS :"src".versions_src (id int, label text, changed_at timestamp)
    SERVER :"rs" OPTIONS (schema :'ora', table 'VERSIONS_SRC');
CREATE FOREIGN TABLE IF NOT EXISTS :"src".case_src (region_id int, id int, label text, changed_at timestamp)
    SERVER :"rs" OPTIONS (schema :'ora', table 'CASE_SRC');
CREATE FOREIGN TABLE IF NOT EXISTS :"src".history_src (label text)
    SERVER :"rs" OPTIONS (schema :'ora', table 'HISTORY_SRC');
CREATE FOREIGN TABLE IF NOT EXISTS :"src".event_src (label text, changed_at timestamp)
    SERVER :"rs" OPTIONS (schema :'ora', table 'EVENT_SRC');
CREATE FOREIGN TABLE IF NOT EXISTS :"src".catalog_src (id int, label text, variant int)
    SERVER :"rs" OPTIONS (schema :'ora', table 'CATALOG_SRC');
CREATE FOREIGN TABLE IF NOT EXISTS :"dst".state_dst (
    id int OPTIONS (key 'true'), label text, changed_at timestamp
) SERVER :"ws" OPTIONS (schema :'ora', table 'STATE_DST');
CREATE FOREIGN TABLE IF NOT EXISTS :"dst".keyed_dst (
    batch_no int OPTIONS (key 'true'), record_no int OPTIONS (key 'true'),
    region_id int, id int, label text, changed_at timestamp, note text, priority int
) SERVER :"ws" OPTIONS (schema :'ora', table 'KEYED_DST');
CREATE FOREIGN TABLE IF NOT EXISTS :"dst".event_dst (label text, changed_at timestamp)
    SERVER :"ws" OPTIONS (schema :'ora', table 'EVENT_DST');
CREATE FOREIGN TABLE IF NOT EXISTS :"dst".catalog_dst (id int OPTIONS (key 'true'), label text)
    SERVER :"ws" OPTIONS (schema :'ora', table 'CATALOG_DST');

CREATE OR REPLACE VIEW :"filt".active_state AS SELECT * FROM :"src".state_src WHERE id > 50;
CREATE OR REPLACE VIEW :"filt".catalog AS SELECT id, label FROM :"src".catalog_src WHERE variant = 1;
CREATE OR REPLACE VIEW :"filt".catalog_empty AS SELECT id, label FROM :"src".catalog_src WHERE variant = 0;
CREATE OR REPLACE VIEW :"filt".catalog_bad AS SELECT id, label FROM :"src".catalog_src WHERE variant = 2;

SET LOCAL ROLE :"app_owner";
CREATE TABLE IF NOT EXISTS :"app".catalog_dst (id int CONSTRAINT positive_id CHECK (id > 0), label text);
CREATE TABLE IF NOT EXISTS :"app".catalog (id int PRIMARY KEY, label text, private_note text);
CREATE TABLE IF NOT EXISTS :"app".catalog_empty (LIKE :"app".catalog INCLUDING ALL);
CREATE TABLE IF NOT EXISTS :"app".catalog_bad (LIKE :"app".catalog INCLUDING ALL);
CREATE TABLE IF NOT EXISTS :"app".state_src (id int PRIMARY KEY, label text, changed_at timestamp);
CREATE TABLE IF NOT EXISTS :"app".versions_src (LIKE :"app".state_src);
CREATE TABLE IF NOT EXISTS :"app".case_src (region_id int, id int, label text, changed_at timestamp);
CREATE TABLE IF NOT EXISTS :"app".event_src (label text, changed_at timestamp);
CREATE TABLE IF NOT EXISTS :"app".state_dst (id int PRIMARY KEY, label text, changed_at timestamp);
CREATE TABLE IF NOT EXISTS :"app".retention_dst (
    region_id int, id int, label text, changed_at timestamp,
    business_date date, observed_at timestamptz, PRIMARY KEY (region_id, id)
);
CREATE TABLE IF NOT EXISTS :"app".keyed_dst (
    region_id int NOT NULL, id int NOT NULL CHECK (id > 0), label text, changed_at timestamp,
    note text DEFAULT 'auto', priority int DEFAULT 17, UNIQUE (region_id, id)
);
CREATE TABLE IF NOT EXISTS :"app".event_dst (label text, changed_at timestamp);
-- CHECK даёт воспроизводимый отказ INSERT. Вернувшаяся строка может
-- иметь тот же row_hash в нескольких загрузках.
CREATE TABLE IF NOT EXISTS :"app".history_diff_dst (
    label text CONSTRAINT history_diff_label CHECK (label <> 'reject'),
    load_id bigint NOT NULL, loaded_at timestamptz NOT NULL, row_hash text NOT NULL
);
CREATE TABLE IF NOT EXISTS :"app".history_generation_dst (
    label text CONSTRAINT history_generation_label CHECK (label <> 'reject'),
    load_id bigint NOT NULL, loaded_at timestamptz NOT NULL
);
-- Пустые снимки продвигают состояние потока, но видимым остаётся
-- последнее поколение, для которого в приёмнике есть строки.
CREATE OR REPLACE VIEW :"app".history_generation_current AS
SELECT label, load_id, loaded_at FROM :"app".history_generation_dst
WHERE load_id = (SELECT max(load_id) FROM :"app".history_generation_dst);

GRANT USAGE ON SCHEMA :"app" TO :"etl_owner";
GRANT SELECT, INSERT, DELETE ON :"app".catalog_dst TO :"etl_owner";
GRANT SELECT, INSERT, UPDATE ON :"app".state_dst, :"app".keyed_dst TO :"etl_owner";
GRANT SELECT, INSERT, UPDATE, DELETE ON :"app".retention_dst TO :"etl_owner";
-- В PG 17 INSERT недостаточно для SHARE ROW EXCLUSIVE в etl.lock_relation.
GRANT INSERT, MAINTAIN ON :"app".event_dst, :"app".history_diff_dst,
    :"app".history_generation_dst TO :"etl_owner";
GRANT SELECT ON :"app".catalog, :"app".catalog_empty, :"app".catalog_bad,
    :"app".state_src, :"app".versions_src, :"app".case_src, :"app".event_src TO :"etl_owner";

-- Повторный init не восстанавливает удалённые строки.
CREATE TABLE IF NOT EXISTS :"app".lab_seed (id int PRIMARY KEY);
SELECT NOT EXISTS (SELECT FROM :"app".lab_seed WHERE id=1) AS seed \gset
\if :seed
  INSERT INTO :"app".catalog_dst VALUES (80, 'old');
  INSERT INTO :"app".catalog VALUES (21, 'pine', 'local'), (22, NULL, 'local');
  INSERT INTO :"app".catalog_bad VALUES (-1, 'invalid', NULL);
  INSERT INTO :"app".state_src
    SELECT i, 'sample-' || i, timestamp '2025-01-01' + i * interval '1 second'
    FROM generate_series(1,10000) AS i;
  INSERT INTO :"app".versions_src SELECT * FROM :"app".state_src WHERE id = 10000;
  INSERT INTO :"app".versions_src VALUES (10000, 'earlier', '2025-01-01 02:45:00');
  INSERT INTO :"app".event_src SELECT label, changed_at FROM :"app".state_src WHERE id <= 3;
  INSERT INTO :"app".lab_seed VALUES (1);
\endif

RESET ROLE;
-- IF NOT EXISTS не сверяет настройки сохранённого тома. Проверяем обе
-- привязки от таблицы до пользователя Oracle, не выводя параметры с паролями.
-- oracle_fdw связывает колонки по позиции. Звёздочкой помечены поля
-- физического ключа для DELETE, независимо от логического key_cols.
WITH expected(schema_name, table_name, server_name, ora_user, columns) AS (
    VALUES (:'src', 'state_src', :'rs', :'reader', 'id,label,changed_at'),
           (:'src', 'versions_src', :'rs', :'reader', 'id,label,changed_at'),
           (:'src', 'case_src', :'rs', :'reader', 'region_id,id,label,changed_at'),
           (:'src', 'history_src', :'rs', :'reader', 'label'),
           (:'src', 'event_src', :'rs', :'reader', 'label,changed_at'),
           (:'src', 'catalog_src', :'rs', :'reader', 'id,label,variant'),
           (:'dst', 'state_dst', :'ws', :'writer', 'id*,label,changed_at'),
           (:'dst', 'keyed_dst', :'ws', :'writer',
            'batch_no*,record_no*,region_id,id,label,changed_at,note,priority'),
           (:'dst', 'event_dst', :'ws', :'writer', 'label,changed_at'),
           (:'dst', 'catalog_dst', :'ws', :'writer', 'id*,label')
)
SELECT EXISTS (
    SELECT FROM expected e
    WHERE NOT EXISTS (
        SELECT FROM pg_foreign_table f
        JOIN pg_foreign_server s ON s.oid=f.ftserver
        JOIN pg_foreign_data_wrapper w ON w.oid=s.srvfdw
        JOIN pg_user_mapping m ON m.umserver=s.oid
        WHERE f.ftrelid=to_regclass(format('%I.%I', e.schema_name, e.table_name))
          AND s.srvname=e.server_name AND w.fdwname='oracle_fdw'
          AND format('dbserver=%s', :'dbserver')=ANY(s.srvoptions)
          AND format('schema=%s', :'ora')=ANY(f.ftoptions)
          AND format('table=%s', upper(e.table_name))=ANY(f.ftoptions)
          AND e.columns = (
              SELECT string_agg(a.attname || CASE WHEN etl.oracle_key(a.attfdwoptions)
                                                  THEN '*' ELSE '' END, ',' ORDER BY a.attnum)
              FROM pg_attribute a WHERE a.attrelid=f.ftrelid AND a.attnum>0
          )
          AND m.umuser=format('%I', :'etl_owner')::regrole
          AND format('user=%s', e.ora_user)=ANY(m.umoptions)
    )
) AS wrong_binding \gset
\if :wrong_binding
    DO $$ BEGIN RAISE EXCEPTION 'Проверьте серверы, таблицы и mappings oracle_fdw'; END $$;
\endif

INSERT INTO etl.table_config (id, direction, source, target, profile, load_mode, write_mode, delete_check_mode, load_cols)
SELECT prefix || suffix, direction, format('%I.%I', source_schema, 'catalog' || suffix)::regclass,
       format('%I.catalog_dst', target_schema)::regclass, 'State-replace', 'full', 'replace', 'none', cols
FROM (VALUES ('in', 'oracle2pg', :'filt', :'app', NULL::text[]),
             ('out', 'pg2oracle', :'app', :'dst', ARRAY['label','id'])) AS f(prefix, direction, source_schema, target_schema, cols)
CROSS JOIN (VALUES (''), ('_empty'), ('_bad')) AS variants(suffix)
ON CONFLICT (id) DO NOTHING;

-- Для изолированных проверок эти заготовки отключены. У пары конкурентных
-- опытов разные id и один OID приёмника. Полный upsert имеет свой профиль.
INSERT INTO etl.table_config (id, direction, source, target, profile, load_mode, write_mode,
                              delete_check_mode, key_cols, watermark_col, load_cols, enabled)
SELECT prefix || '_' || scenario, direction,
       CASE WHEN scenario='state' AND direction='oracle2pg'
            THEN format('%I.active_state', :'filt')::regclass
            ELSE format('%I.%I', source_schema, src_table)::regclass END,
       format('%I.%I', target_schema, dst_table)::regclass, profile,
       CASE WHEN profile='State-full' THEN 'full' ELSE 'incremental' END,
       CASE WHEN profile='Event-append' THEN 'append_only' ELSE 'upsert' END, 'none',
       CASE dst_table WHEN 'state_dst' THEN ARRAY['id']
                      WHEN 'keyed_dst' THEN ARRAY['region_id','id'] END,
       CASE WHEN profile<>'State-full' THEN 'changed_at' END,
       CASE WHEN dst_table='keyed_dst' THEN ARRAY['label','region_id','id','changed_at'] END, false
FROM (VALUES ('in', 'oracle2pg', :'src', :'app'),
             ('out', 'pg2oracle', :'app', :'dst')) AS f(prefix, direction, source_schema, target_schema)
CROSS JOIN (VALUES
    ('state', 'state_src', 'state_dst', 'State-incremental'),
    ('full', 'state_src', 'state_dst', 'State-full'),
    ('versions', 'versions_src', 'state_dst', 'State-incremental'),
    ('case', 'case_src', 'keyed_dst', 'State-incremental'),
    ('peer', 'case_src', 'keyed_dst', 'State-incremental'),
    ('case_full', 'case_src', 'keyed_dst', 'State-full'),
    ('event', 'event_src', 'event_dst', 'Event-append')
) AS cases(scenario, src_table, dst_table, profile)
ON CONFLICT (id) DO NOTHING;

INSERT INTO etl.table_config (id, direction, source, target, profile, load_mode, write_mode,
                              delete_check_mode, key_cols, watermark_col, load_cols,
                              retention_col, retention_interval, enabled)
SELECT id, 'oracle2pg', format('%I.case_src', :'src')::regclass,
       format('%I.retention_dst', :'app')::regclass, profile, load_mode, 'upsert', 'none',
       ARRAY['region_id','id'], watermark_col, NULL, 'changed_at', interval '30 days', false
FROM (VALUES ('in_retention', 'State-incremental', 'incremental', 'changed_at'),
             ('in_retention_full', 'State-full', 'full', NULL)) AS flows(id, profile, load_mode, watermark_col)
ON CONFLICT (id) DO NOTHING;

INSERT INTO etl.table_config (id, direction, source, target, profile, load_mode, write_mode,
                              delete_check_mode, row_hash, enabled)
VALUES ('in_history_diff', 'oracle2pg', format('%I.history_src', :'src')::regclass,
        format('%I.history_diff_dst', :'app')::regclass, 'History-diff', 'full',
        'diff_append', 'by_hash', true, false),
       ('in_history_generation', 'oracle2pg', format('%I.history_src', :'src')::regclass,
        format('%I.history_generation_dst', :'app')::regclass, 'History-generation', 'full',
        'generation', 'generation', false, false)
ON CONFLICT (id) DO NOTHING;
COMMIT;
