-- Выполняется psql от администратора. Пароль входа задаёт только тестовый контур.
\if :{?etl_owner}
\else
  \set etl_owner etl_owner
\endif
\if :{?etl_runner}
\else
  \set etl_runner etl_runner
\endif

SELECT format('CREATE ROLE %I NOLOGIN', role_name)
FROM (VALUES (:'etl_owner'), (:'etl_runner')) AS roles(role_name)
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = role_name)
\gexec

CREATE SCHEMA IF NOT EXISTS etl AUTHORIZATION :"etl_owner";
SET ROLE :"etl_owner";
REVOKE ALL ON SCHEMA etl FROM PUBLIC;
GRANT USAGE ON SCHEMA etl TO :"etl_runner";
ALTER DEFAULT PRIVILEGES REVOKE EXECUTE ON ROUTINES FROM PUBLIC;

CREATE TABLE IF NOT EXISTS etl.table_config (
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

-- Одна и та же миграция для новой установки и для уже настроенных потоков.
ALTER TABLE etl.table_config ADD COLUMN IF NOT EXISTS retention_mode text NOT NULL DEFAULT 'rolling';

-- Списки имён задаёт установщик. В момент установки серверов может ещё не быть.
CREATE TABLE IF NOT EXISTS etl.oracle_policy (
  singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
  project_mode boolean NOT NULL, -- Служебное поле прежних установок. На проверку маршрутов не влияет.
  read_servers text[] NOT NULL,
  write_servers text[] NOT NULL,
  filter_schemas text[] NOT NULL
);

-- В прежних установках один сервер нельзя было разрешить в обоих направлениях.
-- Списки остаются независимыми, разрешения действующих потоков не расширяем.
ALTER TABLE etl.oracle_policy DROP CONSTRAINT IF EXISTS distinct_fdw_servers;

-- Привязка принадлежит конкретному потоку. OID таблицы не меняется при
-- ALTER FOREIGN TABLE ... OPTIONS, поэтому отдельно сохраняем назначение.
CREATE TABLE IF NOT EXISTS etl.oracle_bindings (
  id text PRIMARY KEY REFERENCES etl.table_config(id) ON DELETE CASCADE,
  target oid NOT NULL,
  server_name text NOT NULL,
  remote_schema text NOT NULL,
  remote_table text NOT NULL
);

CREATE TABLE IF NOT EXISTS etl.table_state (
  id text PRIMARY KEY,
  last_watermark timestamp,
  last_load_id bigint,
  last_run_id bigint,
  updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS etl.row_state (                      -- только History-diff
  id text NOT NULL,
  row_hash text NOT NULL,
  first_seen_load bigint,
  last_seen_load bigint,
  PRIMARY KEY (id, row_hash)
);

CREATE TABLE IF NOT EXISTS etl.run_log (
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

REVOKE ALL ON ALL TABLES IN SCHEMA etl FROM PUBLIC, :"etl_runner";
REVOKE ALL ON ALL SEQUENCES IN SCHEMA etl FROM PUBLIC, :"etl_runner";
RESET ROLE;
