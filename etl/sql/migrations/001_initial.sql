CREATE FUNCTION pg_temp.etl_migration_001() RETURNS void LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp AS $migration$
-- Базовая схема ядра и переход с Р10 и Р11
BEGIN
    -- В заполненной БД сохраняем таблицы, их OID, права и последовательность.
    IF to_regclass('etl.table_config') IS NOT NULL THEN
        IF EXISTS (
            SELECT FROM pg_constraint
            WHERE conrelid = 'etl.oracle_policy'::regclass AND conname = 'distinct_fdw_servers'
              AND (contype <> 'c' OR pg_get_expr(conbin, conrelid) IS DISTINCT FROM
                   '(NOT (read_servers && write_servers))')
        ) THEN
            RAISE EXCEPTION 'Неизвестное ограничение distinct_fdw_servers';
        END IF;
        ALTER TABLE etl.oracle_policy DROP CONSTRAINT IF EXISTS distinct_fdw_servers;
        RETURN;
    END IF;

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
      enabled boolean NOT NULL DEFAULT true,
      retention_mode text NOT NULL DEFAULT 'rolling'
    );

    -- Списки имён задаёт установщик. В момент установки серверов может ещё не быть.
    CREATE TABLE etl.oracle_policy (
      singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
      project_mode boolean NOT NULL, -- Служебное поле прежних установок. На проверку маршрутов не влияет.
      read_servers text[] NOT NULL,
      write_servers text[] NOT NULL,
      filter_schemas text[] NOT NULL
    );

    -- Привязка принадлежит конкретному потоку. OID таблицы не меняется при
    -- ALTER FOREIGN TABLE ... OPTIONS, поэтому отдельно сохраняем назначение.
    CREATE TABLE etl.oracle_bindings (
      id text PRIMARY KEY REFERENCES etl.table_config(id) ON DELETE CASCADE,
      target oid NOT NULL,
      server_name text NOT NULL,
      remote_schema text NOT NULL,
      remote_table text NOT NULL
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

    -- NULL в результате загрузки сохраняет прежнее значение соответствующего поля состояния.
    CREATE TYPE etl.load_result AS (
        inserted bigint, updated bigint, deleted bigint, new_versions bigint,
        watermark_candidate timestamp, load_id_candidate bigint
    );
END;
$migration$;
