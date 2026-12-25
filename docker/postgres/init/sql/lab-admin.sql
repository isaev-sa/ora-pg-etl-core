-- Изолированные фикстуры прямых SQL-вызовов §12, только для dwh.
-- Объекты демопроектов используются отдельно через Airflow.
\set app_owner app_owner
\getenv app APP_SCHEMA
\getenv src READ_SCHEMA
\getenv dst WRITE_SCHEMA
\getenv ora LAB_OWNER

-- Подготовка объектов администратора фиксируется до отдельного входа владельца.
-- На заполненном томе проверяем имена до CREATE SERVER и выдачи mapping.
SELECT EXISTS (
    SELECT FROM unnest(ARRAY[:'fixture_read', :'fixture_write', :'fixture_filter', :'src', :'dst', :'app']) AS names(item)
    WHERE octet_length(item) > current_setting('max_identifier_length')::integer
) AS invalid_name,
to_regclass('etl.core_version') IS NOT NULL AS installed \gset
\if :invalid_name
  DO $$ BEGIN RAISE EXCEPTION 'Указано слишком длинное имя объекта SQL-тестов'; END $$;
\endif
\if :installed
  -- Имена штатных foreign table не зависят от наличия и источника регистрации.
  -- При наличии копии в другой схеме используем таблицу запрошенной схемы.
  WITH expected(rel, ns, server) AS (
    SELECT 'case_src', :'src', :'fixture_read'
    UNION ALL
    SELECT 'keyed_dst', :'dst', :'fixture_write'
  ), physical AS (
    SELECT e.rel, e.ns, e.server, n.nspname::text AS actual_ns, s.srvname::text AS actual_server
    FROM expected e JOIN pg_class c ON c.relname::text=e.rel
    JOIN pg_namespace n ON n.oid=c.relnamespace
    JOIN pg_foreign_table f ON f.ftrelid=c.oid
    JOIN pg_foreign_server s ON s.oid=f.ftserver
    JOIN pg_foreign_data_wrapper w ON w.oid=s.srvfdw
    WHERE w.fdwname='oracle_fdw'
      AND s.srvname NOT IN ('crm_read','crm_write','billing_read','billing_write')
      AND ('table=' || upper(e.rel))=ANY(f.ftoptions)
  )
  SELECT EXISTS (SELECT FROM physical GROUP BY rel HAVING NOT bool_or(ns=actual_ns))
           OR EXISTS (
             SELECT FROM pg_class v JOIN pg_namespace n ON n.oid=v.relnamespace
             JOIN pg_rewrite r ON r.ev_class=v.oid AND r.rulename='_RETURN'
             JOIN pg_depend d ON d.classid='pg_rewrite'::regclass AND d.objid=r.oid
                 AND d.refclassid='pg_class'::regclass
             WHERE v.relkind='v' AND v.relname='active_state'
               AND d.refobjid=to_regclass(format('%I.state_src', :'src'))
             HAVING count(*)>0 AND NOT bool_or(n.nspname=:'fixture_filter')
         ) AS changed_schema,
         EXISTS (SELECT FROM physical WHERE ns=actual_ns AND server<>actual_server) AS changed_server
  \gset
  \if :changed_schema
    DO $$ BEGIN RAISE EXCEPTION 'Проверьте сохранённые маршруты SQL-тестов'; END $$;
  \endif
  \if :changed_server
    DO $$ BEGIN RAISE EXCEPTION 'Проверьте серверы, таблицы и mappings oracle_fdw'; END $$;
  \endif
\endif

CREATE SCHEMA IF NOT EXISTS :"app" AUTHORIZATION :"app_owner";
CREATE SCHEMA IF NOT EXISTS :"src" AUTHORIZATION :"lab_etl_login";
CREATE SCHEMA IF NOT EXISTS :"dst" AUTHORIZATION :"lab_etl_login";
CREATE SCHEMA IF NOT EXISTS :"fixture_filter" AUTHORIZATION :"lab_etl_login";
\if :same_server
  -- Единственный mapping сверяем ниже и для источников, и для приёмников.
  \getenv reader LAB_SHARED
  \getenv writer LAB_SHARED
  \getenv read_pass SHARED_PASS
\else
  \getenv reader LAB_READER
  \getenv writer LAB_WRITER
  \getenv read_pass READ_PASS
  \getenv write_pass WRITE_PASS
  CREATE SERVER IF NOT EXISTS :"fixture_write" FOREIGN DATA WRAPPER oracle_fdw OPTIONS (dbserver :'dbserver');
  GRANT USAGE ON FOREIGN SERVER :"fixture_write" TO :"lab_etl_login";
  CREATE USER MAPPING IF NOT EXISTS FOR :"lab_etl_login" SERVER :"fixture_write" OPTIONS (user :'writer', password :'write_pass');
\endif
CREATE SERVER IF NOT EXISTS :"fixture_read" FOREIGN DATA WRAPPER oracle_fdw OPTIONS (dbserver :'dbserver');
GRANT USAGE ON FOREIGN SERVER :"fixture_read" TO :"lab_etl_login";
CREATE USER MAPPING IF NOT EXISTS FOR :"lab_etl_login" SERVER :"fixture_read" OPTIONS (user :'reader', password :'read_pass');
