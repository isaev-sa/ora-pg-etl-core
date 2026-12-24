CREATE FUNCTION pg_temp.etl_migration_005() RETURNS void LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp AS $migration$
-- Подтверждённый локальный источник для выгрузки представлений в Oracle
BEGIN
    ALTER TABLE etl.oracle_bindings
        ADD COLUMN view_source oid,
        ADD COLUMN view_schema text,
        ADD COLUMN view_name text;

    -- В ревизии 4 допуск определяли OID и точное имя схемы проекта.
    -- За её пределами, при утрате объекта или неоднозначном ID требуется
    -- сверка с политикой. Старый маршрут и состояние при этом сохраняем.
    UPDATE etl.oracle_bindings b
    SET view_source = c.oid, view_schema = n.nspname, view_name = c.relname
    FROM etl.table_config f JOIN pg_class c ON c.oid = f.source
    JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE EXISTS (SELECT FROM etl.core_version WHERE schema_revision = 4)
      AND b.id = f.id AND b.target = f.target AND f.direction = 'pg2oracle'
      AND (f.profile, f.load_mode, f.write_mode, f.delete_check_mode) = ('State-replace','full','replace','none')
      AND c.relkind IN ('v','m') AND c.relpersistence = 'p'
      AND n.nspname::text COLLATE "C" = split_part(f.id, '__', 1)
      AND split_part(f.id, '__', 2) <> '' AND f.id COLLATE "C" !~ '___|__.*__'
      AND n.nspname NOT IN ('public','etl','information_schema') AND NOT starts_with(n.nspname, 'pg_');

    DROP FUNCTION IF EXISTS etl.safe_view_expression(oid);
END;
$migration$;
