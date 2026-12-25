CREATE FUNCTION pg_temp.etl_migration_011() RETURNS void LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp AS $migration$
-- После обновления представлений установки удаляем прежние списки допуска.
BEGIN
    DROP FUNCTION IF EXISTS etl.fdw_names(jsonb);
END;
$migration$;
