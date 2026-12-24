CREATE FUNCTION pg_temp.etl_migration_009() RETURNS void LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp AS $migration$
-- Зарегистрированный способ сверки ключей Oracle за период
BEGIN
    ALTER TABLE etl.table_config
        ADD COLUMN delete_check_strategy text NOT NULL DEFAULT 'batches';
END;
$migration$;
