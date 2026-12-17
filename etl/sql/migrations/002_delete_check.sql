CREATE FUNCTION pg_temp.etl_migration_002() RETURNS void LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp AS $migration$
-- Период сверки исчезнувших ключей State-профилей
BEGIN
    ALTER TABLE etl.table_config
        ADD COLUMN IF NOT EXISTS delete_check_col text DEFAULT NULL,
        ADD COLUMN IF NOT EXISTS delete_check_interval interval DEFAULT NULL,
        ADD COLUMN IF NOT EXISTS delete_check_period_mode text NOT NULL DEFAULT 'rolling';
END;
$migration$;
