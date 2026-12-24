CREATE FUNCTION pg_temp.etl_migration_007() RETURNS void LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp AS $migration$
-- Конкретный маршрут FDW, подтверждённый при регистрации потока
BEGIN
    CREATE TABLE etl.oracle_server_identity (
        server_name text PRIMARY KEY, system_name text NOT NULL, pdb_name text NOT NULL, endpoint_sha256 text NOT NULL
    );
    ALTER TABLE etl.table_config ADD COLUMN registered_route jsonb DEFAULT NULL;
END;
$migration$;
