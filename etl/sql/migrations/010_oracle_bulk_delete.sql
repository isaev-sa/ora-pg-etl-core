CREATE FUNCTION pg_temp.etl_migration_010() RETURNS void LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp AS $migration$
-- Массовое удаление требует отдельного подтверждения точной таблицы Oracle.
BEGIN
    ALTER TABLE etl.table_config ADD COLUMN oracle_bulk_delete boolean NOT NULL DEFAULT false;
    CREATE TABLE etl.oracle_bulk_targets (
        target oid PRIMARY KEY, server_oid oid NOT NULL, endpoint_sha256 text NOT NULL,
        system_name text NOT NULL, pdb_name text NOT NULL, remote_schema text NOT NULL, remote_table text NOT NULL,
        mapping_oid oid NOT NULL, database_name text NOT NULL, oracle_user text NOT NULL, object_id bigint NOT NULL,
        CONSTRAINT oracle_bulk_targets_physical_key UNIQUE (database_name, pdb_name, object_id)
    );
    CREATE TABLE etl.oracle_bulk_peers (
        bulk_target oid REFERENCES etl.oracle_bulk_targets(target) ON DELETE CASCADE,
        peer_target oid NOT NULL, bulk_identity jsonb NOT NULL, peer_signature jsonb NOT NULL,
        PRIMARY KEY (bulk_target, peer_target)
    );
END;
$migration$;
