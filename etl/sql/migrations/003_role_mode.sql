CREATE FUNCTION pg_temp.etl_migration_003() RETURNS void LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp AS $migration$
-- Режим установки и имена ролей владельца и исполнителя ядра
BEGIN
    ALTER TABLE etl.core_version
        ADD COLUMN role_mode text,
        ADD COLUMN owner_role text,
        ADD COLUMN runner_role text;

    -- У прежних выпусков был только split. При первой установке запись
    -- создаст установщик после проверки целевой структуры.
    UPDATE etl.core_version
    SET role_mode = 'split', owner_role = current_user,
        runner_role = (SELECT r.runner_role FROM pg_temp.etl_install_roles r);

    ALTER TABLE etl.core_version
        ALTER COLUMN role_mode SET NOT NULL,
        ALTER COLUMN owner_role SET NOT NULL,
        ALTER COLUMN runner_role SET NOT NULL,
        ADD CONSTRAINT core_version_roles CHECK (
            (role_mode = 'split' AND owner_role <> runner_role)
            OR (role_mode = 'single' AND owner_role = runner_role)
        );
END;
$migration$;
