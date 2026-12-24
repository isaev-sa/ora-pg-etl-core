CREATE FUNCTION pg_temp.etl_migration_006() RETURNS void LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp AS $migration$
-- Единственный доверенный логин устанавливает ядро и выполняет потоки
BEGIN
    -- У новой установки ещё нет строки версии. При обновлении проверяем
    -- обе прежние роли до удаления сведений о режиме.
    IF EXISTS (SELECT FROM etl.core_version
               WHERE (role_mode, owner_role, runner_role) IS DISTINCT FROM
                     ('single'::text, current_user::text, current_user::text)) THEN
        RAISE EXCEPTION 'Для обновления требуется single с текущим владельцем. Для split нужна отдельная чистая установка';
    END IF;
    ALTER TABLE etl.core_version DROP COLUMN role_mode, DROP COLUMN runner_role;
END;
$migration$;
