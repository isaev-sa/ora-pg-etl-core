CREATE FUNCTION pg_temp.etl_migration_008() RETURNS void LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp AS $migration$
-- Защита ID и целей при прямой записи настроек и состояния
BEGIN
    CREATE FUNCTION etl.guard_config() RETURNS trigger LANGUAGE plpgsql
    SET search_path = pg_catalog, pg_temp AS $body$
    DECLARE
        v_id text;
        v_target oid;
    BEGIN
        -- Даже INSERT отключённого соседа меняет допустимость общей цели.
        FOR v_id IN SELECT DISTINCT k FROM unnest(ARRAY[OLD.id, NEW.id]) k
                    WHERE k IS NOT NULL ORDER BY k LOOP
            -- BEFORE UPDATE/DELETE уже держит строку. Ожидание регистрации,
            -- которая затем выполнит UPSERT этой строки, образует цикл.
            IF NOT pg_try_advisory_xact_lock(hashtextextended(v_id, 0)) THEN
                RAISE EXCEPTION 'Поток % занят', v_id USING ERRCODE = '55P03';
            END IF;
        END LOOP;
        FOR v_target IN SELECT DISTINCT k FROM unnest(ARRAY[OLD.target::oid, NEW.target::oid]) k
                        WHERE k IS NOT NULL ORDER BY k LOOP
            IF NOT pg_try_advisory_xact_lock(4543565, v_target::int) THEN
                RAISE EXCEPTION 'Приёмник % занят', v_target USING ERRCODE = '55P03';
            END IF;
        END LOOP;
        RETURN CASE WHEN TG_OP = 'DELETE' THEN OLD ELSE NEW END;
    END;
    $body$;
    CREATE TRIGGER etl_guard_config BEFORE INSERT OR UPDATE OR DELETE ON etl.table_config
        FOR EACH ROW EXECUTE FUNCTION etl.guard_config();

    CREATE FUNCTION etl.guard_state() RETURNS trigger LANGUAGE plpgsql
    SET search_path = pg_catalog, pg_temp AS $body$
    DECLARE
        v_id text;
    BEGIN
        -- Одна проверка на ID даже для большой порции History-diff. Если
        -- регистрация уже проверяет состояние, прямой DML должен откатиться.
        FOR v_id IN SELECT DISTINCT id FROM affected LOOP
            IF NOT pg_try_advisory_xact_lock_shared(hashtextextended(v_id, 0)) THEN
                RAISE EXCEPTION 'Поток %: занята регистрация', v_id USING ERRCODE = '55P03';
            END IF;
        END LOOP;
        RETURN NULL;
    END;
    $body$;
    CREATE TRIGGER etl_guard_new AFTER INSERT ON etl.table_state
        REFERENCING NEW TABLE AS affected FOR EACH STATEMENT EXECUTE FUNCTION etl.guard_state();
    CREATE TRIGGER etl_guard_changed AFTER UPDATE ON etl.table_state
        REFERENCING NEW TABLE AS affected FOR EACH STATEMENT EXECUTE FUNCTION etl.guard_state();
    CREATE TRIGGER etl_guard_old AFTER UPDATE ON etl.table_state
        REFERENCING OLD TABLE AS affected FOR EACH STATEMENT EXECUTE FUNCTION etl.guard_state();
    CREATE TRIGGER etl_guard_removed AFTER DELETE ON etl.table_state
        REFERENCING OLD TABLE AS affected FOR EACH STATEMENT EXECUTE FUNCTION etl.guard_state();
    CREATE TRIGGER etl_guard_new AFTER INSERT ON etl.row_state
        REFERENCING NEW TABLE AS affected FOR EACH STATEMENT EXECUTE FUNCTION etl.guard_state();
    CREATE TRIGGER etl_guard_changed AFTER UPDATE ON etl.row_state
        REFERENCING NEW TABLE AS affected FOR EACH STATEMENT EXECUTE FUNCTION etl.guard_state();
    CREATE TRIGGER etl_guard_old AFTER UPDATE ON etl.row_state
        REFERENCING OLD TABLE AS affected FOR EACH STATEMENT EXECUTE FUNCTION etl.guard_state();
    CREATE TRIGGER etl_guard_removed AFTER DELETE ON etl.row_state
        REFERENCING OLD TABLE AS affected FOR EACH STATEMENT EXECUTE FUNCTION etl.guard_state();
END;
$migration$;
