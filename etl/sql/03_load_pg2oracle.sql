SET ROLE :"etl_owner";

-- Используем тот же набор истинных значений, что и oracle_fdw 2.7.0.
CREATE OR REPLACE FUNCTION etl.oracle_key(p_options text[])
RETURNS boolean LANGUAGE sql SET search_path = pg_catalog, pg_temp AS $$
    SELECT EXISTS (
        SELECT FROM pg_options_to_table(p_options)
        WHERE option_name = 'key' AND lower(option_value COLLATE "C") IN ('true', 'yes', 'on')
    );
$$;

-- Локальная проверка до записи. Состав PK в Oracle сверяется при настройке FDW.
CREATE OR REPLACE FUNCTION etl.validate_pg2oracle(p_config etl.table_config)
RETURNS void LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_class WHERE oid = p_config.source AND relkind = 'r')
       OR NOT EXISTS (
           SELECT FROM pg_foreign_table f
           JOIN pg_foreign_server s ON s.oid = f.ftserver
           JOIN pg_foreign_data_wrapper w ON w.oid = s.srvfdw
           WHERE f.ftrelid = p_config.target AND w.fdwname = 'oracle_fdw'
       ) THEN
        RAISE EXCEPTION 'Поток %: требуются локальный источник и приёмник oracle_fdw', p_config.id;
    END IF;
    -- Идентификация строки нужна только способам записи с DELETE.
    IF p_config.write_mode IN ('replace', 'upsert') AND NOT EXISTS (
        SELECT FROM pg_attribute a
        WHERE a.attrelid = p_config.target AND NOT a.attisdropped AND a.attnum > 0
          AND etl.oracle_key(a.attfdwoptions)
    ) THEN
        RAISE EXCEPTION 'Поток %: для % не задан key=true/yes/on', p_config.id, p_config.target;
    END IF;
END;
$$;
REVOKE EXECUTE ON FUNCTION etl.validate_pg2oracle(etl.table_config), etl.oracle_key(text[])
    FROM PUBLIC, :"etl_runner";

-- Возвращаем логические счётчики. Ошибка любой из физических операций
-- прерывает общую транзакцию до обновления состояния и журнала.
CREATE OR REPLACE PROCEDURE etl.upsert_oracle(
    p_config etl.table_config, p_columns text, p_run_id bigint,
    OUT p_inserted bigint, OUT p_updated bigint
)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_target text;
    v_changes text;
    v_keys text;
    v_actual bigint;
    v_mismatch boolean;
BEGIN
    CALL etl.prepare_full_upsert(p_config, p_columns, p_run_id, v_target, v_changes,
                                 v_keys, p_inserted, p_updated);
    IF p_inserted + p_updated = 0 THEN
        RETURN;
    END IF;

    IF p_updated > 0 THEN
        -- Отбираем строки по бизнес-ключу. Физический DELETE через oracle_fdw
        -- использует опции key на колонках PK и может блокировать больше строк.
        EXECUTE format('DELETE FROM ONLY %s WHERE (%s) IN (
                            SELECT %s FROM (SELECT (d.incoming).* FROM pg_temp.%I d
                                            WHERE NOT d.is_new) old_keys
                        )', v_target, v_keys, v_keys, v_changes);
        GET DIAGNOSTICS v_actual = ROW_COUNT;
        IF v_actual <> p_updated THEN
            RAISE EXCEPTION 'Поток %: ожидалось прежних версий %, удалено %',
                p_config.id, p_updated, v_actual;
        END IF;

        EXECUTE format('INSERT INTO %s SELECT (d.replacement).* FROM pg_temp.%I d
                        WHERE NOT d.is_new', v_target, v_changes);
        GET DIAGNOSTICS v_actual = ROW_COUNT;
        IF v_actual <> p_updated THEN
            RAISE EXCEPTION 'Поток %: ожидалось замен %, вставлено %',
                p_config.id, p_updated, v_actual;
        END IF;
    END IF;

    IF p_inserted > 0 THEN
        -- Только для новых строк пропущенные поля получают DEFAULT или NULL.
        EXECUTE format('INSERT INTO %s (%s) SELECT (d.incoming).* FROM pg_temp.%I d
                        WHERE d.is_new', v_target, p_columns, v_changes);
        GET DIAGNOSTICS v_actual = ROW_COUNT;
        IF v_actual <> p_inserted THEN
            RAISE EXCEPTION 'Поток %: ожидалось новых строк %, вставлено %',
                p_config.id, p_inserted, v_actual;
        END IF;
    END IF;

    -- Проверяем исходную проекцию до приведений типов и все сохранённые поля
    -- замен. Для новых строк значения за пределами проекции задаёт приёмник.
    EXECUTE format('
        WITH actual AS MATERIALIZED (SELECT * FROM ONLY %1$s)
        SELECT EXISTS (
            SELECT (d.incoming).* FROM pg_temp.%2$I d
            EXCEPT ALL SELECT %3$s FROM actual
        ) OR EXISTS (
            SELECT (d.replacement).* FROM pg_temp.%2$I d WHERE NOT d.is_new
            EXCEPT ALL TABLE actual
        )', v_target, v_changes, p_columns) INTO v_mismatch;
    IF v_mismatch THEN
        RAISE EXCEPTION 'Поток %: результат upsert не соответствует набору изменений', p_config.id;
    END IF;
END;
$$;
REVOKE EXECUTE ON PROCEDURE etl.upsert_oracle(etl.table_config,text,bigint)
    FROM PUBLIC, :"etl_runner";
RESET ROLE;
