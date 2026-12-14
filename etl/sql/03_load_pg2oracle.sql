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
RESET ROLE;
