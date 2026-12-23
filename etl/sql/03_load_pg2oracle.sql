-- Используем тот же набор истинных значений, что и oracle_fdw 2.7.0.
CREATE OR REPLACE FUNCTION etl.oracle_key(p_options text[])
RETURNS boolean LANGUAGE sql SET search_path = pg_catalog, pg_temp AS $$
    SELECT EXISTS (
        SELECT FROM pg_options_to_table(p_options)
        WHERE option_name = 'key' AND lower(option_value COLLATE "C") IN ('true', 'yes', 'on')
    );
$$;

-- Права проверяем до планирования доступа к удалённой таблице. Даже для
-- append_only требуется SELECT, чтобы получить блокировку определения.
CREATE OR REPLACE VIEW etl.oracle_routes AS
SELECT f.ftrelid AS oid, s.srvname::text AS server_name,
       (SELECT option_value FROM pg_options_to_table(f.ftoptions)
        WHERE option_name = 'schema') AS remote_schema,
       (SELECT option_value FROM pg_options_to_table(f.ftoptions)
        WHERE option_name = 'table') AS remote_table
FROM pg_foreign_table f
JOIN pg_foreign_server s ON s.oid = f.ftserver
JOIN pg_foreign_data_wrapper w ON w.oid = s.srvfdw
JOIN etl.oracle_policy p ON s.srvname::text = ANY (p.write_servers)
WHERE w.fdwname = 'oracle_fdw'
  AND etl.oracle_access(f.ftrelid, s.oid, (SELECT oid FROM pg_roles WHERE rolname = current_user), 0)
  AND has_any_column_privilege(f.ftrelid, 'INSERT')
  AND NOT EXISTS (
      SELECT FROM pg_options_to_table(f.ftoptions)
      WHERE option_name = 'readonly' AND lower(option_value COLLATE "C") IN ('true', 'yes', 'on')
         OR option_name = 'dblink'
  );

CREATE OR REPLACE VIEW etl.oracle_targets AS SELECT oid FROM etl.oracle_routes;

-- После записи конфигурации в той же транзакции администратор передаёт
-- ожидаемое назначение из доверенной политики. Любое расхождение прерывает её.
CREATE OR REPLACE FUNCTION etl.confirm_oracle_target(
    p_id text, p_target oid, p_server text, p_schema text, p_table text
)
RETURNS void LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF NOT EXISTS (
        SELECT FROM etl.table_config c JOIN etl.oracle_routes r ON r.oid = c.target
        WHERE c.id = p_id AND c.direction = 'pg2oracle' AND r.oid = p_target
          AND r.server_name = p_server AND r.remote_schema = p_schema AND r.remote_table = p_table
    ) THEN
        RAISE EXCEPTION 'Поток %: назначение oracle_fdw не совпадает с политикой', p_id
            USING CONSTRAINT = 'etl_oracle_binding';
    END IF;
    INSERT INTO etl.oracle_bindings AS b (id, target, server_name, remote_schema, remote_table)
    VALUES (p_id, p_target, p_server, p_schema, p_table)
    ON CONFLICT (id) DO UPDATE SET target = excluded.target, server_name = excluded.server_name,
        remote_schema = excluded.remote_schema, remote_table = excluded.remote_table
    WHERE (b.target, b.server_name, b.remote_schema, b.remote_table)
        IS DISTINCT FROM (p_target, p_server, p_schema, p_table);
END;
$$;

-- Локальная проверка до записи. Состав PK в Oracle сверяется при настройке FDW.
CREATE OR REPLACE FUNCTION etl.validate_pg2oracle(p_config etl.table_config)
RETURNS void LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_issue text;
BEGIN
    -- Локальный источник и разрешение записи проверяем независимо.
    -- Причины отказа oracle_targets уточняем в том же снимке каталога.
    SELECT CASE
        WHEN NOT EXISTS (SELECT FROM pg_class WHERE oid = p_config.source AND relkind = 'r')
            THEN 'etl_source_kind'
        WHEN EXISTS (SELECT FROM pg_inherits WHERE inhparent = p_config.source)
            THEN 'etl_source_inheritance'
        WHEN NOT EXISTS (SELECT FROM etl.oracle_targets WHERE oid = p_config.target)
            THEN coalesce((
                SELECT CASE
                    WHEN c.relkind <> 'f' THEN 'etl_target_kind'
                    WHEN w.fdwname <> 'oracle_fdw' THEN 'etl_fdw_kind'
                    WHEN NOT s.srvname::text = ANY(p.write_servers) THEN 'etl_fdw_server'
                    WHEN EXISTS (SELECT FROM pg_options_to_table(f.ftoptions) WHERE option_name = 'dblink')
                        THEN 'etl_fdw_dblink'
                    WHEN EXISTS (SELECT FROM pg_options_to_table(f.ftoptions) WHERE option_name = 'readonly'
                                 AND lower(option_value COLLATE "C") IN ('true', 'yes', 'on')) THEN 'etl_fdw_readonly'
                    WHEN NOT has_server_privilege(s.oid, 'USAGE') THEN 'etl_fdw_usage'
                    WHEN NOT EXISTS (SELECT FROM pg_user_mappings WHERE srvid = s.oid
                                     AND umuser = (SELECT oid FROM pg_roles WHERE rolname = current_user))
                        THEN 'etl_fdw_mapping'
                    WHEN NOT has_any_column_privilege(c.oid, 'SELECT') THEN 'etl_fdw_select'
                    WHEN NOT has_any_column_privilege(c.oid, 'INSERT') THEN 'etl_fdw_insert'
                END
                FROM pg_class c CROSS JOIN etl.oracle_policy p
                LEFT JOIN pg_foreign_table f ON f.ftrelid = c.oid
                LEFT JOIN pg_foreign_server s ON s.oid = f.ftserver
                LEFT JOIN pg_foreign_data_wrapper w ON w.oid = s.srvfdw
                WHERE c.oid = p_config.target
            ), 'etl_fdw_route')
    END INTO v_issue;
    IF v_issue IS NOT NULL THEN
        RAISE EXCEPTION 'Поток %: требуются локальный источник и приёмник oracle_fdw '
                        '(сервер записи, SELECT, INSERT, USAGE, mapping, без readonly)', p_config.id
            USING CONSTRAINT = v_issue;
    END IF;
    -- Идентификация строки нужна только способам записи с DELETE.
    IF p_config.write_mode IN ('replace', 'upsert') AND NOT EXISTS (
        SELECT FROM pg_attribute a
        WHERE a.attrelid = p_config.target AND NOT a.attisdropped AND a.attnum > 0
          AND etl.oracle_key(a.attfdwoptions)
    ) THEN
        RAISE EXCEPTION 'Поток %: для % не задан key=true/yes/on', p_config.id, p_config.target
            USING CONSTRAINT = 'etl_oracle_key';
    END IF;
END;
$$;

-- Oracle преобразует пустую строку в NULL. Пробелы сохраняют значение.
CREATE OR REPLACE FUNCTION etl.check_oracle_values(p_id text, p_stage text)
RETURNS void LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_column name;
    v_empty boolean;
BEGIN
    FOR v_column IN
        SELECT a.attname FROM pg_attribute a JOIN pg_type t ON t.oid = a.atttypid
        WHERE a.attrelid = format('pg_temp.%I', p_stage)::regclass AND a.attnum > 0
          AND t.typcategory = 'S'
    LOOP
        EXECUTE format('SELECT EXISTS (SELECT FROM pg_temp.%I WHERE octet_length(%I) = 0)',
                       p_stage, v_column) INTO v_empty;
        IF v_empty THEN
            RAISE EXCEPTION 'Поток %: пустая строка в колонке % не представима в Oracle',
                p_id, v_column;
        END IF;
    END LOOP;
END;
$$;

-- Возвращаем логические счётчики. Ошибка любой из физических операций
-- прерывает общую транзакцию до обновления состояния и журнала.
CREATE OR REPLACE PROCEDURE etl.upsert_oracle(
    INOUT p_steps jsonb, p_tag text,
    p_config etl.table_config, p_columns text, p_run_id bigint, p_state etl.table_state,
    OUT p_inserted bigint, OUT p_updated bigint, OUT p_candidate timestamp
)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_target text;
    v_changes text;
    v_keys text;
    v_actual bigint;
    v_mismatch boolean;
BEGIN
    CALL etl.prepare_upsert(p_steps, p_tag, p_config, p_columns, p_run_id, p_state, v_target, v_changes,
                            v_keys, p_inserted, p_updated, p_candidate);
    IF p_inserted + p_updated = 0 THEN
        RETURN;
    END IF;

    IF p_updated > 0 THEN
        -- Отбираем строки по бизнес-ключу. Физический DELETE через oracle_fdw
        -- использует опции key на колонках PK и может блокировать больше строк.
        CALL etl.load_step(p_steps, p_tag, 'delete_target');
        EXECUTE format('DELETE FROM ONLY %s WHERE (%s) IN (
                            SELECT %s FROM (SELECT (d.incoming).* FROM pg_temp.%I d
                                            WHERE NOT d.is_new) old_keys
                        )', v_target, v_keys, v_keys, v_changes);
        GET DIAGNOSTICS v_actual = ROW_COUNT;
        IF v_actual <> p_updated THEN
            RAISE EXCEPTION 'Поток %: ожидалось прежних версий %, удалено %',
                p_config.id, p_updated, v_actual;
        END IF;

        CALL etl.load_step(p_steps, p_tag, 'insert');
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
        IF p_updated = 0 THEN
            CALL etl.load_step(p_steps, p_tag, 'insert');
        END IF;
        EXECUTE format('INSERT INTO %s (%s) SELECT (d.incoming).* FROM pg_temp.%I d
                        WHERE d.is_new', v_target, p_columns, v_changes);
        GET DIAGNOSTICS v_actual = ROW_COUNT;
        IF v_actual <> p_inserted THEN
            RAISE EXCEPTION 'Поток %: ожидалось новых строк %, вставлено %',
                p_config.id, p_inserted, v_actual;
        END IF;
    END IF;

    CALL etl.load_step(p_steps, p_tag, 'verify');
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

CREATE OR REPLACE PROCEDURE etl.upsert_oracle(
    p_config etl.table_config, p_columns text, p_run_id bigint, p_state etl.table_state,
    OUT p_inserted bigint, OUT p_updated bigint, OUT p_candidate timestamp
)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_steps jsonb;
BEGIN
    CALL etl.upsert_oracle(v_steps, NULL, p_config, p_columns, p_run_id, p_state, p_inserted, p_updated,
                            p_candidate);
END;
$$;
