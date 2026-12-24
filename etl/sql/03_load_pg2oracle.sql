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

-- PREPARE выполняет разбор и переписывание без планирования и чтения строк.
-- В PostgreSQL 17 LOCK TABLE недоступен для MATERIALIZED VIEW. Разбор ссылки
-- на него не раскрывает определение, поэтому отдельно удерживаем и его базы.
CREATE OR REPLACE FUNCTION etl.lock_local_view(p_source oid)
RETURNS void LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_oid oid;
    v_relations oid[] := ARRAY[p_source];
    v_name text;
    v_statement text := 'etl_view_lock';
BEGIN
    -- В прямом CALL сохраняем даже одноимённый запрос вызывающего сеанса.
    WHILE EXISTS (SELECT FROM pg_prepared_statements WHERE name = v_statement) LOOP
        v_statement := gen_random_uuid()::text;
    END LOOP;
    WHILE cardinality(v_relations) > 0 LOOP
        v_oid := v_relations[1];
        v_relations := v_relations[2:];
        SELECT format('%I.%I', n.nspname, c.relname) INTO STRICT v_name
        FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.oid = v_oid;
        EXECUTE format('PREPARE %I AS SELECT FROM ONLY %s', v_statement, v_name);
        EXECUTE format('DEALLOCATE %I', v_statement);
        IF to_regclass(v_name) IS DISTINCT FROM v_oid THEN
            RAISE EXCEPTION 'Объект % изменился при блокировке (OID %)', v_name, v_oid
                USING CONSTRAINT = 'etl_object_changed';
        END IF;
        IF v_oid = p_source THEN
            -- После ожидания DDL читаем зависимости новым снимком READ COMMITTED.
            v_relations := ARRAY(
                SELECT DISTINCT d.refobjid FROM pg_class c
                JOIN pg_rewrite r ON r.ev_class = c.oid AND r.rulename = '_RETURN'
                JOIN pg_depend d ON d.classid = 'pg_rewrite'::regclass AND d.objid = r.oid
                                AND d.refclassid = 'pg_class'::regclass AND d.refobjid <> c.oid
                WHERE c.oid = p_source AND c.relkind = 'm' ORDER BY d.refobjid
            );
        END IF;
    END LOOP;
END;
$$;

-- Проверяет выражения _RETURN, не планируя запрос и не вызывая чужой код.
-- Отсутствующее или непроверяемое определение даёт false. Владельцев, права,
-- схемы и состояние таблиц вызывающая сторона проверяет под блокировками.
CREATE OR REPLACE FUNCTION etl.safe_view_expression(p_source oid)
RETURNS boolean LANGUAGE plpgsql STABLE SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_rule oid;
    v_tree text COLLATE "C";
    v_types constant oid[] := ARRAY[
        'bool'::regtype, 'int2'::regtype, 'int4'::regtype, 'int8'::regtype,
        'numeric'::regtype, 'text'::regtype, 'varchar'::regtype,
        'date'::regtype, 'timestamp'::regtype
    ]::oid[];
BEGIN
    SELECT oid, ev_action::text INTO v_rule, v_tree
    FROM pg_rewrite
    WHERE ev_class = p_source AND rulename = '_RETURN' AND ev_type = '1' AND is_instead;

    -- pg_depend пропускает системные объекты. Проверяем структуру pg_node_tree
    -- PostgreSQL 17. outToken экранирует пробелы, скобки и обратную косую черту
    -- в именах. Такие имена отклоняем, значения CONST хранятся как числа.
    IF current_setting('server_version_num')::int / 10000 <> 17
       OR v_tree IS NULL OR strpos(v_tree, chr(92)) > 0
       OR NOT starts_with(v_tree, '({QUERY :commandType 1 ') THEN
        RETURN false;
    END IF;

    RETURN (
        -- Берём заголовок каждого узла до первого дочернего. После вложенных
        -- ALIAS и arg отдельно читаем rtekind и resulttype соответственно.
        WITH nodes AS (
            SELECT coalesce(m[1], m[2]) AS tag, m[3] AS fields
            FROM regexp_matches(v_tree, '(?:[{]([^{} ]*)| :(rtekind|resulttype))([^{}]*)', 'g') m
        ), operators AS (
            -- До FirstUnpinnedObjectId допускаем только указанные операции.
            SELECT o.oid, p.oid AS fn
            FROM pg_operator o JOIN pg_proc p ON p.oid = o.oprcode
            WHERE o.oid < 12000 AND p.oid < 12000 AND p.provolatile = 'i'
              AND o.oprnamespace = 'pg_catalog'::regnamespace
              AND o.oprname IN ('=', '<>', '<', '<=', '>', '>=', '+', '-', '*', '/', '%', '||')
              AND (o.oprleft = 0 OR o.oprleft = ANY(v_types))
              AND o.oprright = ANY(v_types) AND o.oprresult = ANY(v_types)
        )
        SELECT count(*) FILTER (WHERE tag = 'QUERY') = 1
           AND count(*) FILTER (WHERE tag = 'RANGETBLENTRY') = count(*) FILTER (WHERE tag = 'rtekind')
           AND count(*) FILTER (WHERE tag = 'RELABELTYPE') = count(*) FILTER (WHERE tag = 'resulttype')
           AND count(*) FILTER (WHERE tag = 'rtekind' AND starts_with(fields, ' 0 ')) > 0
           AND bool_and((CASE
               WHEN tag IN ('QUERY', 'RANGETBLENTRY', 'ALIAS', 'RANGETBLREF', 'JOINEXPR', 'FROMEXPR',
                            'TARGETENTRY', 'BOOLEXPR', 'BOOLEANTEST', 'NULLTEST', 'RELABELTYPE') THEN true
               WHEN tag = 'rtekind' AND starts_with(fields, ' 2 :jointype ') THEN true
               -- ONLY исключает потомков, даже присоединённых после проверки.
               WHEN tag IN ('rtekind', 'RTEPERMISSIONINFO') THEN EXISTS (
                   SELECT FROM pg_depend d JOIN pg_class c ON c.oid = d.refobjid
                   WHERE d.classid = 'pg_rewrite'::regclass AND d.objid = v_rule
                     AND d.refclassid = 'pg_class'::regclass AND d.deptype = 'n'
                     AND c.oid = substring(fields FROM '^(?: 0)? :relid ([0-9]+) :inh false ')::oid
                     AND c.oid >= 16384 AND c.relkind = 'r'
               )
               WHEN tag = 'VAR' THEN
                   substring(fields FROM '^ :varno [0-9]+ :varattno [1-9][0-9]* :vartype ([0-9]+) ')::oid = ANY(v_types)
               WHEN tag = 'CONST' THEN substring(fields FROM '^ :consttype ([0-9]+) ')::oid = ANY(v_types)
               WHEN tag = 'resulttype' THEN substring(fields FROM '^ ([0-9]+) ')::oid = ANY(v_types)
               WHEN tag = 'OPEXPR' THEN EXISTS (
                   SELECT FROM operators o
                   WHERE o.oid = substring(fields FROM '^ :opno ([0-9]+) ')::oid
                     AND o.fn = substring(fields FROM ' :opfuncid ([0-9]+) ')::oid
               )
               WHEN tag = 'SORTGROUPCLAUSE' THEN
                   substring(fields FROM ' :eqop ([0-9]+) ')::oid IN (SELECT oid FROM operators)
                   AND substring(fields FROM ' :sortop ([0-9]+) ')::oid IN (SELECT oid FROM operators)
               WHEN tag = 'AGGREF' THEN EXISTS (
                   SELECT FROM pg_proc p
                   WHERE p.oid = substring(fields FROM '^ :aggfnoid ([0-9]+) ')::oid
                     AND p.oid < 12000 AND p.pronamespace = 'pg_catalog'::regnamespace
                     AND p.prokind = 'a' AND p.proname IN ('sum', 'count')
               )
               -- Например, умножение integer на numeric требует приведения.
               WHEN tag = 'FUNCEXPR' THEN fields ~ ' :funcformat [12] ' AND EXISTS (
                   SELECT FROM pg_cast c
                   WHERE c.castfunc = substring(fields FROM '^ :funcid ([0-9]+) ')::oid
                     AND c.oid < 12000 AND c.castfunc < 12000 AND c.castmethod = 'f'
                     AND c.castsource = ANY(v_types) AND c.casttarget = ANY(v_types)
               )
               ELSE false
           END) IS TRUE)
        FROM nodes
    );
END;
$$;

-- Доверие задаёт администратор БД, назначая владельца схемы проекта.
-- Та же граница действует при прямом CALL без доступа к политике Airflow.
CREATE OR REPLACE FUNCTION etl.validate_local_view(p_id text, p_source oid)
RETURNS void LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_issue text;
    v_relations oid[];
    v_view record;
BEGIN
    SELECT c.*, n.nspname, n.nspowner, n.nspacl,
           coalesce((SELECT option_value::boolean FROM pg_options_to_table(c.reloptions)
                     WHERE option_name = 'security_invoker'), false) AS invoker
    INTO STRICT v_view FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE c.oid = p_source AND c.relkind IN ('v','m');

    v_relations := ARRAY(
        SELECT DISTINCT d.refobjid FROM pg_rewrite r
        JOIN pg_depend d ON d.classid = 'pg_rewrite'::regclass AND d.objid = r.oid
                        AND d.refclassid = 'pg_class'::regclass AND d.refobjid <> p_source
        WHERE r.ev_class = p_source AND r.rulename = '_RETURN'
    );
    v_issue := CASE
        WHEN v_view.nspname::text COLLATE "C" <> split_part(p_id, '__', 1)
          OR split_part(p_id, '__', 2) = '' OR p_id COLLATE "C" ~ '___|__.*__'
          OR v_view.nspname IN ('public','etl','information_schema')
          OR starts_with(v_view.nspname, 'pg_') THEN 'etl_view_project'
        WHEN v_view.relowner <> v_view.nspowner
          OR NOT EXISTS (SELECT FROM pg_roles WHERE oid = v_view.nspowner AND NOT rolcanlogin
                         AND NOT has_database_privilege(oid, current_database(), 'CREATE'))
          OR EXISTS (SELECT FROM aclexplode(v_view.nspacl) a
                     WHERE a.privilege_type = 'CREATE' AND a.grantee <> v_view.nspowner)
          OR EXISTS (
              SELECT FROM etl.core_version e CROSS JOIN pg_roles a
              WHERE e.role_mode = 'split' AND NOT a.rolsuper
                AND pg_has_role(a.oid, e.runner_role, 'MEMBER')
                AND pg_has_role(a.oid, v_view.nspowner, 'MEMBER')
          ) THEN 'etl_view_owner'
        WHEN NOT has_schema_privilege(v_view.relnamespace, 'USAGE')
          OR NOT has_schema_privilege(v_view.relowner, v_view.relnamespace, 'USAGE')
          OR NOT has_table_privilege(p_source, 'SELECT') THEN 'etl_view_select'
        WHEN NOT v_view.relispopulated THEN 'etl_view_unpopulated'
        WHEN cardinality(v_relations) = 0 OR EXISTS (
            SELECT FROM unnest(v_relations) d(rel) LEFT JOIN pg_class t ON t.oid = d.rel
            WHERE t.oid IS NULL OR t.relkind <> 'r' OR t.relnamespace <> v_view.relnamespace
                OR t.relowner <> v_view.nspowner OR t.relpersistence <> 'p'
                OR EXISTS (SELECT FROM pg_inherits WHERE inhparent = t.oid OR inhrelid = t.oid)
        ) THEN 'etl_view_dependency'
        WHEN EXISTS (SELECT FROM pg_class WHERE oid = ANY(v_relations)
                     AND (relrowsecurity OR relforcerowsecurity)) THEN 'etl_source_rls'
        WHEN EXISTS (SELECT FROM unnest(v_relations) d(rel)
                     WHERE NOT has_table_privilege(v_view.relowner, d.rel, 'SELECT')
                        OR (v_view.invoker AND NOT has_table_privilege(d.rel, 'SELECT')))
            THEN 'etl_view_access'
        -- Встроенные операции не всегда имеют строку в pg_depend. В обратную
        -- сторону любая зависимость вне таблиц запрещена даже у сохранённого MV.
        WHEN EXISTS (SELECT FROM pg_rewrite r JOIN pg_depend d
                     ON d.classid = 'pg_rewrite'::regclass AND d.objid = r.oid
                     WHERE r.ev_class = p_source AND r.rulename = '_RETURN'
                       AND d.refclassid <> 'pg_class'::regclass)
          OR NOT etl.safe_view_expression(p_source) THEN 'etl_view_expression'
    END;
    IF v_issue IS NOT NULL THEN
        RAISE EXCEPTION 'Поток %: недопустимый локальный источник % (%)', p_id, p_source::regclass, v_issue
            USING CONSTRAINT = v_issue;
    END IF;
END;
$$;

-- Локальная проверка до записи. Состав PK в Oracle сверяется при настройке FDW.
CREATE OR REPLACE FUNCTION etl.validate_pg2oracle(p_config etl.table_config)
RETURNS void LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_issue text;
    v_kind "char" := (SELECT relkind FROM pg_class WHERE oid = p_config.source);
BEGIN
    IF v_kind IN ('v','m') AND (p_config.profile, p_config.load_mode, p_config.write_mode,
                                p_config.delete_check_mode) = ('State-replace','full','replace','none') THEN
        PERFORM etl.validate_local_view(p_config.id, p_config.source);
    ELSIF v_kind IS DISTINCT FROM 'r' THEN
        RAISE EXCEPTION 'Поток %: недопустимый локальный источник', p_config.id
            USING CONSTRAINT = 'etl_source_kind';
    END IF;
    -- Локальный источник и разрешение записи проверяем независимо.
    -- Причины отказа oracle_targets уточняем в том же снимке каталога.
    SELECT CASE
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
