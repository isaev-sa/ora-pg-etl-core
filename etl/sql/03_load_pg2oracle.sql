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
DECLARE
    v_source oid;
    v_schema text;
    v_name text;
BEGIN
    -- В той же транзакции фиксируем проверенный источник. У таблиц
    -- локальной привязки нет, в том числе после смены типа источника.
    SELECT v.oid, n.nspname, v.relname INTO v_source, v_schema, v_name
    FROM etl.table_config c JOIN etl.oracle_routes r ON r.oid = c.target
    LEFT JOIN pg_class v ON v.oid = c.source AND v.relkind IN ('v','m')
    LEFT JOIN pg_namespace n ON n.oid = v.relnamespace
    WHERE c.id = p_id AND c.direction = 'pg2oracle' AND r.oid = p_target
      AND r.server_name = p_server AND r.remote_schema = p_schema AND r.remote_table = p_table;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Поток %: назначение oracle_fdw не совпадает с политикой', p_id
            USING CONSTRAINT = 'etl_oracle_binding';
    END IF;
    INSERT INTO etl.oracle_bindings AS b
        (id, target, server_name, remote_schema, remote_table, view_source, view_schema, view_name)
    VALUES (p_id, p_target, p_server, p_schema, p_table, v_source, v_schema, v_name)
    ON CONFLICT (id) DO UPDATE SET target = excluded.target, server_name = excluded.server_name,
        remote_schema = excluded.remote_schema, remote_table = excluded.remote_table,
        view_source = excluded.view_source, view_schema = excluded.view_schema, view_name = excluded.view_name
    WHERE (b.target, b.server_name, b.remote_schema, b.remote_table,
           b.view_source, b.view_schema COLLATE "C", b.view_name COLLATE "C")
        IS DISTINCT FROM (p_target, p_server, p_schema, p_table, v_source, v_schema, v_name);
END;
$$;

-- При разборе SELECT PostgreSQL сам раскрывает VIEW под нужными блокировками.
-- У материализованного представления читаем только сохранённые строки. На схемы
-- исходных таблиц у владельца ядра может не быть даже USAGE.
CREATE OR REPLACE FUNCTION etl.lock_local_view(p_source oid)
RETURNS void LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp SET row_security = on AS $$
DECLARE
    v_name text;
    v_statement text := 'etl_view_lock';
BEGIN
    -- В прямом CALL сохраняем даже одноимённый запрос вызывающего сеанса.
    WHILE EXISTS (SELECT FROM pg_prepared_statements WHERE name = v_statement) LOOP
        v_statement := gen_random_uuid()::text;
    END LOOP;
    SELECT format('%I.%I', n.nspname, c.relname) INTO STRICT v_name
    FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.oid = p_source;
    EXECUTE format('PREPARE %I AS SELECT FROM ONLY %s', v_statement, v_name);
    EXECUTE format('DEALLOCATE %I', v_statement);
    IF to_regclass(v_name) IS DISTINCT FROM p_source THEN
        RAISE EXCEPTION 'Объект % изменился при блокировке (OID %)', v_name, p_source
            USING CONSTRAINT = 'etl_object_changed';
    END IF;
END;
$$;

-- Авторы представлений и их зависимостей доверенные. Права на внутренние
-- объекты проверяет PostgreSQL с учётом security_invoker каждого уровня.
CREATE OR REPLACE FUNCTION etl.validate_local_view(p_id text, p_source oid)
RETURNS void LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_issue text;
BEGIN
    SELECT CASE
        WHEN c.relpersistence <> 'p' OR n.nspname IN ('etl', 'information_schema')
          OR starts_with(n.nspname, 'pg_') THEN 'etl_source_kind'
        WHEN NOT has_schema_privilege(n.oid, 'USAGE')
          OR NOT has_table_privilege(c.oid, 'SELECT') THEN 'etl_view_select'
        WHEN NOT c.relispopulated THEN 'etl_view_unpopulated'
    END INTO STRICT v_issue
    FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE c.oid = p_source AND c.relkind IN ('v','m');
    IF v_issue IS NOT NULL THEN
        RAISE EXCEPTION 'Поток %: недопустимый локальный источник % (%)', p_id, p_source::regclass, v_issue
            USING CONSTRAINT = v_issue;
    END IF;
END;
$$;

-- Для массового пути допускаем только именованную таблицу на разрешённом
-- сервере с персональным USER MAPPING владельца. Реквизиты mapping не читаем.
CREATE OR REPLACE FUNCTION etl.oracle_bulk_route(p_target oid)
RETURNS etl.oracle_bulk_targets LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_route etl.oracle_bulk_targets;
BEGIN
    SELECT r.oid, s.oid, r.remote_schema, r.remote_table, m.umid
    INTO v_route.target, v_route.server_oid,
        v_route.remote_schema, v_route.remote_table, v_route.mapping_oid
    FROM etl.oracle_routes r
    JOIN pg_foreign_table f ON f.ftrelid = r.oid
    JOIN pg_foreign_server s ON s.oid = f.ftserver
    JOIN pg_user_mappings m ON m.srvid = s.oid AND m.umuser = current_user::regrole
    WHERE r.oid = p_target AND r.remote_schema <> '' AND r.remote_table <> ''
      AND left(ltrim(r.remote_table), 1) <> '('
      AND r.remote_schema COLLATE "C" !~ '["[:cntrl:]]' AND r.remote_table COLLATE "C" !~ '["[:cntrl:]]'
      -- В READ COMMITTED набор строк защищает EXCLUSIVE NOWAIT до подсчёта.
      AND NOT EXISTS (SELECT FROM pg_options_to_table(s.srvoptions)
                      WHERE option_name = 'isolation_level' AND lower(option_value COLLATE "C") NOT IN ('serializable', 'read_committed'));
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Не удалось подтвердить точную цель и mapping Oracle для %', p_target::regclass
            USING CONSTRAINT = 'etl_bulk_route';
    END IF;
    RETURN v_route;
END;
$$;

-- Находим функцию расширения с прямым EXECUTE и закрытым доступом PUBLIC.
CREATE OR REPLACE FUNCTION etl.oracle_execute_schema()
RETURNS name LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp AS $$
    SELECT n.nspname
    FROM pg_extension e JOIN pg_namespace n ON n.oid = e.extnamespace
    JOIN pg_proc p ON p.pronamespace = n.oid
    JOIN pg_depend d ON d.classid = 'pg_proc'::regclass AND d.objid = p.oid
        AND d.refclassid = 'pg_extension'::regclass AND d.refobjid = e.oid AND d.deptype = 'e'
    WHERE e.extname = 'oracle_fdw' AND p.proname = 'oracle_execute' AND p.prokind = 'f'
      AND p.proargtypes = ARRAY['name'::regtype::oid, 'text'::regtype::oid]::oidvector
      AND p.prorettype = 'void'::regtype AND NOT p.proretset
      AND has_schema_privilege(n.oid, 'USAGE')
      AND NOT EXISTS (
          SELECT FROM aclexplode(coalesce(p.proacl, acldefault('f', p.proowner))) a
          WHERE a.grantee = 0 AND a.privilege_type = 'EXECUTE'
      )
      AND EXISTS (
          SELECT FROM aclexplode(coalesce(p.proacl, acldefault('f', p.proowner))) a
          WHERE a.grantee = current_user::regrole AND a.privilege_type = 'EXECUTE'
      );
$$;

-- Здесь формируются только проверка, блокировка цели и фиксированный
-- DELETE с проверкой счётчика.
CREATE OR REPLACE FUNCTION etl.oracle_bulk_execute(
    p_route etl.oracle_bulk_targets, p_lock boolean, p_deleted bigint DEFAULT NULL
) RETURNS void LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_schema name := etl.oracle_execute_schema();
    v_server name;
    v_target text;
    v_command text;
BEGIN
    IF v_schema IS NULL THEN
        RAISE EXCEPTION 'Для массового удаления требуется прямой EXECUTE на oracle_execute(name,text) и закрытый доступ PUBLIC'
            USING CONSTRAINT = 'etl_bulk_execute';
    END IF;
    IF NOT has_table_privilege(p_route.target, 'SELECT') OR NOT has_table_privilege(p_route.target, 'DELETE')
       OR NOT has_any_column_privilege(p_route.target, 'INSERT') THEN
        RAISE EXCEPTION 'Для массового удаления нужны SELECT, INSERT и DELETE на foreign table'
            USING CONSTRAINT = 'etl_bulk_privilege';
    END IF;
    IF EXISTS (SELECT FROM pg_trigger WHERE tgrelid = p_route.target AND (tgtype & 8) <> 0 AND tgenabled <> 'D') THEN
        RAISE EXCEPTION 'На foreign table включён триггер DELETE'
            USING CONSTRAINT = 'etl_bulk_trigger';
    END IF;
    SELECT srvname INTO STRICT v_server FROM pg_foreign_server WHERE oid = p_route.server_oid;
    -- Oracle использует прописные имена без кавычек. Экранируем даже
    -- идентификаторы из проверенного маршрута при построении команды.
    v_target := format('"%s"."%s"', replace(p_route.remote_schema, '"', '""'),
                                     replace(p_route.remote_table, '"', '""'));
    IF p_lock THEN
        -- В SERIALIZABLE предыдущие проверки уже могли открыть снимок.
        -- Первый оператор новой транзакции блокирует именно физическую таблицу.
        PERFORM etl.close_oracle_connections(p_route.target::regclass::text);
        EXECUTE format('SELECT %I.oracle_execute($1::name, $2::text)', v_schema)
            USING v_server, format('LOCK TABLE %s IN EXCLUSIVE MODE NOWAIT', v_target);
        -- Контрольная точка после LOCK позволяет перед DELETE убедиться, что
        -- проверки словаря не завершили Oracle-транзакцию и её блокировка ещё действует.
        EXECUTE format('SELECT %I.oracle_execute($1::name, $2::text)', v_schema)
            USING v_server, 'SAVEPOINT etl_bulk_locked';
    END IF;
    -- Словарь читается в отдельном контексте той же сессии: его внутренние
    -- операции в Oracle не должны завершать транзакцию, которая держит LOCK.
    v_command := format($oracle$
        DECLARE
            PRAGMA AUTONOMOUS_TRANSACTION;
            v_owner CONSTANT VARCHAR2(128) := '%s';
            v_table CONSTANT VARCHAR2(128) := '%s';
            v_user CONSTANT VARCHAR2(128) := SYS_CONTEXT('USERENV', 'SESSION_USER');
            v_found NUMBER;
        BEGIN
            IF v_user IS NULL THEN
                RAISE_APPLICATION_ERROR(-20901, 'ETL bulk: missing Oracle session user');
            END IF;
            SELECT COUNT(*) INTO v_found
            FROM SYS.ALL_OBJECTS o JOIN SYS.ALL_TABLES t ON (t.owner = o.owner AND t.table_name = o.object_name)
            WHERE o.object_type = 'TABLE' AND o.subobject_name IS NULL
              AND NLSSORT(o.owner, 'NLS_SORT=BINARY') = NLSSORT(v_owner, 'NLS_SORT=BINARY')
              AND NLSSORT(o.object_name, 'NLS_SORT=BINARY') = NLSSORT(v_table, 'NLS_SORT=BINARY')
              AND t.temporary = 'N' AND t.nested = 'NO'
              AND NOT EXISTS (SELECT 1 FROM SYS.ALL_MVIEWS m WHERE m.owner = t.owner AND m.mview_name = t.table_name)
              AND NOT EXISTS (SELECT 1 FROM SYS.ALL_EXTERNAL_TABLES e WHERE e.owner = t.owner AND e.table_name = t.table_name);
            IF v_found <> 1 THEN
                RAISE_APPLICATION_ERROR(-20902, 'ETL bulk: physical table differs or is unsupported');
            END IF;
            IF NLSSORT(v_owner, 'NLS_SORT=BINARY') <> NLSSORT(v_user, 'NLS_SORT=BINARY') THEN
                SELECT COUNT(DISTINCT privilege) INTO v_found FROM SYS.ALL_TAB_PRIVS
                WHERE table_schema = v_owner AND table_name = v_table AND grantee = v_user
                  AND privilege IN ('SELECT', 'INSERT', 'DELETE');
                IF v_found <> 3 THEN
                    RAISE_APPLICATION_ERROR(-20903, 'ETL bulk: direct Oracle SELECT, INSERT and DELETE required');
                END IF;
            END IF;
            SELECT COUNT(*) INTO v_found FROM SYS.DBA_TRIGGERS
            WHERE table_owner = v_owner AND table_name = v_table
              AND status = 'ENABLED' AND INSTR(triggering_event, 'DELETE') > 0;
            IF v_found <> 0 THEN
                RAISE_APPLICATION_ERROR(-20904, 'ETL bulk: enabled Oracle DELETE trigger');
            END IF;
            SELECT COUNT(*) INTO v_found FROM SYS.DBA_CONSTRAINTS child
            JOIN SYS.DBA_CONSTRAINTS parent
              ON parent.owner = child.r_owner AND parent.constraint_name = child.r_constraint_name
            WHERE parent.owner = v_owner AND parent.table_name = v_table AND child.constraint_type = 'R'
              AND child.status = 'ENABLED' AND child.delete_rule IN ('CASCADE', 'SET NULL');
            IF v_found <> 0 THEN
                RAISE_APPLICATION_ERROR(-20905, 'ETL bulk: incoming Oracle foreign key modifies child');
            END IF;
            SELECT COUNT(*) INTO v_found FROM SYS.DBA_POLICIES
            WHERE object_owner = v_owner AND object_name = v_table AND enable = 'YES';
            IF v_found <> 0 THEN
                RAISE_APPLICATION_ERROR(-20906, 'ETL bulk: active Oracle row security policy');
            END IF;
            ROLLBACK;
        END;
    $oracle$, replace(p_route.remote_schema, '''', ''''''), replace(p_route.remote_table, '''', ''''''));
    EXECUTE format('SELECT %I.oracle_execute($1::name, $2::text)', v_schema) USING v_server, v_command;
    IF p_deleted IS NOT NULL THEN
        v_command := format($delete$
            BEGIN
                ROLLBACK TO etl_bulk_locked;
                DELETE FROM %s;
                IF SQL%%ROWCOUNT <> %s THEN
                    RAISE_APPLICATION_ERROR(-20907, 'ETL bulk: deleted row count differs');
                END IF;
            END;
        $delete$, v_target, p_deleted);
        EXECUTE format('SELECT %I.oracle_execute($1::name, $2::text)', v_schema) USING v_server, v_command;
    END IF;
END;
$$;

-- Проверяем права на все колонки снимка через текущий маршрут.
CREATE OR REPLACE FUNCTION etl.check_oracle_bulk_target(p_config etl.table_config)
RETURNS etl.oracle_bulk_targets LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_route etl.oracle_bulk_targets := etl.oracle_bulk_route(p_config.target);
BEGIN
    IF EXISTS (
        SELECT FROM etl.projected_attributes(p_config) a
        WHERE NOT has_column_privilege(p_config.target, a.attnum, 'INSERT')
    ) THEN
        RAISE EXCEPTION 'Поток %: для проекции снимка требуется INSERT на foreign table', p_config.id
            USING CONSTRAINT = 'etl_bulk_privilege';
    END IF;
    RETURN v_route;
END;
$$;

-- При обновлении сохраняем данные прежних допусков. Рабочие маршруты
-- определяются привязкой FDW и политикой проекта.
DROP FUNCTION IF EXISTS etl.confirm_oracle_bulk_target(oid,text,text,bigint);
DROP FUNCTION IF EXISTS etl.check_oracle_write_exclusivity(etl.table_config,text[]);
DROP FUNCTION IF EXISTS etl.certify_oracle_write_peer(oid);
DROP FUNCTION IF EXISTS etl.check_oracle_write_peer_for_target(oid);
DROP FUNCTION IF EXISTS etl.certify_oracle_bulk_peers(etl.oracle_bulk_targets);
DROP FUNCTION IF EXISTS etl.oracle_write_peers(oid,text[]);
DROP FUNCTION IF EXISTS etl.oracle_write_peer_signature(oid);
DROP FUNCTION IF EXISTS etl.check_oracle_write_peer(name,text,text,text,etl.oracle_bulk_targets[]);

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
    IF p_config.write_mode IN ('replace', 'upsert') AND p_config.oracle_bulk_delete IS NOT TRUE AND NOT EXISTS (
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
