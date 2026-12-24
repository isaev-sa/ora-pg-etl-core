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
    PERFORM etl.certify_oracle_write_peer(p_target);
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

-- Для массового пути допускаем только именованную таблицу на подтверждённом
-- сервере с персональным USER MAPPING владельца. Реквизиты mapping не читаем.
CREATE OR REPLACE FUNCTION etl.oracle_bulk_route(p_target oid)
RETURNS etl.oracle_bulk_targets LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_route etl.oracle_bulk_targets;
BEGIN
    SELECT r.oid, s.oid, i.endpoint_sha256, i.system_name, i.pdb_name, r.remote_schema, r.remote_table, m.umid
    INTO v_route.target, v_route.server_oid, v_route.endpoint_sha256, v_route.system_name, v_route.pdb_name,
        v_route.remote_schema, v_route.remote_table, v_route.mapping_oid
    FROM etl.oracle_routes r
    JOIN pg_foreign_table f ON f.ftrelid = r.oid
    JOIN pg_foreign_server s ON s.oid = f.ftserver
    JOIN etl.oracle_server_identity i ON i.server_name = r.server_name
      AND i.endpoint_sha256 = encode(sha256(convert_to(
            (SELECT option_value FROM pg_options_to_table(s.srvoptions) WHERE option_name = 'dbserver'),
            'UTF8')), 'hex')
    JOIN pg_user_mappings m ON m.srvid = s.oid AND m.umuser = current_user::regrole
    WHERE r.oid = p_target AND r.remote_schema <> '' AND r.remote_table <> ''
      AND left(ltrim(r.remote_table), 1) <> '('
      AND r.remote_schema COLLATE "C" !~ '["[:cntrl:]]' AND r.remote_table COLLATE "C" !~ '["[:cntrl:]]'
      -- Не используем режимы Oracle, отличные от принятого SERIALIZABLE.
      AND NOT EXISTS (SELECT FROM pg_options_to_table(s.srvoptions)
                      WHERE option_name = 'isolation_level' AND option_value <> 'serializable');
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
    v_command := format($oracle$
        DECLARE
            v_owner CONSTANT VARCHAR2(128) := '%s';
            v_table CONSTANT VARCHAR2(128) := '%s';
            v_db CONSTANT VARCHAR2(128) := '%s';
            v_pdb CONSTANT VARCHAR2(128) := '%s';
            v_user CONSTANT VARCHAR2(128) := '%s';
            v_found NUMBER;
        BEGIN
            IF SYS_CONTEXT('USERENV', 'DB_UNIQUE_NAME') IS NULL OR SYS_CONTEXT('USERENV', 'CON_NAME') IS NULL
               OR NLSSORT(SYS_CONTEXT('USERENV', 'DB_UNIQUE_NAME'), 'NLS_SORT=BINARY') <> NLSSORT(v_db, 'NLS_SORT=BINARY')
               OR NLSSORT(SYS_CONTEXT('USERENV', 'CON_NAME'), 'NLS_SORT=BINARY') <> NLSSORT(v_pdb, 'NLS_SORT=BINARY')
               OR NLSSORT(SYS_CONTEXT('USERENV', 'SESSION_USER'), 'NLS_SORT=BINARY') <> NLSSORT(v_user, 'NLS_SORT=BINARY')
            THEN
                RAISE_APPLICATION_ERROR(-20901, 'ETL bulk: Oracle database, PDB or user differs');
            END IF;
            %s
            SELECT COUNT(*) INTO v_found
            FROM SYS.ALL_OBJECTS o JOIN SYS.ALL_TABLES t ON (t.owner = o.owner AND t.table_name = o.object_name)
            WHERE o.object_id = %s AND o.object_type = 'TABLE' AND o.subobject_name IS NULL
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
            %s
        END;
    $oracle$, replace(p_route.remote_schema, '''', ''''''), replace(p_route.remote_table, '''', ''''''),
        replace(p_route.database_name, '''', ''''''), replace(p_route.pdb_name, '''', ''''''),
        replace(p_route.oracle_user, '''', ''''''),
        CASE WHEN p_lock OR p_deleted IS NOT NULL
             THEN format('LOCK TABLE %s IN EXCLUSIVE MODE NOWAIT;', v_target) ELSE '' END,
        p_route.object_id,
        CASE WHEN p_deleted IS NOT NULL THEN format($delete$
                DELETE FROM %s;
                IF SQL%%ROWCOUNT <> %s THEN
                    RAISE_APPLICATION_ERROR(-20907, 'ETL bulk: deleted row count differs');
                END IF;
             $delete$, v_target, p_deleted)
             ELSE '' END);
    EXECUTE format('SELECT %I.oracle_execute($1::name, $2::text)', v_schema) USING v_server, v_command;
END;
$$;

-- Подтверждение выделенной таблицы вводит доверенная команда после сверки
-- физического объекта Oracle. Повторный вызов не заменяет прежний допуск.
CREATE OR REPLACE FUNCTION etl.confirm_oracle_bulk_target(
    p_target oid, p_database text, p_oracle_user text, p_object_id bigint
) RETURNS void LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_route etl.oracle_bulk_targets;
BEGIN
    IF nullif(btrim(p_database), '') IS NULL OR nullif(btrim(p_oracle_user), '') IS NULL
       OR p_object_id IS NULL OR p_object_id <= 0 THEN
        RAISE EXCEPTION 'Укажите DB_UNIQUE_NAME, Oracle SESSION_USER и OBJECT_ID таблицы'
            USING CONSTRAINT = 'etl_bulk_route';
    END IF;
    PERFORM pg_advisory_xact_lock(4543565, p_target::int);
    PERFORM etl.lock_relation(p_target::regclass, true);
    v_route := etl.oracle_bulk_route(p_target);
    v_route.database_name := p_database;
    v_route.oracle_user := p_oracle_user;
    v_route.object_id := p_object_id;
    PERFORM etl.oracle_bulk_execute(v_route, false);
    INSERT INTO etl.oracle_bulk_targets SELECT (v_route).* ON CONFLICT DO NOTHING;
    IF EXISTS (
        SELECT FROM etl.oracle_bulk_targets b WHERE b.target <> p_target
        AND (b.database_name, b.pdb_name, b.object_id) = (p_database, v_route.pdb_name, p_object_id)
    ) THEN
        RAISE EXCEPTION 'У физической таблицы Oracle уже есть другой допуск к массовому удалению'
            USING CONSTRAINT = 'etl_bulk_shared';
    END IF;
    IF NOT EXISTS (SELECT FROM etl.oracle_bulk_targets b WHERE b.target = p_target
                   AND to_jsonb(b) = to_jsonb(v_route)) THEN
        RAISE EXCEPTION 'Цель отличается от ранее подтверждённой выделенной таблицы Oracle'
            USING CONSTRAINT = 'etl_bulk_route';
    END IF;
    PERFORM etl.certify_oracle_bulk_peers(v_route);
END;
$$;

-- Проверяем допуск заново при регистрации и после получения блокировки
-- приёмника во время загрузки. Удаление выполняется только после снимка.
CREATE OR REPLACE FUNCTION etl.check_oracle_bulk_target(p_config etl.table_config)
RETURNS etl.oracle_bulk_targets LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_route etl.oracle_bulk_targets := etl.oracle_bulk_route(p_config.target);
BEGIN
    SELECT b.database_name, b.oracle_user, b.object_id
    INTO v_route.database_name, v_route.oracle_user, v_route.object_id
    FROM etl.oracle_bulk_targets b
    WHERE (b.target, b.server_oid, b.endpoint_sha256, b.system_name, b.pdb_name, b.remote_schema,
           b.remote_table, b.mapping_oid)
        = (v_route.target, v_route.server_oid, v_route.endpoint_sha256, v_route.system_name,
           v_route.pdb_name, v_route.remote_schema, v_route.remote_table, v_route.mapping_oid);
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Поток %: выделенная таблица Oracle или mapping не подтверждены', p_config.id
            USING CONSTRAINT = 'etl_bulk_route';
    END IF;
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

-- Oracle сам разрешает имя и локальные синонимы под mapping проверяемого
-- маршрута. Адрес сервера и логическое имя системы не участвуют в сравнении.
CREATE OR REPLACE FUNCTION etl.check_oracle_write_peer(
    p_schema name, p_server text, p_owner text, p_table text, p_targets etl.oracle_bulk_targets[]
) RETURNS void LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_objects text;
    v_command text;
BEGIN
    SELECT string_agg(format('(''%s'',''%s'',%s)', replace(b.database_name, chr(39), repeat(chr(39), 2)),
                             replace(b.pdb_name, chr(39), repeat(chr(39), 2)), b.object_id), ', ')
    INTO v_objects FROM unnest(p_targets) b;

    v_command := format($oracle$
        DECLARE
            v_db VARCHAR2(128) := SYS_CONTEXT('USERENV','DB_UNIQUE_NAME');
            v_pdb VARCHAR2(128) := SYS_CONTEXT('USERENV','CON_NAME');
            v_owner VARCHAR2(128);
            v_name VARCHAR2(128);
            v_part2 VARCHAR2(128);
            v_link VARCHAR2(128);
            v_type NUMBER;
            v_object NUMBER;
            v_matches NUMBER;
        BEGIN
            IF v_db IS NULL OR v_pdb IS NULL THEN
                RAISE_APPLICATION_ERROR(-20909, 'ETL bulk: Oracle database or PDB could not be verified');
            END IF;
            SELECT MAX(object_id) INTO v_object FROM SYS.ALL_OBJECTS
            WHERE owner = '%s' AND object_name = '%s' AND subobject_name IS NULL AND object_type = 'TABLE';
            IF v_object IS NULL THEN
                SYS.DBMS_UTILITY.NAME_RESOLVE('%s', 0, v_owner, v_name, v_part2, v_link, v_type, v_object);
                SELECT COUNT(*) INTO v_matches FROM SYS.ALL_OBJECTS
                WHERE object_id = v_object AND subobject_name IS NULL AND object_type = 'TABLE';
                IF v_link IS NOT NULL OR v_matches <> 1 THEN
                    RAISE_APPLICATION_ERROR(-20909, 'ETL bulk: other Oracle write route does not resolve to a local table');
                END IF;
            END IF;
            SELECT COUNT(*) INTO v_matches FROM SYS.DUAL WHERE (v_db, v_pdb, v_object) IN (%s);
            IF v_matches <> 0 THEN
                RAISE_APPLICATION_ERROR(-20908, 'ETL bulk: another Oracle write route uses a reserved physical table');
            END IF;
        END;
    $oracle$, replace(p_owner, '''', ''''''), replace(p_table, '''', ''''''),
        replace(format('"%s"."%s"', replace(p_owner, '"', '""'), replace(p_table, '"', '""')), '''', ''''''),
        v_objects);
    EXECUTE format('SELECT %I.oracle_execute($1::name, $2::text)', p_schema) USING p_server, v_command;
END;
$$;

-- Фиксируем свойства, от которых зависит физическое назначение peer.
-- Ротация пароля того же логина не меняет подтверждённую привязку.
CREATE OR REPLACE FUNCTION etl.oracle_write_peer_signature(p_target oid)
RETURNS jsonb LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp AS $$
    SELECT jsonb_build_array(
        s.oid, s.srvname, encode(sha256(convert_to(
            (SELECT option_value FROM pg_options_to_table(s.srvoptions) WHERE option_name = 'dbserver'),
            'UTF8')), 'hex'), i.system_name, i.pdb_name, r.remote_schema, r.remote_table, m.umid,
        (SELECT option_value FROM pg_options_to_table(m.umoptions) WHERE option_name = 'user')
    )
    FROM etl.oracle_routes r
    JOIN pg_foreign_table f ON f.ftrelid = r.oid
    JOIN pg_foreign_server s ON s.oid = f.ftserver
    LEFT JOIN etl.oracle_server_identity i ON i.server_name = r.server_name
      AND i.endpoint_sha256 = encode(sha256(convert_to(
          (SELECT option_value FROM pg_options_to_table(s.srvoptions) WHERE option_name = 'dbserver'),
          'UTF8')), 'hex')
    JOIN pg_user_mappings m ON m.srvid = s.oid AND m.umuser = current_user::regrole
    WHERE r.oid = p_target;
$$;

-- Только подтверждённые записи могут легально писать через etl.load.
CREATE OR REPLACE FUNCTION etl.oracle_write_peers(
    p_target oid, p_replaced text[] DEFAULT ARRAY[]::text[]
) RETURNS TABLE (target oid) LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp AS $$
    SELECT DISTINCT r.oid
    FROM etl.table_config stored CROSS JOIN LATERAL etl.resolve_flow_relations(stored) c
    JOIN etl.oracle_routes r ON c.target = r.oid
    WHERE r.oid <> p_target AND c.direction = 'pg2oracle' AND c.id <> ALL(p_replaced)
      AND (c.registered_route->>'mode' = 'current_fdw'
           OR c.registered_route = etl.flow_route(c.source, c.target, c.direction));
$$;

-- Подтверждение выделенной цели получает доказательства независимости
-- уже зарегистрированных маршрутов. Дальнейший bulk CALL сверяет
-- локальные подписи и подключается только к своей Oracle-цели.
CREATE OR REPLACE FUNCTION etl.certify_oracle_bulk_peers(p_bulk etl.oracle_bulk_targets)
RETURNS void LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_schema name := etl.oracle_execute_schema();
    v_peer record;
BEGIN
    FOR v_peer IN
        SELECT r.*, etl.oracle_write_peer_signature(r.oid) AS signature
        FROM etl.oracle_write_peers(p_bulk.target) p JOIN etl.oracle_routes r ON r.oid = p.target
    LOOP
        PERFORM etl.check_oracle_write_peer(v_schema, v_peer.server_name, v_peer.remote_schema, v_peer.remote_table,
                                            ARRAY[p_bulk]);
        INSERT INTO etl.oracle_bulk_peers AS p (bulk_target, peer_target, bulk_identity, peer_signature)
        VALUES (p_bulk.target, v_peer.oid, jsonb_build_array(p_bulk.database_name, p_bulk.pdb_name, p_bulk.object_id),
                v_peer.signature)
        ON CONFLICT (bulk_target, peer_target) DO UPDATE
        SET bulk_identity = excluded.bulk_identity, peer_signature = excluded.peer_signature
        WHERE (p.bulk_identity, p.peer_signature) IS DISTINCT FROM (excluded.bulk_identity, excluded.peer_signature);
    END LOOP;
END;
$$;

-- Обычный маршрут с зарегистрированным подтверждением проверяет только
-- собственный mapping. При отзыве EXECUTE допускаются ранее проверенные
-- привязки с прежней локальной подписью.
CREATE OR REPLACE FUNCTION etl.check_oracle_write_peer_for_target(p_target oid)
RETURNS etl.oracle_bulk_targets[] LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_schema name;
    v_targets etl.oracle_bulk_targets[];
    v_peer record;
BEGIN
    SELECT ARRAY(SELECT b FROM etl.oracle_bulk_targets b WHERE b.target <> p_target) INTO v_targets;
    IF cardinality(v_targets) = 0 THEN
        RETURN v_targets;
    END IF;
    v_schema := etl.oracle_execute_schema();
    IF v_schema IS NULL THEN
        IF EXISTS (
            SELECT FROM unnest(v_targets) b
            WHERE EXISTS (
                SELECT FROM etl.table_config c WHERE c.oracle_bulk_delete AND c.enabled
                  AND (etl.resolve_flow_relations(c)).target = b.target
            ) AND NOT EXISTS (
                SELECT FROM etl.oracle_bulk_peers p
                WHERE p.bulk_target = b.target AND p.peer_target = p_target
                  AND p.bulk_identity = jsonb_build_array(b.database_name, b.pdb_name, b.object_id)
                  AND p.peer_signature = etl.oracle_write_peer_signature(p_target)
            )
        ) THEN
            RAISE EXCEPTION 'Нельзя подтвердить независимость приёмника Oracle % от выделенных целей', p_target::regclass
                USING CONSTRAINT = 'etl_bulk_peer';
        END IF;
        -- Прежний допуск разрешает CALL, но не подтверждает новые пары.
        RETURN ARRAY[]::etl.oracle_bulk_targets[];
    END IF;
    SELECT r.* INTO STRICT v_peer FROM etl.oracle_routes r WHERE r.oid = p_target;
    PERFORM etl.check_oracle_write_peer(v_schema, v_peer.server_name, v_peer.remote_schema, v_peer.remote_table, v_targets);
    RETURN v_targets;
END;
$$;

-- Сохраняем доказательство только после фактической проверки своего
-- назначения Oracle. Повтор обычной регистрации обновляет его при
-- изменении сервера или mapping.
CREATE OR REPLACE FUNCTION etl.certify_oracle_write_peer(p_target oid)
RETURNS void LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_signature jsonb := etl.oracle_write_peer_signature(p_target);
    v_targets etl.oracle_bulk_targets[] := etl.check_oracle_write_peer_for_target(p_target);
BEGIN
    INSERT INTO etl.oracle_bulk_peers AS p (bulk_target, peer_target, bulk_identity, peer_signature)
    SELECT b.target, p_target, jsonb_build_array(b.database_name, b.pdb_name, b.object_id), v_signature
    FROM unnest(v_targets) b
    ON CONFLICT (bulk_target, peer_target) DO UPDATE
    SET bulk_identity = excluded.bulk_identity, peer_signature = excluded.peer_signature
    WHERE (p.bulk_identity, p.peer_signature) IS DISTINCT FROM (excluded.bulk_identity, excluded.peer_signature);
END;
$$;

-- Чтение локальных подтверждений отделяет ошибку удалённого соседа от
-- активной загрузки. Неподтверждённое новое назначение требует регистрации.
CREATE OR REPLACE FUNCTION etl.check_oracle_write_exclusivity(
    p_config etl.table_config, p_replaced text[] DEFAULT ARRAY[]::text[]
) RETURNS void LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF p_config.direction <> 'pg2oracle' THEN
        RETURN;
    END IF;
    IF p_config.oracle_bulk_delete IS NOT TRUE THEN
        PERFORM etl.check_oracle_write_peer_for_target(p_config.target);
        RETURN;
    END IF;
    IF EXISTS (
        SELECT FROM etl.oracle_write_peers(p_config.target, p_replaced) v
        WHERE NOT EXISTS (
            SELECT FROM etl.oracle_bulk_peers p JOIN etl.oracle_bulk_targets b ON b.target = p.bulk_target
            WHERE p.bulk_target = p_config.target AND p.peer_target = v.target
              AND p.bulk_identity = jsonb_build_array(b.database_name, b.pdb_name, b.object_id)
              AND p.peer_signature = etl.oracle_write_peer_signature(v.target)
        )
    ) THEN
        RAISE EXCEPTION 'Поток %: новый или изменённый маршрут записи требует повторного подтверждения', p_config.id
            USING CONSTRAINT = 'etl_bulk_peer';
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
