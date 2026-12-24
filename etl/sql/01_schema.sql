-- Блокировка охватывает и первую установку, когда таблиц для LOCK ещё нет.
-- Одноаргументный ключ отделён от двухаргументных блокировок загрузки.
DO $install_lock$
BEGIN
    IF NOT pg_catalog.pg_try_advisory_xact_lock(4543564::bigint) THEN
        RAISE EXCEPTION 'В БД % уже выполняется установка ядра ETL', pg_catalog.current_database();
    END IF;
END;
$install_lock$;

-- Новый сеанс psql может войти от владельца или от логина с правом SET ROLE.
\if :{?single_user_mode}
\else
  \set single_user_mode false
\endif
\if :{?etl_owner}
\else
  \set etl_owner etl_owner
\endif
\if :{?etl_runner}
\else
  \set etl_runner etl_runner
\endif
\if :{?allow_role_change}
\else
  \set allow_role_change false
\endif

-- Параметры psql не подставляются внутрь DO. Передаём их как литералы,
-- чтобы выполнить ту же проверку, что в install.sql, без временных объектов.
SELECT pg_catalog.current_setting('search_path') AS etl_original_path,
       pg_catalog.current_setting('quote_all_identifiers') AS etl_original_quote,
       pg_catalog.current_setting('role') AS etl_original_role \gset
-- Одинаковая запись search_path в pg_proc.proconfig при любых настройках клиента.
SET LOCAL quote_all_identifiers = off;
SET LOCAL search_path = pg_catalog, pg_temp;
SELECT format('DO %L', format(
    'DECLARE v_single_user_mode boolean := %L; v_etl_owner text := %L;
             v_etl_runner text := %L; v_allow_role_change boolean := %L; BEGIN %s END;',
    :'single_user_mode', :'etl_owner', :'etl_runner', :'allow_role_change', $prepare$
DECLARE
    v_role pg_catalog.text;
    v_owner pg_catalog.oid;
    v_schema pg_catalog.oid;
    v_schema_owner pg_catalog.oid;
BEGIN
    IF v_single_user_mode IS NULL OR v_allow_role_change IS NULL THEN
        RAISE EXCEPTION 'Укажите true или false для single_user_mode и allow_role_change';
    END IF;
    FOREACH v_role IN ARRAY ARRAY[v_etl_owner, v_etl_runner] LOOP
        IF v_role IS NULL OR v_role !~ '[^[:space:]]'
           OR octet_length(v_role) > current_setting('max_identifier_length')::int THEN
            RAISE EXCEPTION 'Пустое или слишком длинное имя роли ETL';
        END IF;
    END LOOP;
    IF v_single_user_mode THEN
        IF v_etl_owner <> v_etl_runner OR v_etl_owner <> session_user::text
           OR v_etl_owner <> current_user::text THEN
            RAISE EXCEPTION 'Для single нужны одинаковые session_user, current_user, etl_owner и etl_runner';
        END IF;
    ELSIF v_etl_owner = v_etl_runner THEN
        RAISE EXCEPTION 'В режиме split владелец ядра и исполнитель должны быть разными ролями';
    END IF;

    IF NOT has_database_privilege(session_user, current_database(), 'CONNECT') THEN
        RAISE EXCEPTION 'Логину % требуется CONNECT на БД %', session_user, current_database();
    END IF;
    SELECT oid, nspowner INTO v_schema, v_schema_owner FROM pg_namespace WHERE nspname = 'etl';
    IF v_schema IS NOT NULL AND pg_get_userbyid(v_schema_owner)::text <> v_etl_owner
       AND NOT v_allow_role_change THEN
        RAISE EXCEPTION 'Схема etl принадлежит другому владельцу. Для передачи требуется allow_role_change=true';
    END IF;
    IF NOT v_single_user_mode THEN
        -- Создание групповых ролей требуется только при административной установке.
        FOREACH v_role IN ARRAY ARRAY[v_etl_owner, v_etl_runner] LOOP
            IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = v_role) THEN
                IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = current_user AND (rolsuper OR rolcreaterole)) THEN
                    RAISE EXCEPTION 'Роль % не найдена. Создайте её заранее или используйте логин с CREATEROLE', v_role;
                END IF;
                EXECUTE format('CREATE ROLE %I NOLOGIN', v_role);
            END IF;
        END LOOP;
    END IF;
    SELECT oid INTO STRICT v_owner FROM pg_roles WHERE rolname = v_etl_owner;
    IF NOT pg_has_role(session_user, v_owner, 'SET') THEN
        RAISE EXCEPTION 'Логину % требуется право SET ROLE %', session_user, v_etl_owner;
    END IF;
    IF NOT has_database_privilege(v_owner, current_database(), 'TEMPORARY') THEN
        RAISE EXCEPTION 'Владельцу % требуется TEMPORARY на БД %', v_etl_owner, current_database();
    END IF;
    IF v_schema_owner <> v_owner THEN
        IF NOT pg_has_role(v_owner, v_schema_owner, 'USAGE') THEN
            RAISE EXCEPTION 'Роль % должна наследовать права прежнего владельца %',
                v_etl_owner, pg_get_userbyid(v_schema_owner);
        END IF;
        IF NOT has_database_privilege(v_owner, current_database(), 'CREATE') THEN
            RAISE EXCEPTION 'Для передачи схемы etl роли % требуется CREATE на БД %', v_etl_owner, current_database();
        END IF;
        IF NOT EXISTS (SELECT FROM pg_class WHERE relnamespace = v_schema AND relname = 'core_version'
                       AND relkind = 'r' AND relowner = v_schema_owner) THEN
            RAISE EXCEPTION 'Передача схемы etl разрешена только после обновления с прежними ролями';
        END IF;
    END IF;
    -- Администратор может подготовить схему для NOLOGIN без CREATE на БД.
    -- Затем все четыре раздела выполняются от владельца до возврата роли в 04.
    IF current_user::text <> v_etl_owner THEN
        IF v_schema IS NULL AND has_database_privilege(current_user, current_database(), 'CREATE')
           AND pg_has_role(current_user, v_owner, 'SET') THEN
            EXECUTE format('CREATE SCHEMA etl AUTHORIZATION %I', v_etl_owner);
            v_schema := 'etl'::regnamespace;
        END IF;
        EXECUTE format('SET LOCAL ROLE %I', v_etl_owner);
    END IF;
    IF v_schema IS NULL THEN
        IF NOT has_database_privilege(v_owner, current_database(), 'CREATE') THEN
            RAISE EXCEPTION 'Для создания схемы etl требуется CREATE на БД %', current_database();
        END IF;
        CREATE SCHEMA etl;
    ELSIF NOT has_schema_privilege(v_owner, v_schema, 'USAGE')
       OR NOT has_schema_privilege(v_owner, v_schema, 'CREATE') THEN
        RAISE EXCEPTION 'Владельцу % требуются USAGE и CREATE на схему etl', v_etl_owner;
    END IF;
END;
$prepare$))
\gexec

\ir migrations/001_initial.sql
\ir migrations/002_delete_check.sql
\ir migrations/003_role_mode.sql
\ir migrations/004_load_steps.sql

-- Во время передачи has_*_privilege видит также временные права прежнего
-- владельца. Проверяем выдачи, которые останутся после снятия членства.
-- Читаем только локальные каталоги, без соединения с Oracle.
CREATE PROCEDURE pg_temp.etl_check_target_access(p_previous oid) LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp AS $access$
DECLARE
    v_owner oid := (SELECT oid FROM pg_roles WHERE rolname = current_user);
    v_login oid := (SELECT oid FROM pg_roles WHERE rolname = session_user);
    v_bypass_rls boolean := (SELECT rolsuper OR rolbypassrls FROM pg_roles WHERE oid = v_owner);
    v_roles oid[];
    v_login_roles oid[];
    v_rights text[];
    v_missing text;
    v_server record;
    v_rel record;
    v_attr record;
BEGIN
    -- В split CONNECT нужен логину администратора, а TEMP и CREATE — владельцу.
    -- Учитываем независимые пути наследования, PUBLIC и роль владельца БД.
    WITH RECURSIVE inherited(root, roleid) AS (
        SELECT oid, oid FROM pg_roles WHERE oid IN (v_owner, v_login)
        UNION
        SELECT i.root, m.roleid FROM pg_auth_members m JOIN inherited i ON i.roleid = m.member
        WHERE m.inherit_option AND m.roleid <> p_previous
    ), effective AS (
        SELECT root, roleid FROM inherited
        UNION ALL
        SELECT i.root, 'pg_database_owner'::regrole::oid
        FROM inherited i JOIN pg_database d ON d.datdba = i.roleid WHERE d.datname = current_database()
    )
    SELECT array_agg(roleid) FILTER (WHERE root = v_owner) || 0::oid,
           array_agg(roleid) FILTER (WHERE root = v_login) || 0::oid
    INTO v_roles, v_login_roles FROM effective;
    IF NOT (SELECT rolsuper FROM pg_roles WHERE oid = v_login) AND NOT EXISTS (
        SELECT FROM pg_database d, aclexplode(coalesce(d.datacl, acldefault('d', d.datdba))) a
        WHERE d.datname = current_database() AND a.grantee = ANY(v_login_roles) AND a.privilege_type = 'CONNECT'
    ) THEN
        RAISE EXCEPTION 'Логину % нужен CONNECT на БД % без прав прежнего владельца', session_user, current_database();
    END IF;
    IF NOT (SELECT rolsuper FROM pg_roles WHERE oid = v_owner) THEN
        v_rights := ARRAY(
            SELECT a.privilege_type FROM pg_database d, aclexplode(coalesce(d.datacl, acldefault('d', d.datdba))) a
            WHERE d.datname = current_database() AND a.grantee = ANY(v_roles)
        );
        IF NOT v_rights @> ARRAY['CREATE','TEMPORARY'] THEN
            RAISE EXCEPTION 'Роли % нужны CREATE и TEMPORARY на БД % без прав прежнего владельца',
                current_user, current_database();
        END IF;
    END IF;

    -- У обычного представления доступ к источнику остаётся у его владельца.
    -- Для прямого чтения, записи и security_invoker нужен собственный mapping.
    FOR v_server IN
        WITH foreign_relations(rel, attnum) AS (
            SELECT source::oid, 0 FROM etl.table_config
            UNION SELECT target::oid, 0 FROM etl.table_config
            UNION
            SELECT d.refobjid, d.refobjsubid FROM etl.table_config f JOIN pg_class c ON c.oid = f.source
            JOIN pg_rewrite r ON r.ev_class = c.oid AND r.rulename = '_RETURN'
            JOIN pg_depend d ON d.classid = 'pg_rewrite'::regclass AND d.objid = r.oid
                            AND d.refclassid = 'pg_class'::regclass AND d.refobjid <> c.oid
            WHERE c.relkind = 'v' AND (SELECT option_value::boolean FROM pg_options_to_table(c.reloptions)
                                       WHERE option_name = 'security_invoker')
        ), required(server, rel, attnum) AS (
            SELECT t.ftserver, f.rel, f.attnum FROM pg_foreign_table t JOIN foreign_relations f ON f.rel = t.ftrelid
            UNION
            -- Сохраняем доступ и к разрешённым серверам прежнего владельца,
            -- для которых поток ещё не зарегистрирован.
            SELECT m.srvid, NULL, NULL FROM etl.oracle_policy p JOIN pg_user_mappings m
              ON m.srvname::text = ANY(p.read_servers || p.write_servers)
            WHERE m.umuser = p_previous
        )
        SELECT s.*, r.rel::regclass, r.attnum, c.relacl, c.relowner
        FROM required r JOIN pg_foreign_server s ON s.oid = r.server
        LEFT JOIN pg_class c ON c.oid = r.rel
    LOOP
        IF NOT EXISTS (SELECT FROM pg_user_mappings WHERE srvid = v_server.oid AND umuser = v_owner)
           OR NOT EXISTS (
               SELECT FROM aclexplode(coalesce(v_server.srvacl, acldefault('S', v_server.srvowner)))
               WHERE grantee = ANY(v_roles) AND privilege_type = 'USAGE'
           ) THEN
            RAISE EXCEPTION 'Владельцу % нужны USAGE и собственный USER MAPPING на сервер %',
                current_user, v_server.srvname;
        END IF;
        -- Как в oracle_access, для блокировки FDW нужен SELECT хотя бы
        -- одной колонки даже при append_only. Для security_invoker сверяем
        -- все зависимости представления, включая поля его фильтра.
        IF v_server.rel IS NOT NULL AND NOT EXISTS (
            SELECT FROM aclexplode(coalesce(v_server.relacl, acldefault('r', v_server.relowner)))
            WHERE grantee = ANY(v_roles) AND privilege_type = 'SELECT'
        ) AND NOT EXISTS (
            SELECT FROM pg_attribute a, aclexplode(a.attacl) p
            WHERE a.attrelid = v_server.rel AND a.attnum > 0 AND NOT a.attisdropped
              AND (v_server.attnum = 0 OR a.attnum = v_server.attnum)
              AND p.grantee = ANY(v_roles) AND p.privilege_type = 'SELECT'
        ) THEN
            RAISE EXCEPTION 'Владельцу % требуется SELECT на % (номер колонки %, 0 — любая)',
                current_user, v_server.rel, v_server.attnum;
        END IF;
    END LOOP;

    -- Проверяем ту же функцию расширения, которую вызывает etl.begin_load.
    IF EXISTS (SELECT FROM etl.table_config) AND NOT EXISTS (
        SELECT FROM pg_extension e JOIN pg_namespace n ON n.oid = e.extnamespace
        JOIN pg_proc p ON p.pronamespace = n.oid
        JOIN pg_depend d ON d.classid = 'pg_proc'::regclass AND d.objid = p.oid
                        AND d.refclassid = 'pg_extension'::regclass AND d.refobjid = e.oid AND d.deptype = 'e'
        WHERE e.extname = 'oracle_fdw' AND p.proname = 'oracle_close_connections'
          AND p.prokind = 'f' AND p.pronargs = 0
          AND EXISTS (SELECT FROM aclexplode(coalesce(p.proacl, acldefault('f', p.proowner)))
                      WHERE grantee = ANY(v_roles) AND privilege_type = 'EXECUTE')
          AND EXISTS (SELECT FROM aclexplode(coalesce(n.nspacl, acldefault('n', n.nspowner)))
                      WHERE grantee = ANY(v_roles) AND privilege_type = 'USAGE')
    ) THEN
        RAISE EXCEPTION 'Владельцу % нужны USAGE на схему расширения oracle_fdw и EXECUTE на oracle_close_connections()',
            current_user;
    END IF;
    FOR v_rel IN
        SELECT f.*, x.rel, x.is_source, c.relkind, c.relowner, c.relacl, c.relrowsecurity,
               c.relforcerowsecurity, n.nspowner, n.nspacl
        FROM etl.table_config f CROSS JOIN LATERAL (VALUES (f.source, true), (f.target, false)) x(rel,is_source)
        LEFT JOIN pg_class c ON c.oid = x.rel LEFT JOIN pg_namespace n ON n.oid = c.relnamespace
    LOOP
        IF v_rel.relkind IS NULL OR NOT EXISTS (
            SELECT FROM aclexplode(coalesce(v_rel.nspacl, acldefault('n', v_rel.nspowner)))
            WHERE grantee = ANY(v_roles) AND privilege_type = 'USAGE'
        ) THEN
            RAISE EXCEPTION 'Поток %: проверьте объект % и USAGE владельца % на его схему',
                v_rel.id, v_rel.rel, current_user;
        END IF;
        v_rights := ARRAY(
            SELECT privilege_type FROM aclexplode(coalesce(v_rel.relacl, acldefault('r', v_rel.relowner)))
            WHERE grantee = ANY(v_roles)
        );
        -- row_security_active до снятия членства может видеть владельца таблицы.
        IF v_rel.relrowsecurity AND NOT v_bypass_rls
           AND (v_rel.relforcerowsecurity OR NOT v_rel.relowner = ANY(v_roles)) THEN
            RAISE EXCEPTION 'Поток %: к % для владельца % применяется RLS', v_rel.id, v_rel.rel, current_user;
        END IF;
        IF v_rel.relkind IN ('v','m') AND NOT 'SELECT' = ANY(v_rights) THEN
            RAISE EXCEPTION 'Поток %: владельцу % нужен SELECT на представление %', v_rel.id, current_user, v_rel.rel;
        END IF;
        -- Под security_invoker чтение идёт с правами будущего владельца
        -- ядра. Временное наследование прежней роли после перехода исчезнет.
        IF v_rel.is_source AND v_rel.direction = 'pg2oracle' AND v_rel.relkind = 'v'
           AND (SELECT option_value::boolean FROM pg_class c, pg_options_to_table(c.reloptions)
                WHERE c.oid = v_rel.rel AND option_name = 'security_invoker')
           AND EXISTS (
               SELECT FROM pg_rewrite r JOIN pg_depend d
                   ON d.classid = 'pg_rewrite'::regclass AND d.objid = r.oid AND d.refclassid = 'pg_class'::regclass
               JOIN pg_class t ON t.oid = d.refobjid AND t.oid <> r.ev_class
               WHERE r.ev_class = v_rel.rel AND r.rulename = '_RETURN' AND NOT EXISTS (
                   SELECT FROM aclexplode(coalesce(t.relacl, acldefault('r', t.relowner)))
                   WHERE grantee = ANY(v_roles) AND privilege_type = 'SELECT'
               )
           ) THEN
            RAISE EXCEPTION 'Поток %: владельцу % нужен SELECT на базы security_invoker', v_rel.id, current_user;
        END IF;
        IF v_rel.is_source THEN
            -- Для LOCK TABLE в ACCESS SHARE одних выдач на колонки недостаточно.
            IF v_rel.relkind = 'r' AND NOT v_rights && ARRAY['SELECT','INSERT','UPDATE','DELETE','TRUNCATE','MAINTAIN'] THEN
                RAISE EXCEPTION 'Поток %: владельцу % нужно право блокировки источника %',
                    v_rel.id, current_user, v_rel.rel;
            END IF;
        ELSE
            IF v_rel.direction = 'oracle2pg' AND NOT v_rights && ARRAY['UPDATE','DELETE','TRUNCATE','MAINTAIN'] THEN
                RAISE EXCEPTION 'Поток %: владельцу % нужно право блокировки %', v_rel.id, current_user, v_rel.rel;
            END IF;
            IF (v_rel.retention_col IS NOT NULL OR v_rel.retention_interval IS NOT NULL)
               AND NOT v_rights @> ARRAY['SELECT','DELETE'] THEN
                RAISE EXCEPTION 'Поток %: для очистки владельцу % нужны SELECT и DELETE на таблицу %',
                    v_rel.id, current_user, v_rel.rel;
            END IF;
            IF (v_rel.write_mode = 'replace' OR (v_rel.direction = 'pg2oracle' AND v_rel.write_mode = 'upsert')
                OR v_rel.delete_check_mode IN ('by_key_full','by_key_period'))
               AND NOT 'DELETE' = ANY(v_rights) THEN
                RAISE EXCEPTION 'Поток %: владельцу % нужен DELETE на %', v_rel.id, current_user, v_rel.rel;
            END IF;
        END IF;
        -- Учитываем привилегии на отдельные колонки проекции и служебные поля.
        FOR v_attr IN
            SELECT a.attname, a.attnum, a.atthasdef, v_rights || ARRAY(
                SELECT privilege_type FROM aclexplode(a.attacl) WHERE grantee = ANY(v_roles)
            ) AS rights,
            CASE WHEN v_rel.load_cols IS NOT NULL THEN a.attname::text = ANY(v_rel.load_cols)
                 ELSE a.attname NOT IN ('load_id','loaded_at','row_hash')
                    AND EXISTS (SELECT FROM pg_attribute b
                                WHERE b.attrelid = CASE WHEN v_rel.is_source THEN v_rel.target ELSE v_rel.source END
                                  AND b.attname = a.attname AND b.attnum > 0 AND NOT b.attisdropped)
            END AS projected
            FROM pg_attribute a
            WHERE a.attrelid = v_rel.rel AND a.attnum > 0 AND NOT a.attisdropped
        LOOP
            IF v_rel.is_source THEN
                -- History-diff хеширует все поля источника независимо от load_cols.
                CONTINUE WHEN NOT v_attr.projected AND v_rel.write_mode <> 'diff_append'
                    AND (v_rel.load_mode <> 'incremental' OR v_attr.attname IS DISTINCT FROM v_rel.watermark_col);
            ELSIF NOT v_attr.projected
                  AND NOT (v_rel.write_mode IN ('diff_append','generation') AND v_attr.attname IN ('load_id','loaded_at'))
                  AND NOT (v_rel.write_mode = 'diff_append' AND v_attr.attname = 'row_hash') THEN
                -- Для пропущенной при INSERT колонки serial или DEFAULT nextval
                -- проверяем права по зависимости, не вызывая саму последовательность.
                IF v_attr.atthasdef AND EXISTS (
                    SELECT FROM pg_attrdef def
                    JOIN pg_depend d ON d.classid = 'pg_attrdef'::regclass AND d.objid = def.oid
                                    AND d.refclassid = 'pg_class'::regclass
                    JOIN pg_class seq ON seq.oid = d.refobjid AND seq.relkind = 'S'
                    WHERE def.adrelid = v_rel.rel AND def.adnum = v_attr.attnum AND NOT EXISTS (
                        SELECT FROM aclexplode(coalesce(seq.relacl, acldefault('s', seq.relowner)))
                        WHERE grantee = ANY(v_roles) AND privilege_type IN ('USAGE','UPDATE')
                    )
                ) THEN
                    RAISE EXCEPTION 'Поток %: владельцу % нужен USAGE или UPDATE последовательности для %.%',
                        v_rel.id, current_user, v_rel.rel, v_attr.attname;
                END IF;
                -- При замене версии в Oracle заново вставляются и непереносимые поля.
                CONTINUE WHEN v_rel.direction <> 'pg2oracle' OR v_rel.write_mode <> 'upsert';
            END IF;
            v_missing := CASE
                WHEN (v_rel.is_source OR v_rel.write_mode IN ('upsert','replace'))
                     AND NOT 'SELECT' = ANY(v_attr.rights) THEN 'SELECT'
                WHEN NOT v_rel.is_source AND NOT 'INSERT' = ANY(v_attr.rights) THEN 'INSERT'
                WHEN NOT v_rel.is_source AND v_rel.direction = 'oracle2pg' AND v_rel.write_mode = 'upsert'
                     AND NOT v_attr.attname::text = ANY(v_rel.key_cols)
                     AND NOT 'UPDATE' = ANY(v_attr.rights) THEN 'UPDATE'
            END;
            IF v_missing IS NOT NULL THEN
                RAISE EXCEPTION 'Поток %: владельцу % требуется % на %.%',
                    v_rel.id, current_user, v_missing, v_rel.rel, v_attr.attname;
            END IF;
        END LOOP;
    END LOOP;
END;
$access$;

-- Один список для передачи владения и проверки прав в 04. На новой БД
-- сигнатуры разрешаются только после создания всех перегрузок в 02 и 03.
CREATE FUNCTION pg_temp.etl_step_procedures() RETURNS regprocedure[]
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $steps$
BEGIN
    RETURN ARRAY[
        'etl.load_step(jsonb,text,text,boolean,timestamptz)',
        'etl.append_events(jsonb,text,etl.table_config,text,bigint,etl.table_state)',
        'etl.append_history_diff(jsonb,text,etl.table_config,text,bigint,etl.table_state)',
        'etl.append_history_generation(jsonb,text,etl.table_config,text,bigint,etl.table_state)',
        'etl.begin_load(jsonb,text,etl.table_config,timestamptz)',
        'etl.finish_load(jsonb,text,text,bigint,etl.load_result)',
        'etl.prepare_upsert(jsonb,text,etl.table_config,text,bigint,etl.table_state)',
        'etl.replace_snapshot(jsonb,text,etl.table_config,text,bigint)',
        'etl.stage_checked_delta(jsonb,text,etl.table_config,bigint,text,text,text,text)',
        'etl.stage_history(jsonb,text,etl.table_config,text,bigint,etl.table_state)',
        'etl.stage_snapshot(jsonb,text,etl.table_config,text,bigint)',
        'etl.stage_source(jsonb,text,etl.table_config,text,bigint,etl.table_state)',
        'etl.upsert_oracle(jsonb,text,etl.table_config,text,bigint,etl.table_state)',
        'etl.upsert_pg(jsonb,text,etl.table_config,text,bigint,etl.table_state)'
    ]::regprocedure[];
END;
$steps$;

-- Передаём только проверенные объекты ревизии 4. Имена со всеми входными
-- типами исключают подмену подпрограммы одноимённой перегрузкой.
CREATE PROCEDURE pg_temp.etl_transfer(p_previous oid, p_previous_runner text) LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp AS $transfer$
DECLARE
    v_schema oid := 'etl'::regnamespace;
    v_owner oid := (SELECT oid FROM pg_roles WHERE rolname = current_user);
    v_runner oid := (SELECT oid FROM pg_roles WHERE rolname = p_previous_runner);
    v_tables name[] := ARRAY['core_version','schema_migrations','table_config','table_state','row_state',
                             'run_log','oracle_policy','oracle_bindings','load_activity'];
    v_views name[] := ARRAY['oracle_sources','oracle_routes','oracle_targets',
                            'active_loads','load_progress','load_step_history'];
    v_types name[] := v_tables || v_views || 'load_result'::name;
    v_functions regprocedure[] := ARRAY[
        'etl.check_oracle_key_plan(text,integer)', 'etl.check_oracle_values(text,text)',
        'etl.confirm_oracle_target(text,oid,text,text,text)',
        'etl.delta_predicate(etl.table_config,timestamp)', 'etl.fdw_names(jsonb)',
        'etl.load_columns(etl.table_config)', 'etl.lock_relation(regclass,boolean)',
        'etl.lock_local_view(oid)', 'etl.safe_view_expression(oid)', 'etl.validate_local_view(text,oid)',
        'etl.load_step_codes()', 'etl.sample_loads()',
        'etl.oracle_access(oid,oid,oid,integer)', 'etl.oracle_key(text[])',
        'etl.oracle_key_batches(text,text,text,text[])', 'etl.projected_attributes(etl.table_config)',
        'etl.retention_batch(text,timestamptz,text)', 'etl.retention_bound(text,interval,timestamptz)',
        'etl.retention_column(etl.table_config)', 'etl.retention_profile(etl.table_config)',
        'etl.retention_target(regclass)', 'etl.validate_delete_check(etl.table_config)',
        'etl.validate_history_target(etl.table_config)', 'etl.validate_pg2oracle(etl.table_config)',
        'etl.validate_relations(etl.table_config)', 'etl.validate_relations(etl.table_config,text[])'
    ]::regprocedure[];
    v_procedures regprocedure[] := ARRAY[
        'etl.append_events(etl.table_config,text,bigint,etl.table_state)',
        'etl.append_history_diff(etl.table_config,text,bigint,etl.table_state)',
        'etl.append_history_generation(etl.table_config,text,bigint,etl.table_state)',
        'etl.begin_load(etl.table_config,timestamptz)', 'etl.delete_missing(etl.table_config,bigint,text,text,text,text)',
        'etl.finish_load(text,bigint,etl.load_result)', 'etl.load(text,text,text,text)',
        'etl.log_load_error(text,timestamptz,text,text,text,text)',
        'etl.prepare_upsert(etl.table_config,text,bigint,etl.table_state)',
        'etl.replace_snapshot(etl.table_config,text,bigint)', 'etl.retention(text)',
        'etl.stage_checked_delta(etl.table_config,bigint,text,text,text,text)',
        'etl.stage_delete_candidates(etl.table_config,bigint,timestamptz)',
        'etl.stage_history(etl.table_config,text,bigint,etl.table_state)',
        'etl.stage_history_hashes(text,text,text,text,bigint,bigint)',
        'etl.stage_snapshot(etl.table_config,text,bigint)',
        'etl.stage_source(etl.table_config,text,bigint,etl.table_state)',
        'etl.upsert_oracle(etl.table_config,text,bigint,etl.table_state)',
        'etl.upsert_pg(etl.table_config,text,bigint,etl.table_state)'
    ]::regprocedure[] || pg_temp.etl_step_procedures();
    v_name name;
    v_proc regprocedure;
BEGIN
    -- Смена возможна только в окне обслуживания. Активный вызов не должен
    -- продолжить работу с другими правами после ожидания установщика.
    FOREACH v_name IN ARRAY v_tables LOOP
        EXECUTE format('LOCK TABLE ONLY etl.%I IN ACCESS EXCLUSIVE MODE NOWAIT', v_name);
    END LOOP;
    IF NOT EXISTS (SELECT FROM pg_namespace WHERE oid = v_schema AND nspowner = p_previous)
       OR EXISTS (SELECT FROM pg_proc WHERE pronamespace = v_schema AND (
            proowner <> p_previous OR NOT ((prokind = 'f' AND oid = ANY(v_functions))
                                        OR (prokind = 'p' AND oid = ANY(v_procedures)))))
       OR EXISTS (SELECT FROM pg_depend WHERE refclassid = 'pg_namespace'::regclass AND refobjid = v_schema
                  AND classid NOT IN ('pg_class'::regclass, 'pg_proc'::regclass, 'pg_type'::regclass,
                                      'pg_default_acl'::regclass)) THEN
        RAISE EXCEPTION 'Неизвестный объект или неожиданный владелец в схеме etl';
    END IF;

    -- ALTER TABLE передаёт также первичный индекс и последовательность
    -- IDENTITY. Запрещаем произвольные индексы и зависимости от чужих таблиц.
    IF (SELECT count(*) FROM pg_class WHERE relnamespace = v_schema)
          <> 2 * cardinality(v_tables) + cardinality(v_views) + 2
       OR EXISTS (
            SELECT FROM pg_class c WHERE c.relnamespace = v_schema AND (
                c.relowner <> p_previous OR c.relpersistence <> 'p' OR c.relrowsecurity OR NOT (
                    (c.relkind = 'r' AND c.relname = ANY(v_tables))
                    OR (c.relkind = 'v' AND c.relname = ANY(v_views))
                    OR (c.relkind = 'c' AND c.relname = 'load_result')
                    OR (c.relkind = 'S' AND c.relname = 'run_log_run_id_seq')
                    OR (c.relkind = 'i' AND EXISTS (
                        SELECT FROM pg_index i JOIN pg_class t ON t.oid = i.indrelid
                        WHERE i.indexrelid = c.oid AND i.indisprimary AND t.relnamespace = v_schema
                          AND t.relname = ANY(v_tables) AND c.relname::text = t.relname || '_pkey'
                    ))
                )
            )
       ) OR NOT EXISTS (
           SELECT FROM pg_depend WHERE classid = 'pg_class'::regclass AND objid = 'etl.run_log_run_id_seq'::regclass
             AND refclassid = 'pg_class'::regclass AND refobjid = 'etl.run_log'::regclass AND refobjsubid = 1
             AND deptype = 'i'
       ) THEN
        RAISE EXCEPTION 'Проверьте перечень таблиц, индексов, представлений, последовательностей etl и их владельцев';
    END IF;
    -- Типы строк и их массивы передаются PostgreSQL автоматически.
    IF (SELECT count(*) FROM pg_type WHERE typnamespace = v_schema) <> 2 * cardinality(v_types)
       OR EXISTS (
           SELECT FROM pg_type t WHERE t.typnamespace = v_schema AND (t.typowner <> p_previous OR NOT EXISTS (
               SELECT FROM pg_class c JOIN pg_type b ON b.oid = c.reltype AND b.typrelid = c.oid
               WHERE c.relnamespace = v_schema AND c.relname = ANY(v_types) AND b.typtype = 'c'
                 AND b.typname = c.relname AND b.typnamespace = v_schema
                 AND (t.oid = b.oid OR (t.oid = b.typarray AND t.typelem = b.oid AND t.typtype = 'b'
                                      AND t.typname::text = '_' || b.typname))
           ))
       ) OR EXISTS (
           SELECT FROM pg_class c WHERE c.relnamespace = v_schema AND (
               EXISTS (SELECT FROM pg_trigger WHERE tgrelid = c.oid AND NOT tgisinternal)
               OR EXISTS (SELECT FROM pg_policy WHERE polrelid = c.oid)
               OR EXISTS (SELECT FROM pg_rewrite WHERE ev_class = c.oid AND rulename <> '_RETURN')
               OR EXISTS (SELECT FROM pg_inherits WHERE inhrelid = c.oid OR inhparent = c.oid)
           )
       ) OR EXISTS (
           -- Первичные ключи, ссылки и CHECK уже проверены по содержимому в etl_migrate.
           -- На остальных таблицах ограничений сверх первичного ключа нет.
           WITH expected(rel, kind, n) AS (VALUES
               ('etl.oracle_policy'::regclass, 'c', 1), ('etl.oracle_bindings'::regclass, 'f', 1),
               ('etl.core_version'::regclass, 'c', 4), ('etl.schema_migrations'::regclass, 'c', 2)
           ), actual AS (
               SELECT conrelid AS rel, contype::text AS kind, count(*) AS n FROM pg_constraint
               WHERE connamespace = v_schema AND contype <> 'p' GROUP BY conrelid, contype
           )
           SELECT FROM expected e FULL JOIN actual a USING (rel, kind) WHERE a.n IS DISTINCT FROM e.n
       ) THEN
        RAISE EXCEPTION 'Неизвестный тип, ограничение или зависимый объект в схеме etl';
    END IF;
    IF v_runner <> p_previous AND (
        NOT EXISTS (SELECT FROM pg_namespace n, aclexplode(n.nspacl) a WHERE n.oid = v_schema
                    AND a.grantee = v_runner AND a.privilege_type = 'USAGE')
        OR (SELECT count(DISTINCT p.oid) FROM pg_proc p, aclexplode(p.proacl) a
            WHERE p.oid IN ('etl.load(text,text,text,text)'::regprocedure, 'etl.retention(text)'::regprocedure,
                            'etl.retention_batch(text,timestamptz,text)'::regprocedure,
                            'etl.log_load_error(text,timestamptz,text,text,text,text)'::regprocedure)
              AND a.grantee = v_runner AND a.privilege_type = 'EXECUTE') <> 4
    ) THEN
        RAISE EXCEPTION 'Прежние выдачи USAGE и EXECUTE не соответствуют исполнителю %', p_previous_runner;
    END IF;
    IF p_previous = v_owner THEN
        RETURN;
    END IF;
    CALL pg_temp.etl_check_target_access(p_previous);
    ALTER SCHEMA etl OWNER TO CURRENT_USER;
    FOREACH v_name IN ARRAY v_tables LOOP
        EXECUTE format('ALTER TABLE etl.%I OWNER TO CURRENT_USER', v_name);
    END LOOP;
    ALTER TYPE etl.load_result OWNER TO CURRENT_USER;
    FOREACH v_name IN ARRAY v_views LOOP
        EXECUTE format('ALTER VIEW etl.%I OWNER TO CURRENT_USER', v_name);
    END LOOP;
    FOREACH v_proc IN ARRAY v_functions || v_procedures LOOP
        EXECUTE format('ALTER ROUTINE %s OWNER TO CURRENT_USER', v_proc);
    END LOOP;
END;
$transfer$;

-- Нормализуем вывод pg_get_expr и pg_get_constraintdef только на время
-- проверки. Настройки клиента восстанавливаются при выходе из процедуры.
CREATE PROCEDURE pg_temp.etl_migrate(p_runner text, p_allow_role_change boolean) LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp SET quote_all_identifiers = off AS $migrate$
DECLARE
    v_target_release constant text := '0.6.0';
    v_target_revision constant integer := 4;
    v_release text;
    v_revision integer := 0;
    v_step integer;
    v_name text;
    v_source text;
    v_checksum text;
    v_description text;
    v_applied_release text;
    v_previous_release numeric[] := ARRAY[0, 0, 0];
    v_owner oid := (SELECT oid FROM pg_roles WHERE rolname = current_user);
    v_runner oid := (SELECT oid FROM pg_roles WHERE rolname = p_runner);
    v_mode text := CASE WHEN v_owner = v_runner THEN 'single' ELSE 'split' END;
    v_schema oid := 'etl'::regnamespace;
    v_schema_owner oid := (SELECT nspowner FROM pg_namespace WHERE oid = v_schema);
    v_previous_mode text;
    v_previous_owner text;
    v_previous_runner text;
    v_change boolean := false;
    v_legacy boolean := false;
    v_bad_table text;
BEGIN
    IF to_regclass('etl.core_version') IS NULL AND to_regclass('etl.schema_migrations') IS NULL THEN
        -- Отсутствие версии само по себе не означает, что БД пуста.
        v_legacy := EXISTS (SELECT FROM pg_class WHERE relnamespace = v_schema)
                 OR EXISTS (SELECT FROM pg_proc WHERE pronamespace = v_schema)
                 OR EXISTS (SELECT FROM pg_type WHERE typnamespace = v_schema);
        IF v_legacy AND (
            (SELECT array_agg(relname::text ORDER BY relname COLLATE "C") FROM pg_class
             WHERE relnamespace = v_schema AND relkind IN ('r','p','f')) IS DISTINCT FROM
                ARRAY['oracle_bindings','oracle_policy','row_state','run_log','table_config','table_state']
            OR to_regprocedure('etl.load(text,text,text,text)') IS NULL
            OR to_regprocedure('etl.retention(text)') IS NULL
            OR to_regtype('etl.load_result') IS NULL
            OR to_regclass('etl.oracle_sources') IS NULL
            OR to_regclass('etl.oracle_targets') IS NULL
            OR to_regclass('etl.oracle_routes') IS NULL
        ) THEN
            RAISE EXCEPTION 'Неизвестная структура etl без версии. Поддерживаются стенды Р10 и Р11';
        END IF;
    ELSE
        IF (SELECT count(*) FROM pg_class WHERE relnamespace = v_schema
            AND relname IN ('core_version','schema_migrations')
            AND relowner = v_schema_owner AND relkind = 'r') <> 2 THEN
            RAISE EXCEPTION 'Повреждены таблицы версий ядра ETL';
        END IF;
        SELECT release_version, schema_revision INTO v_release, v_revision
        FROM etl.core_version WHERE singleton;
        IF v_release IS NULL OR v_revision IS NULL OR v_revision < 1
           OR v_release !~ '^(0|[1-9][0-9]*)([.](0|[1-9][0-9]*)){2}$'
           OR (SELECT count(*) FROM etl.core_version) <> 1 THEN
            RAISE EXCEPTION 'Повреждена запись версии ядра ETL';
        END IF;
        -- Сравнение по числам сохраняет правильный порядок для 0.9.0 и 0.10.0.
        IF string_to_array(v_release, '.')::numeric[] > string_to_array(v_target_release, '.')::numeric[]
           OR v_revision > v_target_revision THEN
            RAISE EXCEPTION 'Понижение версии ETL запрещено (% / % → % / %)',
                v_release, v_revision, v_target_release, v_target_revision;
        END IF;
        IF (SELECT count(*) FROM etl.schema_migrations) <> v_revision THEN
            RAISE EXCEPTION 'История миграций не соответствует ревизии %', v_revision;
        END IF;
    END IF;

    IF v_legacy OR v_revision BETWEEN 1 AND 2 THEN
        IF v_mode <> 'split' OR v_schema_owner <> v_owner THEN
            RAISE EXCEPTION 'Сначала обновите прежнюю установку в split с действующими ролями';
        END IF;
        -- До ревизии 3 имена не хранились. Проверяем штатные прямые выдачи
        -- до GRANT, чтобы не принять логин, который только наследует группу.
        IF NOT EXISTS (SELECT FROM pg_class WHERE oid = to_regclass('etl.table_config')
                       AND relkind = 'r' AND relowner = v_owner)
           OR NOT EXISTS (SELECT FROM pg_namespace n, aclexplode(n.nspacl) a
                          WHERE n.oid = v_schema AND a.grantee = v_runner AND a.privilege_type = 'USAGE')
           OR EXISTS (
               SELECT FROM (VALUES ('etl.load(text,text,text,text)'), ('etl.retention(text)'),
                   ('etl.retention_batch(text,timestamptz,text)'),
                   ('etl.log_load_error(text,timestamptz,text,text,text,text)')) AS api(signature)
               WHERE NOT EXISTS (
                   SELECT FROM pg_proc p, aclexplode(p.proacl) a
                   WHERE p.oid = to_regprocedure(api.signature) AND p.proowner = v_owner
                     AND a.grantee = v_runner AND a.privilege_type = 'EXECUTE'
               )
           ) THEN
            RAISE EXCEPTION 'Для обновления в split проверьте прежнего владельца и права исполнителя %', p_runner
                USING HINT = 'Ожидаются USAGE на схему etl и EXECUTE на load, retention, retention_batch и log_load_error.';
        END IF;
    ELSIF v_revision >= 3 THEN
        SELECT role_mode, owner_role, runner_role INTO STRICT v_previous_mode, v_previous_owner, v_previous_runner
        FROM etl.core_version WHERE singleton;
        v_change := (v_previous_mode, v_previous_owner, v_previous_runner)
                    IS DISTINCT FROM (v_mode, current_user::text, p_runner);
        IF v_change AND NOT p_allow_role_change THEN
            RAISE EXCEPTION 'Режим или роли отличаются от etl.core_version. Требуется allow_role_change=true';
        END IF;
        IF v_previous_owner IS DISTINCT FROM pg_get_userbyid(v_schema_owner)::text
           OR NOT EXISTS (SELECT FROM pg_roles WHERE rolname = v_previous_runner) THEN
            RAISE EXCEPTION 'Прежние роли в etl.core_version не соответствуют владельцу схемы или исполнителю';
        END IF;
        IF v_change AND v_revision <> v_target_revision THEN
            RAISE EXCEPTION 'Сначала выполните миграции с прежним режимом и ролями';
        END IF;
    END IF;

    IF v_revision = 0 THEN
        CREATE TABLE etl.core_version (
            singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
            release_version text NOT NULL CHECK (release_version ~ '^(0|[1-9][0-9]*)([.](0|[1-9][0-9]*)){2}$'),
            schema_revision integer NOT NULL CHECK (schema_revision > 0),
            installed_at timestamptz NOT NULL DEFAULT clock_timestamp()
        );
        CREATE TABLE etl.schema_migrations (
            revision integer PRIMARY KEY CHECK (revision > 0),
            description text NOT NULL,
            release_version text NOT NULL,
            checksum text NOT NULL CHECK (checksum ~ '^[0-9a-f]{64}$'),
            applied_at timestamptz NOT NULL DEFAULT clock_timestamp()
        );
    END IF;

    RAISE NOTICE 'БД %, ядро % → %, ревизия % → %', current_database(),
        coalesce(v_release, CASE WHEN v_legacy THEN 'Р10/Р11 без версии' ELSE 'новая установка' END),
        v_target_release, v_revision, v_target_revision;

    FOR v_step IN 1..v_target_revision LOOP
        v_name := 'etl_migration_' || lpad(v_step::text, 3, '0');
        -- Хешируем тело, которое действительно получил сервер, включая описание.
        -- В файлах psql и автономной сборке возможны разные окончания строк.
        SELECT replace(prosrc, E'\r\n', E'\n') INTO STRICT v_source
        FROM pg_proc WHERE pronamespace = pg_my_temp_schema() AND proname = v_name
            AND proowner = v_owner AND pronargs = 0 AND prokind = 'f';
        v_checksum := encode(sha256(convert_to(v_source, 'UTF8')), 'hex');
        v_description := substring(v_source FROM E'^\n-- ([^\n]+)\n');
        IF v_description IS NULL THEN
            RAISE EXCEPTION 'Нет описания миграции %', v_step;
        END IF;
        IF v_step <= v_revision THEN
            SELECT release_version INTO v_applied_release FROM etl.schema_migrations
            WHERE revision = v_step AND checksum = v_checksum AND description = v_description;
            IF NOT FOUND THEN
                RAISE EXCEPTION 'Миграция % отсутствует или изменена. Проверьте историю и контрольную сумму', v_step;
            END IF;
            IF v_applied_release IS NULL OR v_applied_release !~ '^(0|[1-9][0-9]*)([.](0|[1-9][0-9]*)){2}$'
               OR string_to_array(v_applied_release, '.')::numeric[]
                  NOT BETWEEN v_previous_release AND string_to_array(v_release, '.')::numeric[] THEN
                RAISE EXCEPTION 'Версия выпуска в истории миграции % не согласуется с установкой', v_step;
            END IF;
            v_previous_release := string_to_array(v_applied_release, '.')::numeric[];
        ELSE
            RAISE NOTICE '[%] %', lpad(v_step::text, 3, '0'), v_description;
            IF v_step = 3 THEN
                -- Передаём проверенную роль без изменения параметров сеанса
                -- и общей сигнатуры миграций.
                CREATE TEMP TABLE etl_install_roles ON COMMIT DROP AS SELECT p_runner AS runner_role;
            END IF;
            EXECUTE format('SELECT pg_temp.%I()', v_name);
            IF v_step = 3 THEN
                DROP TABLE pg_temp.etl_install_roles;
            END IF;
            INSERT INTO etl.schema_migrations (revision, description, release_version, checksum)
            VALUES (v_step, v_description, v_target_release, v_checksum);
        END IF;
        EXECUTE format('DROP FUNCTION pg_temp.%I()', v_name);
    END LOOP;

    -- Проверяем в том числе старые установки без номера ревизии.
    WITH expected(rel, columns, pk) AS (VALUES
        ('table_config',
         'id text NOT NULL, direction text NOT NULL DEFAULT ''oracle2pg''::text, source regclass NOT NULL, ' ||
         'target regclass NOT NULL, profile text NOT NULL, key_cols text[], load_mode text NOT NULL, ' ||
         'write_mode text NOT NULL, delete_check_mode text NOT NULL, watermark_col text, ' ||
         'safety_lag interval DEFAULT ' || quote_literal(interval '5 minutes') || '::interval, ' ||
         'load_cols text[], row_hash boolean NOT NULL DEFAULT false, retention_col text, retention_interval interval, ' ||
         'retention_batch integer DEFAULT 10000, enabled boolean NOT NULL DEFAULT true, ' ||
         'retention_mode text NOT NULL DEFAULT ''rolling''::text, delete_check_col text, ' ||
         'delete_check_interval interval, delete_check_period_mode text NOT NULL DEFAULT ''rolling''::text', 'id'),
        ('oracle_policy', 'singleton boolean NOT NULL DEFAULT true, project_mode boolean NOT NULL, ' ||
         'read_servers text[] NOT NULL, write_servers text[] NOT NULL, filter_schemas text[] NOT NULL', 'singleton'),
        ('oracle_bindings', 'id text NOT NULL, target oid NOT NULL, server_name text NOT NULL, ' ||
         'remote_schema text NOT NULL, remote_table text NOT NULL', 'id'),
        ('table_state', 'id text NOT NULL, last_watermark timestamp without time zone, last_load_id bigint, ' ||
         'last_run_id bigint, updated_at timestamp with time zone NOT NULL DEFAULT now()', 'id'),
        ('row_state', 'id text NOT NULL, row_hash text NOT NULL, first_seen_load bigint, last_seen_load bigint', 'id, row_hash'),
        ('run_log', 'run_id bigint NOT NULL, id text, profile text, direction text, started_at timestamp with time zone, ' ||
         'finished_at timestamp with time zone, inserted bigint, updated bigint, deleted bigint, ' ||
         'new_versions bigint, status text, error text, steps jsonb', 'run_id'),
        ('load_activity', 'singleton boolean NOT NULL', 'singleton'),
        ('core_version', 'singleton boolean NOT NULL DEFAULT true, release_version text NOT NULL, ' ||
         'schema_revision integer NOT NULL, installed_at timestamp with time zone NOT NULL DEFAULT clock_timestamp(), ' ||
         'role_mode text NOT NULL, owner_role text NOT NULL, runner_role text NOT NULL', 'singleton'),
        ('schema_migrations', 'revision integer NOT NULL, description text NOT NULL, release_version text NOT NULL, ' ||
         'checksum text NOT NULL, applied_at timestamp with time zone NOT NULL DEFAULT clock_timestamp()', 'revision')
    )
    SELECT e.rel INTO v_bad_table
    FROM expected e LEFT JOIN pg_class c ON c.relnamespace = 'etl'::regnamespace AND c.relname = e.rel
    WHERE c.oid IS NULL OR c.relkind <> 'r' OR c.relowner <> v_schema_owner
       OR (SELECT string_agg(a.attname || ' ' || format_type(a.atttypid, a.atttypmod) ||
                             CASE WHEN a.attnotnull THEN ' NOT NULL' ELSE '' END ||
                             coalesce(' DEFAULT ' || pg_get_expr(d.adbin, d.adrelid), ''), ', ' ORDER BY a.attnum)
           FROM pg_attribute a LEFT JOIN pg_attrdef d ON (d.adrelid,d.adnum) = (a.attrelid,a.attnum)
           WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped)
          IS DISTINCT FROM e.columns
       OR NOT EXISTS (SELECT FROM pg_constraint k WHERE k.conrelid = c.oid AND k.contype = 'p'
                      AND pg_get_constraintdef(k.oid) = 'PRIMARY KEY (' || e.pk || ')')
    LIMIT 1;
    IF v_bad_table IS NOT NULL THEN
        RAISE EXCEPTION 'Несовместимая структура etl.%', v_bad_table;
    END IF;
    IF EXISTS (SELECT FROM ONLY etl.load_activity) THEN
        RAISE EXCEPTION 'Служебная таблица etl.load_activity должна быть пустой';
    END IF;
    IF NOT EXISTS (SELECT FROM pg_constraint WHERE conrelid = 'etl.oracle_bindings'::regclass
                   AND contype = 'f' AND confrelid = 'etl.table_config'::regclass
                   AND conkey = ARRAY[1]::smallint[] AND confkey = ARRAY[1]::smallint[]
                   AND confdeltype = 'c' AND convalidated)
       OR NOT EXISTS (SELECT FROM pg_attribute WHERE attrelid = 'etl.run_log'::regclass
                      AND attname = 'run_id' AND attidentity = 'a')
       -- Имена CHECK могут отличаться. Нужны ровно эти проверенные условия.
       OR EXISTS (
           WITH expected(rel, expr) AS (VALUES
               ('etl.oracle_policy'::regclass, 'singleton'),
               ('etl.core_version'::regclass, 'singleton'),
               ('etl.core_version'::regclass, '(release_version ~ ''^(0|[1-9][0-9]*)([.](0|[1-9][0-9]*)){2}$''::text)'),
               ('etl.core_version'::regclass, '(schema_revision > 0)'),
               ('etl.core_version'::regclass, '(((role_mode = ''split''::text) AND (owner_role <> runner_role)) OR ' ||
                                               '((role_mode = ''single''::text) AND (owner_role = runner_role)))'),
               ('etl.schema_migrations'::regclass, '(revision > 0)'),
               ('etl.schema_migrations'::regclass, '(checksum ~ ''^[0-9a-f]{64}$''::text)')
           ), actual AS (
               SELECT conrelid AS rel, pg_get_expr(conbin, conrelid) AS expr,
                      count(*) AS n, bool_and(convalidated AND NOT connoinherit) AS valid
               FROM pg_constraint WHERE contype = 'c' AND conrelid IN (SELECT rel FROM expected)
               GROUP BY 1, 2
           )
           SELECT FROM expected e FULL JOIN actual a USING (rel, expr)
           WHERE e.rel IS NULL OR a.n IS DISTINCT FROM 1 OR NOT a.valid
       ) THEN
        RAISE EXCEPTION 'Несовместимые ограничения таблиц ядра ETL';
    END IF;

    IF v_change THEN
        CALL pg_temp.etl_transfer(v_schema_owner, v_previous_runner);
    END IF;

    -- Установщик и все четыре файла psql выполняются в одной транзакции.
    -- Ошибка в следующих разделах откатывает также версию и историю.
    -- При передаче меняем имена ролей только после проверки прав в 04.
    INSERT INTO etl.core_version AS c (release_version, schema_revision, role_mode, owner_role, runner_role)
    VALUES (v_target_release, v_target_revision, v_mode, current_user, p_runner)
    ON CONFLICT (singleton) DO UPDATE SET release_version = excluded.release_version,
        schema_revision = excluded.schema_revision, installed_at = excluded.installed_at
    WHERE (c.release_version, c.schema_revision) IS DISTINCT FROM
          (excluded.release_version, excluded.schema_revision);
END;
$migrate$;

CALL pg_temp.etl_migrate(:'etl_runner'::text, :'allow_role_change'::boolean);
\set allow_role_change false
DROP PROCEDURE pg_temp.etl_migrate(text, boolean);
DROP PROCEDURE pg_temp.etl_transfer(oid, text);
DROP PROCEDURE pg_temp.etl_check_target_access(oid);
