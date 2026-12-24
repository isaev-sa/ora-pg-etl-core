-- Установка и обновление ядра ETL в одной БД PostgreSQL 17.5.
-- В локальной копии заполните параметры ниже и выполните весь файл одним запросом.
-- Исходники для разработки — 01…04 и migrations/. Пересборка — python tools/build_install_sql.py
DO $etl_install$
DECLARE
    -- В single задайте true и дважды точное имя текущего логина.
    -- Прежние выпуски сначала обновите в split с исходными ролями.
    v_single_user_mode boolean := false;
    v_etl_owner pg_catalog.text := 'etl_owner';
    v_etl_runner pg_catalog.text := 'etl_runner';
    -- Только для отдельного перехода после резервного копирования и сверки.
    -- После попытки верните false в своей копии.
    v_allow_role_change boolean := false;
    -- Замените все три NULL на JSON-массивы. Пустой массив '[]' отключает категорию.
    v_read_servers pg_catalog.jsonb := NULL;    -- например '["crm_read","billing_read"]'
    v_write_servers pg_catalog.jsonb := NULL;   -- например '["crm_write"]'
    v_filter_schemas pg_catalog.jsonb := NULL;  -- например '["filter_crm"]'
    -- Разрешайте замену действующих списков только после сверки с политикой Airflow.
    v_allow_policy_change boolean := false;

    -- Конец параметров. Не оставляем клиенту роль владельца и изменённый путь поиска.
    v_original_role pg_catalog.text := pg_catalog.current_setting('role');
    v_original_path pg_catalog.text := pg_catalog.current_setting('search_path');
    v_original_quote pg_catalog.text := pg_catalog.current_setting('quote_all_identifiers');
BEGIN
    SET LOCAL quote_all_identifiers = off;
    SET LOCAL search_path = pg_catalog, pg_temp;
    IF v_read_servers IS NULL OR v_write_servers IS NULL OR v_filter_schemas IS NULL THEN
        RAISE EXCEPTION 'Заполните v_read_servers, v_write_servers и v_filter_schemas в начале файла';
    END IF;
    RAISE NOTICE 'Установка ETL в БД %, владелец %, исполнитель %',
        current_database(), v_etl_owner, v_etl_runner;

-- 01_schema.sql SHA-256 70d0cd5f93bda2effd4be47afad21d4f85f975a3e813bdc3c26f809ef5aa2b4c
    RAISE NOTICE '01_schema.sql';

-- Блокировка охватывает и первую установку, когда таблиц для LOCK ещё нет.
-- Одноаргументный ключ отделён от двухаргументных блокировок загрузки.
DO $install_lock$
BEGIN
    IF NOT pg_catalog.pg_try_advisory_xact_lock(4543564::bigint) THEN
        RAISE EXCEPTION 'В БД % уже выполняется установка ядра ETL', pg_catalog.current_database();
    END IF;
END;
$install_lock$;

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

CREATE FUNCTION pg_temp.etl_migration_001() RETURNS void LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp AS $migration$
-- Базовая схема ядра и переход с Р10 и Р11
BEGIN
    -- В заполненной БД сохраняем таблицы, их OID, права и последовательность.
    IF to_regclass('etl.table_config') IS NOT NULL THEN
        IF EXISTS (
            SELECT FROM pg_constraint
            WHERE conrelid = 'etl.oracle_policy'::regclass AND conname = 'distinct_fdw_servers'
              AND (contype <> 'c' OR pg_get_expr(conbin, conrelid) IS DISTINCT FROM
                   '(NOT (read_servers && write_servers))')
        ) THEN
            RAISE EXCEPTION 'Неизвестное ограничение distinct_fdw_servers';
        END IF;
        ALTER TABLE etl.oracle_policy DROP CONSTRAINT IF EXISTS distinct_fdw_servers;
        RETURN;
    END IF;

    CREATE TABLE etl.table_config (
      id text PRIMARY KEY,
      direction text NOT NULL DEFAULT 'oracle2pg',    -- oracle2pg | pg2oracle
      source regclass NOT NULL,                       -- oracle2pg: view/foreign table; pg2oracle: локальная таблица PG
      target regclass NOT NULL,                       -- oracle2pg: локальная таблица PG; pg2oracle: foreign table
      profile text NOT NULL,                          -- State-incremental | State-full | History-diff | History-generation | Event-append | State-replace
      key_cols text[],                                -- обязательно для upsert
      load_mode text NOT NULL,                        -- incremental | full
      write_mode text NOT NULL,                       -- upsert | diff_append | generation | append_only | replace
      delete_check_mode text NOT NULL,                -- by_hash | generation | none
      watermark_col text,
      safety_lag interval DEFAULT '5 minutes',
      load_cols text[],                               -- NULL = пересечение колонок source/target минус служебные
      row_hash boolean NOT NULL DEFAULT false,
      retention_col text,
      retention_interval interval,
      retention_batch int DEFAULT 10000,
      enabled boolean NOT NULL DEFAULT true,
      retention_mode text NOT NULL DEFAULT 'rolling'
    );

    -- Списки имён задаёт установщик. В момент установки серверов может ещё не быть.
    CREATE TABLE etl.oracle_policy (
      singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
      project_mode boolean NOT NULL, -- Служебное поле прежних установок. На проверку маршрутов не влияет.
      read_servers text[] NOT NULL,
      write_servers text[] NOT NULL,
      filter_schemas text[] NOT NULL
    );

    -- Привязка принадлежит конкретному потоку. OID таблицы не меняется при
    -- ALTER FOREIGN TABLE ... OPTIONS, поэтому отдельно сохраняем назначение.
    CREATE TABLE etl.oracle_bindings (
      id text PRIMARY KEY REFERENCES etl.table_config(id) ON DELETE CASCADE,
      target oid NOT NULL,
      server_name text NOT NULL,
      remote_schema text NOT NULL,
      remote_table text NOT NULL
    );

    CREATE TABLE etl.table_state (
      id text PRIMARY KEY,
      last_watermark timestamp,
      last_load_id bigint,
      last_run_id bigint,
      updated_at timestamptz NOT NULL DEFAULT now()
    );

    CREATE TABLE etl.row_state (                      -- только History-diff
      id text NOT NULL,
      row_hash text NOT NULL,
      first_seen_load bigint,
      last_seen_load bigint,
      PRIMARY KEY (id, row_hash)
    );

    CREATE TABLE etl.run_log (
      run_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
      id text,
      profile text,
      direction text,
      started_at timestamptz,
      finished_at timestamptz,
      inserted bigint,
      updated bigint,
      deleted bigint,
      new_versions bigint,
      status text,                                    -- running | ok | error | unknown
      error text
    );

    -- NULL в результате загрузки сохраняет прежнее значение соответствующего поля состояния.
    CREATE TYPE etl.load_result AS (
        inserted bigint, updated bigint, deleted bigint, new_versions bigint,
        watermark_candidate timestamp, load_id_candidate bigint
    );
END;
$migration$;

CREATE FUNCTION pg_temp.etl_migration_002() RETURNS void LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp AS $migration$
-- Период сверки исчезнувших ключей State-профилей
BEGIN
    ALTER TABLE etl.table_config
        ADD COLUMN IF NOT EXISTS delete_check_col text DEFAULT NULL,
        ADD COLUMN IF NOT EXISTS delete_check_interval interval DEFAULT NULL,
        ADD COLUMN IF NOT EXISTS delete_check_period_mode text NOT NULL DEFAULT 'rolling';
END;
$migration$;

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

CREATE FUNCTION pg_temp.etl_migration_004() RETURNS void LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp AS $migration$
-- История шагов успешных загрузок и отдельный объект для наблюдения за вызовом
BEGIN
    -- У старых попыток нет измерений. Не переписываем журнал и не меняем run_id.
    ALTER TABLE etl.run_log ADD COLUMN steps jsonb;

    -- Для наблюдения нужен только OID объекта блокировки. Строки здесь не храним.
    CREATE TABLE etl.load_activity (singleton boolean PRIMARY KEY);
END;
$migration$;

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

CALL pg_temp.etl_migrate(v_etl_runner, v_allow_role_change);
    v_allow_role_change := false;

DROP PROCEDURE pg_temp.etl_migrate(text, boolean);

DROP PROCEDURE pg_temp.etl_transfer(oid, text);

DROP PROCEDURE pg_temp.etl_check_target_access(oid);

-- 02_load_oracle2pg.sql SHA-256 45a137218b244bec383db530e211febc00f735e30313bfaf9b7a758675cf0548
    RAISE NOTICE '02_load_oracle2pg.sql';

-- Не приводим к name до проверки длины: усечение расширило бы список доверия.
CREATE OR REPLACE FUNCTION etl.fdw_names(p_names jsonb)
RETURNS text[] LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_names text[];
BEGIN
    IF jsonb_typeof(p_names) IS DISTINCT FROM 'array' OR EXISTS (
        SELECT FROM jsonb_array_elements(p_names) WHERE jsonb_typeof(value) <> 'string'
    ) THEN
        RAISE EXCEPTION 'Для oracle_fdw требуется JSON-массив строк';
    END IF;
    v_names := ARRAY(SELECT jsonb_array_elements_text(p_names));
    IF EXISTS (
        SELECT FROM unnest(v_names) AS u(item) GROUP BY item
        HAVING count(*) > 1 OR item !~ '[^[:space:]]'
            OR octet_length(item) > current_setting('max_identifier_length')::int
    ) THEN
        RAISE EXCEPTION 'Пустое, повторное или слишком длинное имя для oracle_fdw';
    END IF;
    RETURN v_names;
END;
$$;

-- Проверка и замена списков выполняются под одной блокировкой.
LOCK TABLE etl.oracle_policy IN SHARE ROW EXCLUSIVE MODE;
IF v_allow_policy_change IS NOT TRUE AND EXISTS (
    SELECT FROM etl.oracle_policy
    WHERE (read_servers, write_servers, filter_schemas) IS DISTINCT FROM
          (etl.fdw_names(v_read_servers), etl.fdw_names(v_write_servers),
           etl.fdw_names(v_filter_schemas))
) THEN
    RAISE EXCEPTION 'Списки FDW отличаются от действующих'
        USING HINT = 'Сверьте все три списка. Для намеренной замены задайте v_allow_policy_change = true.';
END IF;
INSERT INTO etl.oracle_policy AS p (project_mode, read_servers, write_servers, filter_schemas)
    VALUES (true, etl.fdw_names(v_read_servers), etl.fdw_names(v_write_servers),
            etl.fdw_names(v_filter_schemas))
    ON CONFLICT (singleton) DO UPDATE SET project_mode = true,
        read_servers = excluded.read_servers, write_servers = excluded.write_servers,
        filter_schemas = excluded.filter_schemas
    WHERE (p.project_mode, p.read_servers, p.write_servers, p.filter_schemas)
        IS DISTINCT FROM (true, excluded.read_servers, excluded.write_servers, excluded.filter_schemas);

-- У обычной view доступ к таблице и mapping нужны владельцу view, даже
-- когда у владельца ядра нет прямого доступа к той же foreign table.
CREATE OR REPLACE FUNCTION etl.oracle_access(p_table oid, p_server oid, p_role oid, p_column int)
RETURNS boolean LANGUAGE sql STABLE STRICT SET search_path = pg_catalog, pg_temp AS $$
    SELECT has_server_privilege(p_role, p_server, 'USAGE')
       AND EXISTS (SELECT FROM pg_user_mappings WHERE srvid = p_server AND umuser = p_role)
       AND CASE WHEN p_column = 0 THEN has_any_column_privilege(p_role, p_table, 'SELECT')
                ELSE has_column_privilege(p_role, p_table, p_column::smallint, 'SELECT') END;
$$;

CREATE OR REPLACE VIEW etl.oracle_sources AS
WITH sources AS (
    SELECT f.ftrelid AS oid, f.ftserver
    FROM pg_foreign_table f
    JOIN pg_foreign_server s ON s.oid = f.ftserver
    JOIN pg_foreign_data_wrapper w ON w.oid = s.srvfdw
    JOIN etl.oracle_policy p ON s.srvname::text = ANY (p.read_servers)
    WHERE w.fdwname = 'oracle_fdw'
      -- Внешняя политика привязывает сервер к одной системе и PDB.
      AND NOT EXISTS (SELECT FROM pg_options_to_table(f.ftoptions)
                      WHERE option_name = 'dblink')
      AND NOT EXISTS (SELECT FROM pg_inherits WHERE inhparent = f.ftrelid)
), filters AS (
    SELECT c.oid, CASE WHEN coalesce((
        SELECT option_value::boolean FROM pg_options_to_table(c.reloptions)
        WHERE option_name = 'security_invoker'
    ), false) THEN (SELECT oid FROM pg_roles WHERE rolname = current_user) ELSE c.relowner END AS who
    FROM pg_class c
    JOIN pg_namespace n ON n.oid = c.relnamespace
    JOIN etl.oracle_policy p ON n.nspname::text = ANY (p.filter_schemas)
    WHERE c.relkind = 'v' AND has_table_privilege(c.oid, 'SELECT')
)
SELECT oid FROM sources
WHERE etl.oracle_access(oid, ftserver, (SELECT oid FROM pg_roles WHERE rolname = current_user), 0)
UNION ALL
SELECT v.oid
FROM filters v
JOIN pg_rewrite r ON r.ev_class = v.oid AND r.rulename = '_RETURN'
JOIN pg_depend d ON d.classid = 'pg_rewrite'::regclass AND d.objid = r.oid
                AND d.refclassid = 'pg_class'::regclass AND d.refobjid <> v.oid
LEFT JOIN sources s ON s.oid = d.refobjid
-- Один объект Oracle. Примесь локальных таблиц и вложенные view запрещены.
GROUP BY v.oid HAVING count(DISTINCT d.refobjid) = 1
    AND bool_and(etl.oracle_access(s.oid, s.ftserver, v.who, d.refobjsubid) IS TRUE);

-- При сверке проекта старые версии заменяемых соседей не участвуют.
-- Совместимость новых версий проверяет утилита на всём наборе.
-- CONSTRAINT передаёт клиенту постоянный код без разбора текста исключения.
CREATE OR REPLACE FUNCTION etl.validate_relations(p_config etl.table_config, p_replaced text[])
RETURNS void LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_issue text;
BEGIN
    IF p_config.direction = 'oracle2pg' THEN
        -- Допуск по-прежнему определяет oracle_sources. Только при отказе
        -- уточняем причину по локальным каталогам в том же снимке PostgreSQL.
        SELECT CASE
            WHEN NOT EXISTS (SELECT FROM pg_class WHERE oid = p_config.target AND relkind = 'r')
                THEN 'etl_target_kind'
            WHEN NOT EXISTS (SELECT FROM etl.oracle_sources WHERE oid = p_config.source)
                THEN coalesce((
                    WITH src AS (
                        SELECT c.oid, c.relkind, n.nspname,
                               CASE WHEN c.relkind = 'v' AND NOT coalesce((
                                   SELECT option_value::boolean FROM pg_options_to_table(c.reloptions)
                                   WHERE option_name = 'security_invoker'
                               ), false) THEN c.relowner
                               ELSE (SELECT oid FROM pg_roles WHERE rolname = current_user) END AS who
                        FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                        WHERE c.oid = p_config.source
                    ), deps AS (
                        SELECT oid AS rel, 0 AS col FROM src WHERE relkind = 'f'
                        UNION ALL
                        SELECT d.refobjid, d.refobjsubid FROM src c
                        JOIN pg_rewrite r ON r.ev_class = c.oid AND r.rulename = '_RETURN'
                        JOIN pg_depend d ON d.classid = 'pg_rewrite'::regclass AND d.objid = r.oid
                            AND d.refclassid = 'pg_class'::regclass AND d.refobjid <> c.oid
                        WHERE c.relkind = 'v'
                    )
                    SELECT CASE
                        WHEN c.relkind NOT IN ('v', 'f') THEN 'etl_source_kind'
                        WHEN c.relkind = 'v' AND NOT c.nspname::text = ANY(p.filter_schemas) THEN 'etl_view_schema'
                        WHEN c.relkind = 'v' AND NOT has_table_privilege(c.oid, 'SELECT') THEN 'etl_view_select'
                        WHEN c.relkind = 'v' AND (f.ftrelid IS NULL OR (SELECT count(DISTINCT rel) FROM deps) <> 1)
                            THEN 'etl_view_dependencies'
                        WHEN w.fdwname <> 'oracle_fdw' THEN 'etl_fdw_kind'
                        WHEN NOT s.srvname::text = ANY(p.read_servers) THEN 'etl_fdw_server'
                        WHEN EXISTS (SELECT FROM pg_options_to_table(f.ftoptions) WHERE option_name = 'dblink')
                            THEN 'etl_fdw_dblink'
                        WHEN EXISTS (SELECT FROM pg_inherits WHERE inhparent = f.ftrelid) THEN 'etl_source_inheritance'
                        WHEN NOT has_server_privilege(c.who, s.oid, 'USAGE') THEN 'etl_fdw_usage'
                        WHEN NOT EXISTS (SELECT FROM pg_user_mappings WHERE srvid = s.oid AND umuser = c.who)
                            THEN 'etl_fdw_mapping'
                        WHEN EXISTS (SELECT FROM deps WHERE NOT CASE WHEN col = 0
                                THEN has_any_column_privilege(c.who, rel, 'SELECT')
                                ELSE has_column_privilege(c.who, rel, col::smallint, 'SELECT') END)
                            THEN 'etl_fdw_select'
                    END
                    FROM src c CROSS JOIN etl.oracle_policy p
                    LEFT JOIN pg_foreign_table f ON f.ftrelid = (SELECT min(rel) FROM deps)
                    LEFT JOIN pg_foreign_server s ON s.oid = f.ftserver
                    LEFT JOIN pg_foreign_data_wrapper w ON w.oid = s.srvfdw
                ), 'etl_fdw_route')
        END INTO v_issue;
        IF v_issue IS NOT NULL THEN
            RAISE EXCEPTION 'Поток %: ожидаются источник oracle_fdw (SELECT, USAGE, mapping) и локальный приёмник',
                p_config.id USING CONSTRAINT = v_issue;
        END IF;
    ELSE
        PERFORM etl.validate_pg2oracle(p_config);
    END IF;
    IF EXISTS (SELECT FROM pg_inherits WHERE inhparent = p_config.target) THEN
        RAISE EXCEPTION 'Поток %: приёмник с наследованием не поддерживается', p_config.id
            USING CONSTRAINT = 'etl_target_inheritance';
    END IF;
    -- Иначе чужие ключи выглядели бы как удаления в текущем потоке.
    -- Для Oracle учитываем и подтверждённые привязки других foreign table.
    IF EXISTS (
        SELECT FROM etl.table_config c
         WHERE c.id <> p_config.id AND c.id <> ALL(p_replaced)
           AND (c.delete_check_mode IN ('by_key_full', 'by_key_period')
                OR p_config.delete_check_mode IN ('by_key_full', 'by_key_period'))
           AND (c.target = p_config.target OR (p_config.direction = 'pg2oracle' AND EXISTS (
               SELECT FROM etl.oracle_routes r
               JOIN etl.oracle_bindings b USING (server_name, remote_schema, remote_table)
               WHERE r.oid = p_config.target AND b.id = c.id AND b.target = c.target)))
    ) THEN
        RAISE EXCEPTION 'Поток %: сверка удалений требует отдельного приёмника %',
            p_config.id, p_config.target USING CONSTRAINT = 'etl_delete_shared';
    END IF;
    -- Номера поколений локальны для потока. Даже отключённый поток
    -- резервирует свой приёмник, иначе max(load_id) смешает разные истории.
    IF EXISTS (
        SELECT FROM etl.table_config c
         WHERE c.target = p_config.target AND c.id <> p_config.id AND c.id <> ALL(p_replaced)
           AND (c.profile = 'History-generation' OR p_config.profile = 'History-generation')
    ) THEN
        RAISE EXCEPTION 'Поток %: History-generation требует отдельный приёмник %',
            p_config.id, p_config.target USING CONSTRAINT = 'etl_history_shared';
    END IF;
END;
$$;

-- При загрузке действуют все зарегистрированные соседи.
CREATE OR REPLACE FUNCTION etl.validate_relations(p_config etl.table_config)
RETURNS void LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    PERFORM etl.validate_relations(p_config, ARRAY[]::text[]);
    -- Предварительная сверка YAML возможна до регистрации. В самой загрузке
    -- сверяем маршрут до и после блокировок и после чтения источника.
    IF p_config.direction = 'pg2oracle' AND NOT EXISTS (
        SELECT FROM etl.oracle_bindings b
        JOIN etl.oracle_routes r ON r.oid = b.target AND r.server_name = b.server_name
            AND r.remote_schema = b.remote_schema AND r.remote_table = b.remote_table
        WHERE b.id = p_config.id AND b.target = p_config.target
    ) THEN
        RAISE EXCEPTION 'Поток %: назначение oracle_fdw не подтверждено или изменилось', p_config.id;
    END IF;
END;
$$;

-- Advisory lock сериализует потоки, но сам по себе не мешает DDL.
CREATE OR REPLACE FUNCTION etl.lock_relation(p_relation regclass, p_target boolean)
RETURNS void LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_name text;
    v_kind "char";
BEGIN
    SELECT format('%I.%I', n.nspname, c.relname), c.relkind INTO STRICT v_name, v_kind
    FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.oid = p_relation;

    IF v_kind = 'f' THEN
        -- LOCK TABLE недоступен для foreign table. Планирование без выполнения
        -- удерживает AccessShareLock на локальном определении до конца транзакции.
        EXECUTE format('EXPLAIN SELECT FROM ONLY %s', v_name);
    ELSIF p_target THEN
        -- Блокируем также присоединение потомка, сохраняя обычное чтение.
        EXECUTE format('LOCK TABLE ONLY %s IN SHARE ROW EXCLUSIVE MODE', v_name);
    ELSE
        EXECUTE format('LOCK TABLE %s IN ACCESS SHARE MODE', v_name);
    END IF;
    IF to_regclass(v_name) IS DISTINCT FROM p_relation THEN
        RAISE EXCEPTION 'Объект % изменился при блокировке (OID %)', v_name, p_relation::oid;
    END IF;
END;
$$;

-- Пересечение нужно и для проверки ключей, и для решения, добавлять ли
-- техническую метку в снимок. Не разбираем экранированный список SQL обратно.
CREATE OR REPLACE FUNCTION etl.projected_attributes(p_config etl.table_config)
RETURNS TABLE (attnum smallint, attname text)
LANGUAGE sql SET search_path = pg_catalog, pg_temp AS $$
    SELECT t.attnum, t.attname::text
      FROM pg_attribute t
      JOIN pg_attribute s ON s.attrelid = p_config.source AND s.attname = t.attname
     WHERE t.attrelid = p_config.target
       AND t.attnum > 0 AND NOT t.attisdropped AND s.attnum > 0 AND NOT s.attisdropped
       AND CASE WHEN p_config.load_cols IS NULL
                THEN t.attname NOT IN ('load_id', 'loaded_at', 'row_hash')
                ELSE t.attname::text = ANY(p_config.load_cols) END;
$$;

-- Для служебных полей ядро само подставляет значения при INSERT.
CREATE OR REPLACE FUNCTION etl.validate_history_target(p_config etl.table_config)
RETURNS void LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_column record;
BEGIN
    IF p_config.load_cols && ARRAY['load_id', 'loaded_at', 'row_hash'] THEN
        RAISE EXCEPTION 'Поток %: служебные поля истории недопустимы в load_cols (%)',
            p_config.id, p_config.load_cols USING CONSTRAINT = 'etl_history_reserved';
    END IF;
    -- При row_security=off в etl.load активная политика запретит INSERT
    -- даже при наличии всех привилегий на колонки.
    IF row_security_active(p_config.target) THEN
        RAISE EXCEPTION 'Поток %: к приёмнику % применяется RLS', p_config.id, p_config.target
            USING CONSTRAINT = 'etl_target_rls';
    END IF;

    SELECT required.col, required.typ, format_type(a.atttypid, a.atttypmod) AS actual,
           a.attgenerated, a.attidentity, has_column_privilege(a.attrelid, a.attnum, 'INSERT') AS writable
      INTO v_column
      FROM (VALUES ('load_id', 'bigint'::regtype), ('loaded_at', 'timestamptz'::regtype),
                   ('row_hash', 'text'::regtype)) AS required(col, typ)
      LEFT JOIN pg_attribute a ON a.attrelid = p_config.target AND a.attnum > 0
          AND NOT a.attisdropped AND a.attname = required.col
     WHERE (required.col <> 'row_hash' OR p_config.profile = 'History-diff')
       AND (pg_basetype(a.atttypid) IS DISTINCT FROM required.typ OR a.attgenerated <> ''
            OR a.attidentity = 'a' OR NOT has_column_privilege(a.attrelid, a.attnum, 'INSERT'));
    IF FOUND THEN
        RAISE EXCEPTION 'Поток %: в % требуется доступная для записи колонка % типа %, получено % (INSERT %, generated %, identity %)',
            p_config.id, p_config.target, v_column.col, v_column.typ,
            coalesce(v_column.actual, 'нет колонки'), v_column.writable,
            v_column.attgenerated, v_column.attidentity USING CONSTRAINT = 'etl_history_column';
    END IF;
END;
$$;

-- До допуска проверяем все части ключа на параметризованном плане.
-- При загрузке проверяем отдельно каждую порцию фактических литералов.
CREATE OR REPLACE FUNCTION etl.check_oracle_key_plan(p_query text, p_parameters int)
RETURNS void LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_plan jsonb;
    v_remote text;
BEGIN
    EXECUTE format('EXPLAIN (%sFORMAT JSON) %s',
                   CASE WHEN p_parameters IS NULL THEN '' ELSE 'GENERIC_PLAN, ' END, p_query)
        INTO v_plan;
    v_plan := v_plan->0->'Plan';
    v_remote := coalesce(v_plan->>'Oracle query', '');
    IF v_plan->>'Node Type' IS DISTINCT FROM 'Foreign Scan' OR v_plan ? 'Filter'
       OR v_remote NOT LIKE '% WHERE %'
       OR (p_parameters IS NOT NULL AND regexp_count(v_remote, ':p[0-9]+') < p_parameters) THEN
        RAISE EXCEPTION 'Не подтверждена передача условий сверки ключей в Oracle'
            USING CONSTRAINT = 'etl_delete_plan';
    END IF;
END;
$$;

-- Проверяется при регистрации и повторно под блокировками перед чтением.
-- Отсутствие прав или неприменимый период не должны означать полную сверку.
CREATE OR REPLACE FUNCTION etl.validate_delete_check(p_config etl.table_config)
RETURNS void LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_query text;
    v_issue text;
BEGIN
    IF p_config.delete_check_mode = 'by_key_period' THEN
        IF p_config.delete_check_period_mode NOT IN ('rolling', 'calendar_month') THEN
            v_issue := 'etl_delete_period_mode';
        ELSIF NOT EXISTS (
            SELECT FROM etl.projected_attributes(p_config) a
            JOIN pg_attribute t ON t.attrelid = p_config.target AND t.attnum = a.attnum
            WHERE a.attname = p_config.delete_check_col
              AND t.atttypid IN ('date'::regtype, 'timestamp'::regtype, 'timestamptz'::regtype)
        ) THEN
            v_issue := 'etl_delete_col';
        END IF;
        IF v_issue IS NOT NULL THEN
            RAISE EXCEPTION 'Поток %: неверный режим периода или колонка delete_check_col', p_config.id
                USING CONSTRAINT = v_issue;
        END IF;
        BEGIN
            PERFORM etl.retention_bound(p_config.delete_check_period_mode, p_config.delete_check_interval,
                                        statement_timestamp());
        EXCEPTION WHEN raise_exception THEN
            -- Один SQLSTATE P0001 не подтверждает ошибку параметров периода.
            GET STACKED DIAGNOSTICS v_issue = CONSTRAINT_NAME;
            IF v_issue IS NULL OR v_issue NOT IN ('etl_retention_mode', 'etl_retention_interval', 'etl_retention_calendar') THEN
                RAISE;
            END IF;
            RAISE EXCEPTION 'Поток %: требуется положительный delete_check_interval для %',
                p_config.id, p_config.delete_check_period_mode
                USING ERRCODE = SQLSTATE, CONSTRAINT = CASE WHEN v_issue = 'etl_retention_mode'
                    THEN 'etl_delete_period_mode' ELSE 'etl_delete_interval' END;
        END;
    ELSIF p_config.delete_check_col IS NOT NULL OR p_config.delete_check_interval IS NOT NULL
          OR p_config.delete_check_period_mode <> 'rolling' THEN
        RAISE EXCEPTION 'Поток %: период сверки допустим только для by_key_period', p_config.id
            USING CONSTRAINT = 'etl_delete_period';
    END IF;
    IF p_config.delete_check_mode NOT IN ('by_key_full', 'by_key_period') THEN
        RETURN;
    END IF;
    v_issue := CASE
        WHEN p_config.profile NOT IN ('State-full', 'State-incremental') OR p_config.write_mode <> 'upsert'
            THEN 'etl_delete_profile'
        WHEN NOT has_table_privilege(p_config.target, 'DELETE') THEN 'etl_delete_privilege'
        WHEN row_security_active(p_config.target) THEN 'etl_target_rls'
        WHEN row_security_active(p_config.source) THEN 'etl_source_rls'
    END;
    IF v_issue IS NOT NULL THEN
        RAISE EXCEPTION 'Поток %: сверка требует State-upsert и DELETE без RLS', p_config.id
            USING CONSTRAINT = v_issue;
    END IF;
    -- EXCEPT приводит ключи к общему типу. При переходе от точного числа
    -- к real или float8 разные ключи могут совпасть. В обратном запросе к
    -- Oracle округлённый литерал уже не найдёт исходное значение NUMBER.
    IF EXISTS (
        SELECT FROM pg_attribute s JOIN pg_attribute t ON t.attname = s.attname
        WHERE s.attrelid = p_config.source AND t.attrelid = p_config.target
          AND s.attname::text = ANY(p_config.key_cols)
          AND (pg_basetype(s.atttypid) IN ('real'::regtype, 'double precision'::regtype)
               OR pg_basetype(t.atttypid) IN ('real'::regtype, 'double precision'::regtype))
          AND (pg_basetype(s.atttypid) <> pg_basetype(t.atttypid)
               OR (p_config.direction = 'oracle2pg' AND p_config.load_mode = 'incremental'
                   AND p_config.delete_check_mode = 'by_key_period'))
    ) THEN
        RAISE EXCEPTION 'Поток %: сверка не допускает потери точности ключа real или double precision', p_config.id
            USING CONSTRAINT = 'etl_delete_precision';
    END IF;
    -- Триггер или каскад может удалить строки вне выбранного периода.
    IF EXISTS (SELECT FROM pg_trigger WHERE tgrelid = p_config.target AND NOT tgisinternal
               AND tgenabled <> 'D' AND tgtype & 8 <> 0)
       OR EXISTS (SELECT FROM pg_rewrite WHERE ev_class = p_config.target AND ev_enabled <> 'D'
                  AND ev_type = '4')
       OR EXISTS (SELECT FROM pg_constraint WHERE contype = 'f' AND confrelid = p_config.target
                  AND confdeltype IN ('c', 'n', 'd')) THEN
        RAISE EXCEPTION 'Поток %: триггер, правило или каскад DELETE на приёмнике', p_config.id
            USING CONSTRAINT = 'etl_delete_trigger';
    END IF;
    -- Дельта и проверки ключей должны видеть один снимок Oracle. При
    -- записи в Oracle он также нужен между отбором ключей и DELETE.
    IF EXISTS (
        SELECT FROM pg_foreign_table f
        JOIN pg_foreign_server s ON s.oid = f.ftserver
        CROSS JOIN LATERAL pg_options_to_table(s.srvoptions) o
        WHERE (f.ftrelid = p_config.target OR (p_config.load_mode = 'incremental' AND
               (f.ftrelid = p_config.source OR f.ftrelid IN (
                   SELECT d.refobjid FROM pg_rewrite r JOIN pg_depend d
                     ON d.classid = 'pg_rewrite'::regclass AND d.objid = r.oid
                    AND d.refclassid = 'pg_class'::regclass
                   WHERE r.ev_class = p_config.source AND r.rulename = '_RETURN'))))
          AND o.option_name = 'isolation_level'
          AND lower(o.option_value COLLATE "C") <> 'serializable'
          AND (f.ftrelid = p_config.target OR lower(o.option_value COLLATE "C") <> 'read_only')
    ) THEN
        RAISE EXCEPTION 'Поток %: для сверки требуется единый снимок oracle_fdw', p_config.id
            USING CONSTRAINT = 'etl_delete_isolation';
    END IF;
    IF p_config.direction = 'oracle2pg' AND p_config.load_mode = 'incremental'
       AND p_config.delete_check_mode = 'by_key_period' THEN
        SELECT format('SELECT %s FROM %s WHERE %s',
                      string_agg(format('%I', k), ', ' ORDER BY n), p_config.source,
                      string_agg(format('%I = $%s', k, n), ' AND ' ORDER BY n))
        INTO v_query FROM unnest(p_config.key_cols) WITH ORDINALITY AS keys(k,n);
        PERFORM etl.check_oracle_key_plan(v_query, cardinality(p_config.key_cols));
    END IF;
END;
$$;

-- Переносимые поля в порядке load_cols, по умолчанию в порядке приёмника.
-- В динамический SQL попадают только имена из каталога, каждое экранировано отдельно.
CREATE OR REPLACE FUNCTION etl.load_columns(p_config etl.table_config)
RETURNS text LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_columns text;
    v_count int;
    v_requested int := cardinality(p_config.load_cols);
    v_has_watermark boolean;
    v_keys smallint[];
    v_usable boolean;
BEGIN
    IF array_ndims(p_config.load_cols) > 1 THEN
        RAISE EXCEPTION 'Поток %: ожидается одномерный load_cols', p_config.id
            USING CONSTRAINT = 'etl_load_cols';
    END IF;
    IF p_config.profile IN ('History-diff', 'History-generation') THEN
        PERFORM etl.validate_history_target(p_config);
    END IF;
    IF p_config.load_mode = 'incremental' THEN
        IF NOT EXISTS (
            SELECT FROM pg_attribute
             WHERE attrelid = p_config.source AND attnum > 0 AND NOT attisdropped
               AND attname::text = p_config.watermark_col
               AND pg_basetype(atttypid) = 'timestamp without time zone'::regtype
        ) THEN
            RAISE EXCEPTION 'Поток %: требуется watermark_col (%) типа timestamp without time zone в источнике %, получено %',
                p_config.id, p_config.watermark_col, p_config.source,
                coalesce((SELECT format_type(atttypid, atttypmod) FROM pg_attribute
                          WHERE attrelid = p_config.source AND attnum > 0 AND NOT attisdropped
                            AND attname::text = p_config.watermark_col), 'нет колонки')
                USING CONSTRAINT = 'etl_watermark_col';
        END IF;
        IF p_config.safety_lag < interval '0' THEN
            RAISE EXCEPTION 'Поток %: отрицательный safety_lag (%)', p_config.id, p_config.safety_lag
                USING CONSTRAINT = 'etl_safety_lag';
        END IF;
    END IF;
    -- Каждое имя встречается в проекции ровно один раз. Номера ключевых
    -- колонок собираем из того же пересечения, до экранирования имён.
    SELECT string_agg(format('%I', t.attname), ', ' ORDER BY
               array_position(p_config.load_cols, t.attname), t.attnum),
           count(*), array_agg(t.attnum) FILTER (WHERE t.attname = ANY(p_config.key_cols)),
           bool_or(t.attname = p_config.watermark_col)
      INTO v_columns, v_count, v_keys, v_has_watermark
      FROM etl.projected_attributes(p_config) t;

    -- Если явный список включает метку, которой нет у цели, читаем её
    -- только в снимок. Повтор имени и любые другие пропуски остаются ошибкой.
    IF p_config.load_mode = 'incremental' AND NOT v_has_watermark
       AND p_config.watermark_col = ANY(p_config.load_cols) THEN
        v_requested := v_requested - 1;
    END IF;
    IF v_count = 0 OR v_count <> v_requested THEN
        RAISE EXCEPTION 'Поток %: нет общих колонок, повтор или неизвестная колонка в load_cols (%)',
            p_config.id, p_config.load_cols USING CONSTRAINT = 'etl_load_cols';
    END IF;
    IF p_config.write_mode = 'upsert' THEN
        IF array_ndims(p_config.key_cols) IS DISTINCT FROM 1 OR v_keys IS NULL
           OR cardinality(v_keys) <> cardinality(p_config.key_cols) THEN
            RAISE EXCEPTION 'Поток %: требуется непустой список key_cols из переносимых колонок без NULL и повторов, получено %',
                p_config.id, p_config.key_cols USING CONSTRAINT = 'etl_key_cols';
        END IF;

        IF p_config.direction = 'oracle2pg' THEN
            -- indkey начинается с нуля. INCLUDE за пределами indnkeyatts.
            -- ON CONFLICT по именам выбирает все подходящие индексы, поэтому
            -- даже второй, откладываемый UNIQUE делает такую запись невозможной.
            SELECT bool_or(c.oid IS NOT NULL AND NOT c.condeferrable AND c.convalidated
                           AND cardinality(c.conkey) = cardinality(v_keys) AND c.conkey @> v_keys)
                   AND bool_and(i.indimmediate)
              INTO v_usable
              FROM pg_index i
              LEFT JOIN pg_constraint c ON c.conrelid = i.indrelid AND c.conindid = i.indexrelid
                                       AND c.contype IN ('p', 'u')
             WHERE i.indrelid = p_config.target AND i.indisunique AND NOT i.indisexclusion
               AND i.indisvalid AND i.indisready AND i.indislive
               AND i.indpred IS NULL AND i.indexprs IS NULL
               AND i.indnkeyatts = cardinality(v_keys)
               AND i.indkey[0:i.indnkeyatts-1] @> v_keys;
            IF v_usable IS NOT TRUE THEN
                RAISE EXCEPTION 'Поток %: для % требуется PK или UNIQUE по key_cols (%), пригодный для ON CONFLICT',
                    p_config.id, p_config.target, p_config.key_cols USING CONSTRAINT = 'etl_key_unique';
            END IF;
        END IF;
    END IF;
    PERFORM etl.validate_delete_check(p_config);
    RETURN v_columns;
END;
$$;

-- Только литерал выводим в ISO. Например, при German, MDY день и месяц
-- при выводе и разборе меняются местами. Представления с датами в тексте
-- должны по-прежнему работать с настройками вызывающего сеанса.
CREATE OR REPLACE FUNCTION etl.delta_predicate(p_config etl.table_config, p_last_watermark timestamp)
RETURNS text LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp SET DateStyle = 'ISO, YMD' AS $$
DECLARE
    v_cutoff timestamp;
BEGIN
    v_cutoff := coalesce(p_last_watermark - coalesce(p_config.safety_lag, interval '5 minutes'),
                         timestamp '1970-01-01 00:00:00');
    -- При смешанных знаках месяцев и дней сравнение интервалов по
    -- 30-дневному месяцу может пропустить сдвиг границы вперёд.
    IF v_cutoff > p_last_watermark THEN
        RAISE EXCEPTION 'Поток %: safety_lag (%) сдвигает границу вперёд', p_config.id, p_config.safety_lag
            USING CONSTRAINT = 'etl_safety_lag';
    END IF;
    RETURN format(' WHERE %I > TIMESTAMP %L', p_config.watermark_col, v_cutoff);
END;
$$;

-- Номера кодов в метке E2 совпадают с порядком в наблюдателе Airflow.
CREATE OR REPLACE FUNCTION etl.load_step_codes() RETURNS text[]
LANGUAGE sql IMMUTABLE SET search_path = pg_catalog, pg_temp AS $$
    SELECT ARRAY['validate', 'target_lock', 'relation_lock', 'prepare', 'read_source',
                 'delete_candidates', 'check_keys', 'deduplicate', 'compare', 'delete_missing',
                 'delete_target', 'insert', 'upsert', 'history', 'verify', 'finish'];
$$;

-- Граница сразу закрывает предыдущий шаг и открывает следующий. История
-- остаётся в параметре независимо от видимости application_name. Прежние
-- внутренние сигнатуры делегируют тем же процедурам без измерений (NULL).
CREATE OR REPLACE PROCEDURE etl.load_step(
    INOUT p_steps jsonb, p_tag text, p_code text, p_joint boolean DEFAULT false,
    p_started timestamptz DEFAULT clock_timestamp()
)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_n integer := jsonb_array_length(p_steps) + 1;
    v_us bigint := (extract(epoch FROM p_started) * 1000000)::bigint;
    v_item jsonb;
BEGIN
    IF p_steps IS NULL THEN
        RETURN;
    END IF;
    IF v_n > 1 THEN
        p_steps := jsonb_set(p_steps, '{-1,end_us}', to_jsonb(v_us));
    END IF;
    v_item := jsonb_build_object('n', v_n, 'code', p_code, 'start_us', v_us);
    IF p_joint THEN
        -- Дельта и поиск ключей PostgreSQL читаются в одном операторе.
        v_item := v_item || jsonb_build_object('joint', 'check_keys');
    END IF;
    p_steps := p_steps || v_item;
    IF p_tag IS NOT NULL THEN
        PERFORM set_config('application_name',
            p_tag || v_us::text || ':' || lpad(v_n::text, 2, '0') || ':' ||
            lpad(array_position(etl.load_step_codes(), p_code)::text, 2, '0'), true);
    END IF;
END;
$$;

-- На пустой таблице два совместимых режима отмечают вход и выход из CALL.
-- Оба живут до конца транзакции и не мешают параллельным загрузкам.
CREATE OR REPLACE VIEW etl.active_loads WITH (security_invoker = true) AS
SELECT l.pid, l.virtualtransaction AS vx
FROM pg_catalog.pg_locks l
WHERE l.database = (SELECT oid FROM pg_catalog.pg_database WHERE datname = current_database())
  AND l.locktype = 'relation' AND l.granted AND l.relation = 'etl.load_activity'::regclass
  AND l.pid IS NOT NULL AND l.pid <> pg_backend_pid()
GROUP BY l.pid, l.virtualtransaction
HAVING bool_or(l.mode = 'ShareLock') AND NOT bool_or(l.mode = 'RowShareLock');

-- Возвращаем только подтверждённые совпадения. Состояние статистики
-- и блокировок меняется независимо, поэтому сверяем PID и виртуальную
-- транзакцию до и после чтения метки. Сама метка не удостоверяет вызов.
CREATE OR REPLACE FUNCTION etl.sample_loads()
RETURNS TABLE (
    pid int, id text, attempt_us bigint, step_us bigint, n int, code text, observed_us bigint,
    wait_type text, wait_event text, wait_us bigint, blockers integer[]
)
LANGUAGE plpgsql VOLATILE SECURITY INVOKER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_prior jsonb;
    v_data jsonb;
    v_database oid := (SELECT oid FROM pg_database WHERE datname = current_database());
BEGIN
    -- За один CALL можно успеть освободить общую цель и начать ждать
    -- определения таблицы. Одних PID и виртуальной транзакции недостаточно.
    -- Сопоставляем всю строку ожидания, включая waitstart, по обе стороны
    -- от измерения шага и pg_blocking_pids.
    SELECT jsonb_object_agg(a.pid, jsonb_build_object('vx', a.vx, 'pending', w))
    INTO v_prior
    FROM etl.active_loads a
    LEFT JOIN pg_locks w ON NOT w.granted AND w.pid = a.pid AND w.virtualtransaction = a.vx;
    IF v_prior IS NULL THEN
        RETURN;
    END IF;
    -- Повторный SELECT даже в одной транзакции должен видеть свежую статистику.
    -- В split владельцу могут быть скрыты начало запроса, состояние и событие.
    PERFORM pg_stat_clear_snapshot();
    SELECT jsonb_agg(jsonb_build_object(
        'backend', a.pid, 'tag', a.application_name, 'kind', a.wait_event_type, 'event', a.wait_event,
        'blocking', CASE WHEN v_prior -> a.pid::text -> 'pending' <> 'null'::jsonb
                         THEN pg_blocking_pids(a.pid) END,
        'query_us', (extract(epoch FROM a.query_start) * 1000000)::bigint))
    INTO v_data
    FROM pg_stat_activity a CROSS JOIN etl.core_version cv
    WHERE a.datid = v_database AND v_prior ? a.pid::text
      AND (a.state = 'active' OR (cv.role_mode = 'split' AND a.state IS NULL AND a.query_start IS NULL))
      -- В активности указан исходный логин, в том числе после SET ROLE.
      AND (pg_has_role(a.usesysid, cv.runner_role::name, 'USAGE')
           OR pg_has_role(a.usesysid, cv.runner_role::name, 'SET')
           OR pg_has_role(a.usesysid, cv.owner_role::name, 'USAGE')
           OR pg_has_role(a.usesysid, cv.owner_role::name, 'SET'))
      AND left(a.application_name, 3) = 'E2:';

    RETURN QUERY
    WITH decoded AS MATERIALIZED (
        SELECT a.*, l.vx, regexp_match(a.tag COLLATE "C",
            '^E2:([0-9a-f]{16}):([0-9]{16}):([0-9]{16}):([0-9]{2}):([0-9]{2})$') AS parts,
            (extract(epoch FROM clock_timestamp()) * 1000000)::bigint AS measured
        FROM jsonb_to_recordset(v_data) AS a(
            backend int, tag text, kind text, event text, query_us bigint, blocking integer[])
        JOIN etl.active_loads l ON l.pid = a.backend AND l.vx = v_prior -> a.backend::text ->> 'vx'
    ), steps AS (
        SELECT d.*, f.flow, f.target_oid, d.parts[2]::bigint AS started, d.parts[3]::bigint AS step,
               d.parts[4]::int AS num, (etl.load_step_codes())[d.parts[5]::int] AS operation
        FROM decoded d CROSS JOIN LATERAL (
            SELECT min(c.id) AS flow, min(c.target::oid) AS target_oid
            FROM etl.table_config c
            WHERE left(md5(c.id || ':' || d.backend::text || ':' || d.vx), 16) = d.parts[1]
            HAVING count(*) = 1
        ) f
    ), locks AS MATERIALIZED (
        SELECT b.* FROM pg_locks b WHERE v_prior ? b.pid::text
    )
    SELECT s.backend, s.flow, s.started, s.step, s.num, s.operation, s.measured,
           CASE WHEN pending.pid IS NOT NULL THEN 'Lock' ELSE s.kind END, s.event,
           CASE WHEN w.t BETWEEN s.step AND s.measured THEN w.t END, s.blocking
    FROM steps s
    LEFT JOIN locks pending ON NOT pending.granted
        AND pending.pid = s.backend AND pending.virtualtransaction = s.vx
    CROSS JOIN LATERAL (SELECT (extract(epoch FROM pending.waitstart) * 1000000)::bigint AS t) w
    WHERE s.num >= 1 AND s.operation IS NOT NULL AND s.started <= s.step AND s.step <= s.measured
      AND coalesce(to_jsonb(pending), 'null'::jsonb) = v_prior -> s.backend::text -> 'pending'
      AND (s.kind IS NULL OR (s.kind = 'Lock') = (pending.pid IS NOT NULL))
      AND (s.query_us = s.started OR (s.query_us IS NULL AND EXISTS (
          SELECT FROM locks t WHERE t.pid = s.backend AND t.virtualtransaction = s.vx AND t.granted
            AND t.database = v_database AND t.locktype = 'advisory' AND t.mode = 'ShareLock' AND t.objsubid = 2
            AND t.classid::bigint = 1000000000 + (s.started >> 31) AND t.objid::bigint = (s.started & 2147483647)
      )))
      AND (s.operation = 'validate' OR EXISTS (
          SELECT FROM locks b WHERE b.pid = s.backend AND b.virtualtransaction = s.vx
            AND b.database = v_database AND b.locktype = 'advisory' AND b.mode = 'ExclusiveLock'
            AND b.classid = 4543564 AND b.objsubid = 2 AND b.objid = s.target_oid
            AND (b.granted OR s.operation = 'target_lock')
            AND (s.operation <> 'target_lock' OR pending.pid IS NULL OR NOT b.granted)
      ));
END;
$$;

CREATE OR REPLACE VIEW etl.load_progress WITH (security_invoker = true) AS
SELECT s.pid, s.id, to_timestamp(s.attempt_us / 1000000.0) AS load_started_at,
       (s.observed_us - s.attempt_us) * interval '1 microsecond' AS load_elapsed,
       s.n AS step_no, s.code AS step_name, to_timestamp(s.step_us / 1000000.0) AS started_at,
       (s.observed_us - s.step_us) * interval '1 microsecond' AS duration,
       s.wait_type AS wait_event_type, s.wait_event, to_timestamp(s.wait_us / 1000000.0) AS wait_started_at,
       s.blockers AS blocking_pids, to_timestamp(s.observed_us / 1000000.0) AS observed_at
FROM etl.sample_loads() s;

-- При обратном ходе часов сохраняем обе границы без ложной длительности.
CREATE OR REPLACE VIEW etl.load_step_history WITH (security_invoker = true) AS
SELECT l.run_id, l.id, l.status, s.n AS step_no, s.code AS step_name, s.joint,
       to_timestamp(s.start_us / 1000000.0) AS started_at, to_timestamp(s.end_us / 1000000.0) AS finished_at,
       CASE WHEN s.end_us >= s.start_us THEN (s.end_us - s.start_us) * interval '1 microsecond' END AS duration,
       'completed'::text AS step_status
FROM etl.run_log l CROSS JOIN LATERAL jsonb_to_recordset(l.steps)
     AS s(n int, code text, joint text, start_us bigint, end_us bigint)
WHERE l.status = 'ok';

-- Границы относятся к одной попытке, включая ожидание блокировки.
-- Приводим параметры к типу колонки, сохраняя возможность поиска по индексу.
CREATE OR REPLACE PROCEDURE etl.stage_delete_candidates(
    p_config etl.table_config, p_run_id bigint, p_started timestamptz
)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_candidates text := format('etl_candidates_%s', p_run_id);
    v_keys text;
    v_filter text := '';
    v_bound timestamptz;
    v_zone text;
    v_type oid;
BEGIN
    SELECT string_agg(format('%I', k), ', ' ORDER BY n) INTO v_keys
    FROM unnest(p_config.key_cols) WITH ORDINALITY AS keys(k,n);
    IF p_config.delete_check_mode = 'by_key_period' THEN
        v_bound := etl.retention_bound(p_config.delete_check_period_mode, p_config.delete_check_interval, p_started);
        v_zone := CASE WHEN p_config.delete_check_period_mode = 'rolling' THEN 'UTC' ELSE 'Europe/Moscow' END;
        SELECT atttypid INTO STRICT v_type FROM pg_attribute WHERE attrelid = p_config.target
          AND attnum > 0 AND NOT attisdropped AND attname::text = p_config.delete_check_col;
        v_filter := format(' WHERE %I BETWEEN ', p_config.delete_check_col) ||
            CASE v_type WHEN 'timestamptz'::regtype THEN '$1 AND $2'
                WHEN 'date'::regtype THEN '($1 AT TIME ZONE $3)::date AND ($2 AT TIME ZONE $3)::date'
                ELSE '($1 AT TIME ZONE $3) AND ($2 AT TIME ZONE $3)' END;
    END IF;
    EXECUTE format('CREATE TEMP TABLE %I ON COMMIT DROP AS SELECT %s FROM ONLY %s%s',
                   v_candidates, v_keys, p_config.target, v_filter) USING v_bound, p_started, v_zone;
    -- Неоднозначный или неполный ключ нельзя считать исчезнувшим.
    EXECUTE format('ALTER TABLE pg_temp.%I ADD PRIMARY KEY (%s)', v_candidates, v_keys);
END;
$$;

-- Соединение с локальной таблицей не гарантирует передачу ключей в Oracle.
-- Выводим даты в ISO только при сборке литералов. Иначе повторный разбор
-- может поменять местами день и месяц, а чтение view зависит от DateStyle.
CREATE OR REPLACE FUNCTION etl.oracle_key_batches(
    p_keys text, p_candidates text, p_delta text, p_key_cols text[]
) RETURNS SETOF text LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp
SET DateStyle = 'ISO, YMD' SET extra_float_digits = 1 AS $$
DECLARE
    v_terms text;
BEGIN
    SELECT string_agg(format('format(''%%I = %%L'', %L, c.%I)', k, k),
                      ' || '' AND '' || ' ORDER BY n)
      INTO v_terms FROM unnest(p_key_cols) WITH ORDINALITY AS keys(k,n);
    RETURN QUERY EXECUTE format('
        SELECT string_agg(''('' || predicate || '')'', '' OR '')
        FROM (
            SELECT %s AS predicate, (row_number() OVER () - 1) / 500 AS batch
            FROM (TABLE pg_temp.%I EXCEPT SELECT %s FROM pg_temp.%I) c
        ) q GROUP BY batch', v_terms, p_candidates, p_keys, p_delta);
END;
$$;

-- Отсутствие в дельте ничего не говорит об удалении. Для PostgreSQL
-- объединяем оба чтения одним оператором, чтобы при READ COMMITTED они
-- видели один снимок. Для Oracle его удерживает транзакция oracle_fdw.
CREATE OR REPLACE PROCEDURE etl.stage_checked_delta(
    INOUT p_steps jsonb, p_tag text,
    p_config etl.table_config, p_run_id bigint, p_stage text, p_source text,
    p_projection text, p_predicate text, OUT p_expected bigint
)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_present text := format('etl_present_%s', p_run_id);
    v_candidates text := format('etl_candidates_%s', p_run_id);
    v_keys text;
    v_delta text := format('SELECT %s FROM %s%s', p_projection, p_source, p_predicate);
    v_lookup text;
    v_condition text;
BEGIN
    SELECT string_agg(format('%I', k), ', ' ORDER BY n) INTO v_keys
    FROM unnest(p_config.key_cols) WITH ORDINALITY AS keys(k,n);
    IF p_config.direction = 'pg2oracle' THEN
        EXECUTE format('CREATE TEMP TABLE %I ON COMMIT DROP AS %s WITH NO DATA', p_stage, v_delta);
        EXECUTE format('CREATE TEMP TABLE %I ON COMMIT DROP AS SELECT %s FROM pg_temp.%I WITH NO DATA',
                       v_present, v_keys, p_stage);
        v_lookup := format('SELECT %s FROM %s', v_keys, p_source);
        IF p_config.delete_check_mode = 'by_key_period' THEN
            v_lookup := format('SELECT %1$s FROM %2$s AS src JOIN
                (SELECT %1$s FROM pg_temp.%3$I EXCEPT SELECT %1$s FROM delta) c USING (%1$s)',
                v_keys, p_source, v_candidates);
        END IF;
        EXECUTE format('WITH delta AS (INSERT INTO pg_temp.%I %s RETURNING %s),
                            found AS (INSERT INTO pg_temp.%I %s)
                        SELECT count(*) FROM delta',
                       p_stage, v_delta, v_keys, v_present, v_lookup) INTO p_expected;
    ELSE
        EXECUTE format('CREATE TEMP TABLE %I ON COMMIT DROP AS %s', p_stage, v_delta);
        GET DIAGNOSTICS p_expected = ROW_COUNT;
        CALL etl.load_step(p_steps, p_tag, 'check_keys');
        IF p_config.delete_check_mode = 'by_key_full' THEN
            EXECUTE format('CREATE TEMP TABLE %I ON COMMIT DROP AS SELECT %s FROM %s',
                           v_present, v_keys, p_source);
        ELSE
            EXECUTE format('CREATE TEMP TABLE %I ON COMMIT DROP AS SELECT %s FROM pg_temp.%I WITH NO DATA',
                           v_present, v_keys, p_stage);
            FOR v_condition IN SELECT * FROM etl.oracle_key_batches(v_keys, v_candidates, p_stage, p_config.key_cols)
            LOOP
                v_lookup := format('SELECT %s FROM %s WHERE %s', v_keys, p_source, v_condition);
                PERFORM etl.check_oracle_key_plan(v_lookup, NULL);
                EXECUTE format('INSERT INTO pg_temp.%I %s', v_present, v_lookup);
            END LOOP;
        END IF;
    END IF;
END;
$$;

CREATE OR REPLACE PROCEDURE etl.stage_checked_delta(
    p_config etl.table_config, p_run_id bigint, p_stage text, p_source text,
    p_projection text, p_predicate text, OUT p_expected bigint
)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_steps jsonb;
BEGIN
    CALL etl.stage_checked_delta(v_steps, NULL, p_config, p_run_id, p_stage, p_source, p_projection,
                                  p_predicate, p_expected);
END;
$$;

-- Для полного профиля достаточно исходного снимка. В инкременте также
-- исключаем ключи, найденные отдельной сверкой вне дельты.
CREATE OR REPLACE PROCEDURE etl.delete_missing(
    p_config etl.table_config, p_run_id bigint, p_target text, p_stage text, p_keys text, p_nulls text
)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_candidates text := format('etl_candidates_%s', p_run_id);
    v_present text := format('etl_present_%s', p_run_id);
    v_missing text := format('etl_missing_%s', p_run_id);
    v_extra text := '';
    v_match text;
    v_invalid boolean;
    v_count bigint;
    v_actual bigint;
BEGIN
    SELECT string_agg(format('c.%1$I = s.%1$I', k), ' AND ') INTO v_match
    FROM unnest(p_config.key_cols) k;
    IF p_config.load_mode = 'incremental' THEN
        EXECUTE format('SELECT EXISTS (SELECT FROM pg_temp.%I WHERE %s)', v_present, p_nulls) INTO v_invalid;
        IF v_invalid THEN
            RAISE EXCEPTION 'Поток %: NULL в ключе при сверке удалений', p_config.id;
        END IF;
        v_extra := format(' AND NOT EXISTS (SELECT FROM pg_temp.%I s WHERE %s)', v_present, v_match);
    END IF;
    EXECUTE format('CREATE TEMP TABLE %I ON COMMIT DROP AS
                    SELECT c.* FROM pg_temp.%I c
                    WHERE NOT EXISTS (SELECT FROM pg_temp.%I s WHERE %s)%s',
                   v_missing, v_candidates, p_stage, v_match, v_extra);
    GET DIAGNOSTICS v_count = ROW_COUNT;
    IF v_count > 0 THEN
        EXECUTE format('DELETE FROM ONLY %s WHERE (%s) IN (TABLE pg_temp.%I)',
                       p_target, p_keys, v_missing);
        GET DIAGNOSTICS v_actual = ROW_COUNT;
        IF v_count <> v_actual THEN
            RAISE EXCEPTION 'Поток %: ожидалось исчезнувших строк %, удалено %', p_config.id, v_count, v_actual;
        END IF;
    END IF;
END;
$$;

-- Проекция снимка может быть шире записи приёмника для хэша истории
-- или технической метки дельты. Сверка не меняет границу и состав дельты.
CREATE OR REPLACE PROCEDURE etl.stage_source(
    INOUT p_steps jsonb, p_tag text,
    p_config etl.table_config, p_columns text, p_run_id bigint, p_state etl.table_state,
    OUT p_stage text, OUT p_target text, OUT p_expected bigint, OUT p_candidate timestamp
)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_source text;
    v_projection text := p_columns;
    v_predicate text := '';
    v_checked boolean := p_config.delete_check_mode IN ('by_key_full', 'by_key_period');
    v_started timestamptz;
BEGIN
    p_stage := format('etl_snapshot_%s', p_run_id);
    SELECT format('%I.%I', n.nspname, c.relname) INTO STRICT v_source
    FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.oid = p_config.source;
    SELECT format('%I.%I', n.nspname, c.relname) INTO STRICT p_target
    FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.oid = p_config.target;

    IF p_config.load_mode = 'incremental' THEN
        v_predicate := etl.delta_predicate(p_config, p_state.last_watermark);
        IF NOT EXISTS (SELECT FROM etl.projected_attributes(p_config)
                       WHERE attname = p_config.watermark_col) THEN
            v_projection := format('%s, %I', p_columns, p_config.watermark_col);
        END IF;
    END IF;

    -- При ожидании INSERT running к источнику могли присоединить потомка.
    -- Не передаём такую иерархию планировщику oracle_fdw.
    IF p_config.direction = 'oracle2pg' AND NOT EXISTS (
        SELECT FROM etl.oracle_sources WHERE oid = p_config.source
    ) THEN
        RAISE EXCEPTION 'Поток %: изменился источник oracle_fdw', p_config.id;
    ELSIF p_config.direction = 'pg2oracle' AND EXISTS (
        SELECT FROM pg_class WHERE oid = p_config.source AND relkind IN ('v','m')
    ) THEN
        -- Блокировки отношений не исключают изменения прав на схему
        -- и членства в ролях во время ожидания записи running.
        PERFORM etl.validate_local_view(p_config.id, p_config.source);
    END IF;
    -- Окно отсчитываем от начала попытки, даже если ожидание блокировки
    -- или чтение большого снимка перешло на следующий день.
    IF p_config.delete_check_mode = 'by_key_period' THEN
        SELECT started_at INTO STRICT v_started FROM etl.run_log WHERE run_id = p_run_id;
    END IF;
    -- Для единого чтения дельты и поиска по ключам нужны готовые кандидаты.
    -- При полном чтении можно отложить их выбор до успешного получения снимка.
    IF p_config.load_mode = 'incremental' AND v_checked THEN
        CALL etl.load_step(p_steps, p_tag, 'delete_candidates');
        CALL etl.stage_delete_candidates(p_config, p_run_id, v_started);
        CALL etl.load_step(p_steps, p_tag, 'read_source', p_config.direction = 'pg2oracle');
        CALL etl.stage_checked_delta(p_steps, p_tag, p_config, p_run_id, p_stage, v_source, v_projection, v_predicate, p_expected);
    ELSE
        -- При совпадении имени с объектом вызывающей роли CREATE должен завершиться ошибкой.
        CALL etl.load_step(p_steps, p_tag, 'read_source');
        EXECUTE format('CREATE TEMP TABLE %I ON COMMIT DROP AS SELECT %s FROM %s%s',
                       p_stage, v_projection, v_source, v_predicate);
        GET DIAGNOSTICS p_expected = ROW_COUNT;
        IF v_checked THEN
            CALL etl.load_step(p_steps, p_tag, 'delete_candidates');
            CALL etl.stage_delete_candidates(p_config, p_run_id, v_started);
        END IF;
    END IF;
    -- ACCESS SHARE допускает присоединение потомка между сверкой и чтением.
    -- Отбрасываем такой снимок до DML, в том числе при чтении через view.
    PERFORM etl.validate_relations(p_config);
    IF p_config.load_mode = 'incremental' THEN
        EXECUTE format('SELECT max(%I) FROM pg_temp.%I', p_config.watermark_col, p_stage)
            INTO p_candidate;
    END IF;
    -- Для upsert проверяем представимость значений после выбора версий.
    IF p_config.direction = 'pg2oracle' AND p_config.write_mode <> 'upsert' THEN
        PERFORM etl.check_oracle_values(p_config.id, p_stage);
    END IF;

    -- Отложенный триггер может изменить данные после сверки. Правила могут
    -- перенаправить запись в другой объект, минуя блокировку приёмника.
    IF EXISTS (SELECT FROM pg_trigger WHERE tgrelid = p_config.target
               AND tgdeferrable AND NOT tgisinternal AND tgenabled <> 'D')
       OR EXISTS (SELECT FROM pg_rewrite WHERE ev_class = p_config.target
                  AND ev_enabled <> 'D' AND (ev_type = '3'
                      OR (ev_type = '2' AND p_config.write_mode = 'upsert'
                          AND p_config.direction = 'oracle2pg')
                      OR (ev_type = '4' AND (p_config.write_mode = 'replace'
                          OR p_config.direction = 'pg2oracle')))) THEN
        RAISE EXCEPTION 'Поток %: отложенный триггер или правило записи на приёмнике', p_config.id;
    END IF;
    IF to_regclass(v_source) IS DISTINCT FROM p_config.source
       OR to_regclass(p_target) IS DISTINCT FROM p_config.target THEN
        RAISE EXCEPTION 'Поток %: изменилось имя источника или приёмника', p_config.id;
    END IF;
END;
$$;

CREATE OR REPLACE PROCEDURE etl.stage_source(
    p_config etl.table_config, p_columns text, p_run_id bigint, p_state etl.table_state,
    OUT p_stage text, OUT p_target text, OUT p_expected bigint, OUT p_candidate timestamp
)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_steps jsonb;
BEGIN
    CALL etl.stage_source(v_steps, NULL, p_config, p_columns, p_run_id, p_state, p_stage, p_target,
                           p_expected, p_candidate);
END;
$$;

-- Полные профили не вычисляют кандидата watermark.
CREATE OR REPLACE PROCEDURE etl.stage_snapshot(
    INOUT p_steps jsonb, p_tag text,
    p_config etl.table_config, p_columns text, p_run_id bigint,
    OUT p_stage text, OUT p_target text, OUT p_expected bigint
)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_candidate timestamp;
BEGIN
    IF p_config.load_mode <> 'full' THEN
        RAISE EXCEPTION 'Поток %: требуется полный снимок', p_config.id;
    END IF;
    CALL etl.stage_source(p_steps, p_tag, p_config, p_columns, p_run_id, NULL, p_stage, p_target, p_expected, v_candidate);
END;
$$;

CREATE OR REPLACE PROCEDURE etl.stage_snapshot(
    p_config etl.table_config, p_columns text, p_run_id bigint,
    OUT p_stage text, OUT p_target text, OUT p_expected bigint
)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_steps jsonb;
BEGIN
    CALL etl.stage_snapshot(v_steps, NULL, p_config, p_columns, p_run_id, p_stage, p_target, p_expected);
END;
$$;

-- Вызывается после begin_load. Номер и время относятся ко всему запуску,
-- включая пустой снимок. Служебные поля не добавляем в строку для хэша.
CREATE OR REPLACE PROCEDURE etl.stage_history(
    INOUT p_steps jsonb, p_tag text,
    p_config etl.table_config, p_columns text, p_run_id bigint, p_state etl.table_state,
    OUT p_stage text, OUT p_target text, OUT p_expected bigint,
    OUT p_load_id bigint, OUT p_loaded_at timestamptz
)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_projection text := p_columns;
BEGIN
    IF p_config.direction <> 'oracle2pg' OR p_config.profile NOT IN ('History-diff', 'History-generation') THEN
        RAISE EXCEPTION 'Поток %: требуется исторический профиль oracle2pg', p_config.id;
    END IF;
    p_load_id := coalesce(p_state.last_load_id, 0) + 1;
    p_loaded_at := clock_timestamp();
    IF p_config.profile = 'History-diff' THEN
        -- Звёздочка раскрывается в порядке колонок настроенной таблицы или представления.
        v_projection := '*';
    END IF;
    CALL etl.stage_snapshot(p_steps, p_tag, p_config, v_projection, p_run_id, p_stage, p_target, p_expected);
END;
$$;

CREATE OR REPLACE PROCEDURE etl.stage_history(
    p_config etl.table_config, p_columns text, p_run_id bigint, p_state etl.table_state,
    OUT p_stage text, OUT p_target text, OUT p_expected bigint,
    OUT p_load_id bigint, OUT p_loaded_at timestamptz
)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_steps jsonb;
BEGIN
    CALL etl.stage_history(v_steps, NULL, p_config, p_columns, p_run_id, p_state, p_stage, p_target,
                            p_expected, p_load_id, p_loaded_at);
END;
$$;

-- Один путь замены для обоих направлений.
CREATE OR REPLACE PROCEDURE etl.replace_snapshot(
    INOUT p_steps jsonb, p_tag text,
    p_config etl.table_config, p_columns text, p_run_id bigint,
    OUT p_deleted bigint, OUT p_inserted bigint
)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_stage text;
    v_target text;
    v_expected bigint;
    v_mismatch boolean;
BEGIN
    CALL etl.stage_snapshot(p_steps, p_tag, p_config, p_columns, p_run_id, v_stage, v_target, v_expected);
    CALL etl.load_step(p_steps, p_tag, 'delete_target');
    EXECUTE format('DELETE FROM ONLY %s', v_target);
    GET DIAGNOSTICS p_deleted = ROW_COUNT;
    EXECUTE format('SELECT EXISTS (SELECT FROM ONLY %s)', v_target) INTO v_mismatch;
    IF v_mismatch THEN
        RAISE EXCEPTION 'Поток %: после DELETE в приёмнике остались строки', p_config.id;
    END IF;
    CALL etl.load_step(p_steps, p_tag, 'insert');
    EXECUTE format('INSERT INTO %s (%s) SELECT %s FROM pg_temp.%I',
                   v_target, p_columns, p_columns, v_stage);
    GET DIAGNOSTICS p_inserted = ROW_COUNT;
    CALL etl.load_step(p_steps, p_tag, 'verify');
    IF p_inserted <> v_expected THEN
        RAISE EXCEPTION 'Поток %: ожидалось % строк, вставлено %', p_config.id, v_expected, p_inserted;
    END IF;

    -- Одинаковые счётчики не исключают подмену значения триггером.
    -- EXCEPT ALL учитывает повторы и NULL без требования ключа.
    EXECUTE format('
        WITH actual AS MATERIALIZED (SELECT %s FROM ONLY %s)
        SELECT EXISTS (
            (TABLE actual EXCEPT ALL TABLE pg_temp.%I)
            UNION ALL
            (TABLE pg_temp.%I EXCEPT ALL TABLE actual)
        )', p_columns, v_target, v_stage, v_stage) INTO v_mismatch;
    IF v_mismatch THEN
        RAISE EXCEPTION 'Поток %: содержимое приёмника не соответствует снимку', p_config.id;
    END IF;
END;
$$;

CREATE OR REPLACE PROCEDURE etl.replace_snapshot(
    p_config etl.table_config, p_columns text, p_run_id bigint,
    OUT p_deleted bigint, OUT p_inserted bigint
)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_steps jsonb;
BEGIN
    CALL etl.replace_snapshot(v_steps, NULL, p_config, p_columns, p_run_id, p_deleted, p_inserted);
END;
$$;

-- Удаляем только прежние внутренние сигнатуры без состояния потока.
DROP PROCEDURE IF EXISTS etl.upsert_pg(etl.table_config,text,bigint);

DROP PROCEDURE IF EXISTS etl.upsert_oracle(etl.table_config,text,bigint);

DROP PROCEDURE IF EXISTS etl.prepare_full_upsert(etl.table_config,text,bigint);

-- Для обоих направлений на вход сравнения поступает по одной строке
-- на ключ, строго в порядке переносимых колонок, без технической метки.
CREATE OR REPLACE PROCEDURE etl.prepare_upsert(
    INOUT p_steps jsonb, p_tag text,
    p_config etl.table_config, p_columns text, p_run_id bigint, p_state etl.table_state,
    OUT p_target text, OUT p_changes text, OUT p_keys text,
    OUT p_inserted bigint, OUT p_updated bigint, OUT p_candidate timestamp
)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_stage text;
    v_latest text;
    v_rows bigint;
    v_nulls text;
    v_bad_key text;
    v_diff text;
    v_replacement text;
    v_first_key text := p_config.key_cols[array_lower(p_config.key_cols, 1)];
BEGIN
    CALL etl.stage_source(p_steps, p_tag, p_config, p_columns, p_run_id, p_state,
                          v_stage, p_target, v_rows, p_candidate);
    CALL etl.load_step(p_steps, p_tag, 'deduplicate');
    SELECT string_agg(format('%I', k), ', ' ORDER BY n),
           string_agg(format('%I IS NULL', k), ' OR ' ORDER BY n)
      INTO p_keys, v_nulls FROM unnest(p_config.key_cols) WITH ORDINALITY AS keys(k,n);

    -- Иначе сравнение с максимумами через IN молча потеряет неполные ключи.
    EXECUTE format('SELECT row_to_json(bad.*)::text
                    FROM (SELECT %s FROM pg_temp.%I WHERE %s LIMIT 1) bad',
                   p_keys, v_stage, v_nulls) INTO v_bad_key;
    IF v_bad_key IS NOT NULL THEN
        RAISE EXCEPTION 'Поток %: NULL в ключе %, ключ %', p_config.id,
            CASE WHEN p_config.load_mode = 'full' THEN 'полного снимка' ELSE 'дельты' END, v_bad_key;
    END IF;

    IF p_config.load_mode = 'incremental' THEN
        -- Общий максимум уже снят с сырой дельты. Оставляем все максимумы
        -- каждого ключа, затем DISTINCT сворачивает только равные проекции,
        -- включая совпавшие NULL. Более старые противоречия не участвуют.
        v_latest := format('etl_latest_%s', p_run_id);
        EXECUTE format('
            CREATE TEMP TABLE %1$I ON COMMIT DROP AS
            SELECT DISTINCT %2$s FROM pg_temp.%3$I
            WHERE (%4$s, %5$I) IN (
                SELECT %4$s, max(%5$I) FROM pg_temp.%3$I GROUP BY %4$s
            )', v_latest, p_columns, v_stage, p_keys, p_config.watermark_col);
        GET DIAGNOSTICS v_rows = ROW_COUNT;
        v_stage := v_latest;
    END IF;

    -- В полном снимке запрещены даже одинаковые копии, а в дельте здесь
    -- могут оставаться только разные данные на одной максимальной метке.
    EXECUTE format('
        SELECT row_to_json(bad.*)::text
        FROM (SELECT %1$s FROM pg_temp.%2$I GROUP BY %1$s HAVING count(*) > 1 LIMIT 1) bad',
        p_keys, v_stage) INTO v_bad_key;
    IF v_bad_key IS NOT NULL THEN
        RAISE EXCEPTION 'Поток %: %, ключ %', p_config.id,
            CASE WHEN p_config.load_mode = 'full' THEN 'повтор ключа полного снимка'
                 ELSE 'разные данные на максимальной метке дельты' END, v_bad_key;
    END IF;

    -- Удаляем до INSERT, чтобы освободить уникальные значения исчезнувших
    -- строк. Это нужно и при пустом наборе вставок и обновлений.
    IF p_config.delete_check_mode IN ('by_key_full', 'by_key_period') THEN
        CALL etl.load_step(p_steps, p_tag, 'delete_missing');
        CALL etl.delete_missing(p_config, p_run_id, p_target, v_stage, p_keys, v_nulls);
    END IF;

    CALL etl.load_step(p_steps, p_tag, 'compare');
    -- Состав проекции уже проверен. Берём имена из снимка, чтобы не разбирать
    -- SQL-список с кавычками и запятыми. Пустой массив допустим для одних ключей.
    SELECT string_agg(format('CASE WHEN s.%1$I IS DISTINCT FROM t.%1$I THEN %1$L END',
                             attname), ', ' ORDER BY attnum)
      INTO v_diff FROM pg_attribute
     WHERE attrelid = format('pg_temp.%I', v_stage)::regclass AND attnum > 0
       AND attname::text <> ALL(p_config.key_cols);

    IF p_config.direction = 'pg2oracle' THEN
        PERFORM etl.check_oracle_values(p_config.id, v_stage);
        -- После DELETE прежняя строка недоступна. Собираем её замену в порядке
        -- foreign table из снимка и всех оставшихся полей цели, включая PK.
        SELECT string_agg(CASE WHEN s.attnum IS NULL THEN format('t.%I', t.attname)
                               ELSE format('s.%I', s.attname) END, ', ' ORDER BY t.attnum)
          INTO v_replacement
          FROM pg_attribute t LEFT JOIN pg_attribute s
            ON s.attrelid = format('pg_temp.%I', v_stage)::regclass AND s.attname = t.attname
         WHERE t.attrelid = p_config.target AND t.attnum > 0 AND NOT t.attisdropped;
        v_replacement := format(', CASE WHEN t.%I IS NOT NULL THEN ROW(%s)::%s END AS replacement',
                                v_first_key, v_replacement, p_target);
    END IF;

    -- При совпадении по всему ключу ни одна его часть не может быть NULL.
    -- Составное значение отделяет поля потока от служебных полей набора изменений.
    p_changes := format('etl_changes_%s', p_run_id);
    EXECUTE format('
        CREATE TEMP TABLE %I ON COMMIT DROP AS
        SELECT * FROM (
            SELECT ROW(s.*)::pg_temp.%I AS incoming,
                   CASE WHEN t.%I IS NULL THEN ARRAY[]::text[]
                        ELSE array_remove(ARRAY[%s]::text[], NULL) END AS changed,
                   t.%I IS NULL AS is_new %s
            FROM pg_temp.%I s LEFT JOIN ONLY %s t USING (%s)
        ) d WHERE is_new OR cardinality(changed) > 0',
        p_changes, v_stage, v_first_key, v_diff, v_first_key, v_replacement,
        v_stage, p_target, p_keys);
    EXECUTE format('SELECT count(*) FILTER (WHERE is_new), count(*) FILTER (WHERE NOT is_new)
                    FROM pg_temp.%I', p_changes) INTO p_inserted, p_updated;
    IF p_inserted + p_updated > v_rows THEN
        RAISE EXCEPTION 'Поток %: число изменений больше размера снимка %', p_config.id, v_rows;
    END IF;
END;
$$;

CREATE OR REPLACE PROCEDURE etl.prepare_upsert(
    p_config etl.table_config, p_columns text, p_run_id bigint, p_state etl.table_state,
    OUT p_target text, OUT p_changes text, OUT p_keys text,
    OUT p_inserted bigint, OUT p_updated bigint, OUT p_candidate timestamp
)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_steps jsonb;
BEGIN
    CALL etl.prepare_upsert(v_steps, NULL, p_config, p_columns, p_run_id, p_state, p_target, p_changes,
                             p_keys, p_inserted, p_updated, p_candidate);
END;
$$;

-- SET действует на весь оператор, в том числе для триггеров UPDATE OF.
-- Группируем строки по полям, которые действительно нужно записать.
CREATE OR REPLACE PROCEDURE etl.upsert_pg(
    INOUT p_steps jsonb, p_tag text,
    p_config etl.table_config, p_columns text, p_run_id bigint, p_state etl.table_state,
    OUT p_inserted bigint, OUT p_updated bigint, OUT p_candidate timestamp
)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_target text;
    v_changes text;
    v_keys text;
    v_group record;
    v_action text;
    v_actual bigint;
    v_mismatch boolean;
BEGIN
    CALL etl.prepare_upsert(p_steps, p_tag, p_config, p_columns, p_run_id, p_state, v_target, v_changes,
                            v_keys, p_inserted, p_updated, p_candidate);
    IF p_inserted + p_updated = 0 THEN
        RETURN;
    END IF;
    CALL etl.load_step(p_steps, p_tag, 'upsert');
    -- При множестве комбинаций SET избегаем полного прохода для каждой группы.
    IF p_updated > 0 THEN
        EXECUTE format('CREATE INDEX ON pg_temp.%I USING hash (changed)', v_changes);
    END IF;
    FOR v_group IN EXECUTE format('SELECT changed, count(*) AS expected
                                   FROM pg_temp.%I GROUP BY changed', v_changes)
    LOOP
        IF cardinality(v_group.changed) = 0 THEN
            -- Для новых строк (включая проекцию из одних ключей) конфликт
            -- неожиданен. Пропуск обнаружится по числу записанных строк.
            v_action := 'NOTHING';
        ELSE
            SELECT format('UPDATE SET %s', string_agg(format('%1$I = excluded.%1$I', col), ', '))
              INTO v_action FROM unnest(v_group.changed) col;
        END IF;
        -- Псевдоним оставляет имя excluded доступным при любом имени цели.
        EXECUTE format('INSERT INTO %s AS dst (%s)
                        SELECT (d.incoming).* FROM pg_temp.%I d WHERE d.changed = $1
                        ON CONFLICT (%s) DO %s',
                       v_target, p_columns, v_changes, v_keys, v_action) USING v_group.changed;
        GET DIAGNOSTICS v_actual = ROW_COUNT;
        IF v_actual <> v_group.expected THEN
            RAISE EXCEPTION 'Поток %: ожидалось строк upsert %, записано %',
                p_config.id, v_group.expected, v_actual;
        END IF;
    END LOOP;

    CALL etl.load_step(p_steps, p_tag, 'verify');
    -- Сверяем значения после триггеров. Дополнительные строки цели допустимы.
    EXECUTE format('SELECT EXISTS (
                        SELECT (d.incoming).* FROM pg_temp.%I d
                        EXCEPT ALL SELECT %s FROM ONLY %s
                    )', v_changes, p_columns, v_target) INTO v_mismatch;
    IF v_mismatch THEN
        RAISE EXCEPTION 'Поток %: результат upsert не соответствует набору изменений', p_config.id;
    END IF;
END;
$$;

CREATE OR REPLACE PROCEDURE etl.upsert_pg(
    p_config etl.table_config, p_columns text, p_run_id bigint, p_state etl.table_state,
    OUT p_inserted bigint, OUT p_updated bigint, OUT p_candidate timestamp
)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_steps jsonb;
BEGIN
    CALL etl.upsert_pg(v_steps, NULL, p_config, p_columns, p_run_id, p_state, p_inserted, p_updated,
                        p_candidate);
END;
$$;

DO $$
BEGIN
    -- Позиционные конструкторы требуют совпадения и порядка, и типов полей.
    IF NOT (
        SELECT array_agg(attname ORDER BY attnum) =
                   ARRAY['inserted','updated','deleted','new_versions',
                         'watermark_candidate','load_id_candidate']::name[]
           AND array_agg(atttypid::regtype ORDER BY attnum) =
                   ARRAY['bigint','bigint','bigint','bigint','timestamp','bigint']::regtype[]
          FROM pg_attribute
         WHERE attrelid = 'etl.load_result'::regclass AND attnum > 0 AND NOT attisdropped
    ) THEN
        RAISE EXCEPTION 'Несовместимая структура etl.load_result';
    END IF;
END;
$$;

-- Стабилизируем вывод дат, чисел и двоичных данных только при хэшировании.
-- Представления источника и триггеры приёмника сохраняют настройки сеанса.
CREATE OR REPLACE PROCEDURE etl.stage_history_hashes(
    p_stage text, p_columns text, p_hashes text,
    p_id text, p_previous bigint, p_load_id bigint
)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp
SET DateStyle = 'ISO, YMD' SET TimeZone = 'UTC' SET IntervalStyle = 'postgres'
SET bytea_output = 'hex' SET extra_float_digits = 1 SET lc_monetary = 'C' AS $$
BEGIN
    -- В хэш входит вся строка снимка в исходном порядке. Временный набор
    -- хранит лишь проекцию и два зарезервированных поля. Номер получают
    -- только версии, которых не было в предыдущем успешном снимке потока.
    EXECUTE format('
        CREATE TEMP TABLE %I ON COMMIT DROP AS
        SELECT h.*, CASE WHEN prev.id IS NULL THEN $3 END AS load_id
        FROM (
            SELECT DISTINCT ON (d.row_hash) d.*
            FROM (SELECT md5(ROW(s.*)::text) AS row_hash, %s FROM pg_temp.%I s) d
        ) h
        LEFT JOIN etl.row_state prev ON prev.id = $1 AND prev.row_hash = h.row_hash
                                    AND prev.last_seen_load = $2',
        p_hashes, p_columns, p_stage) USING p_id, p_previous, p_load_id;
END;
$$;

CREATE OR REPLACE PROCEDURE etl.append_history_diff(
    INOUT p_steps jsonb, p_tag text,
    p_config etl.table_config, p_columns text, p_run_id bigint, p_state etl.table_state,
    OUT p_result etl.load_result
)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_stage text;
    v_target text;
    v_rows bigint;
    v_load_id bigint;
    v_loaded_at timestamptz;
    v_hashes text := format('etl_hashes_%s', p_run_id);
    v_expected bigint;
    v_inserted bigint := 0;
BEGIN
    CALL etl.stage_history(p_steps, p_tag, p_config, p_columns, p_run_id, p_state,
                           v_stage, v_target, v_rows, v_load_id, v_loaded_at);
    IF v_rows > 0 THEN
        CALL etl.load_step(p_steps, p_tag, 'history');
        CALL etl.stage_history_hashes(v_stage, p_columns, v_hashes,
                                      p_config.id, p_state.last_load_id, v_load_id);
        EXECUTE format('SELECT count(load_id) FROM pg_temp.%I', v_hashes) INTO v_expected;
        IF v_expected > 0 THEN
            CALL etl.load_step(p_steps, p_tag, 'insert');
            EXECUTE format('INSERT INTO %s (%s, load_id, loaded_at, row_hash)
                            SELECT %s, load_id, $1, row_hash FROM pg_temp.%I WHERE load_id IS NOT NULL',
                           v_target, p_columns, p_columns, v_hashes) USING v_loaded_at;
            GET DIAGNOSTICS v_inserted = ROW_COUNT;
            -- Подавленная триггером вставка не должна попасть в состояние снимка.
            CALL etl.load_step(p_steps, p_tag, 'verify');
            IF v_inserted <> v_expected THEN
                RAISE EXCEPTION 'Поток %: ожидалось % версий, вставлено %',
                    p_config.id, v_expected, v_inserted;
            END IF;
        END IF;

        IF v_expected > 0 THEN
            CALL etl.load_step(p_steps, p_tag, 'history');
        END IF;
        -- Возврат строки сохраняет первое появление. Для исчезнувших строк
        -- остаётся прежний номер, даже если текущий снимок пуст.
        EXECUTE format('
            INSERT INTO etl.row_state (id, row_hash, first_seen_load, last_seen_load)
            SELECT $1, row_hash, $2, $2 FROM pg_temp.%I
            ON CONFLICT (id, row_hash) DO UPDATE SET last_seen_load = excluded.last_seen_load',
            v_hashes) USING p_config.id, v_load_id;
    END IF;
    p_result := ROW(v_inserted, 0, 0, v_inserted, NULL, v_load_id);
END;
$$;

CREATE OR REPLACE PROCEDURE etl.append_history_diff(
    p_config etl.table_config, p_columns text, p_run_id bigint, p_state etl.table_state,
    OUT p_result etl.load_result
)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_steps jsonb;
BEGIN
    CALL etl.append_history_diff(v_steps, NULL, p_config, p_columns, p_run_id, p_state, p_result);
END;
$$;

-- Каждое вхождение строки относится к поколению, в том числе при повторе
-- снимка. Пустое поколение сохраняет свой номер только в состоянии потока.
CREATE OR REPLACE PROCEDURE etl.append_history_generation(
    INOUT p_steps jsonb, p_tag text,
    p_config etl.table_config, p_columns text, p_run_id bigint, p_state etl.table_state,
    OUT p_result etl.load_result
)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_stage text;
    v_target text;
    v_expected bigint;
    v_load_id bigint;
    v_loaded_at timestamptz;
    v_inserted bigint := 0;
BEGIN
    CALL etl.stage_history(p_steps, p_tag, p_config, p_columns, p_run_id, p_state,
                           v_stage, v_target, v_expected, v_load_id, v_loaded_at);
    IF v_expected > 0 THEN
        CALL etl.load_step(p_steps, p_tag, 'insert');
        EXECUTE format('INSERT INTO %s (%s, load_id, loaded_at)
                        SELECT %s, $1, $2 FROM pg_temp.%I',
                       v_target, p_columns, p_columns, v_stage) USING v_load_id, v_loaded_at;
        GET DIAGNOSTICS v_inserted = ROW_COUNT;
        CALL etl.load_step(p_steps, p_tag, 'verify');
        IF v_inserted <> v_expected THEN
            RAISE EXCEPTION 'Поток %: в поколении % ожидалось % строк, вставлено %',
                p_config.id, v_load_id, v_expected, v_inserted;
        END IF;
    END IF;
    p_result := ROW(v_inserted, 0, 0, 0, NULL, v_load_id);
END;
$$;

CREATE OR REPLACE PROCEDURE etl.append_history_generation(
    p_config etl.table_config, p_columns text, p_run_id bigint, p_state etl.table_state,
    OUT p_result etl.load_result
)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_steps jsonb;
BEGIN
    CALL etl.append_history_generation(v_steps, NULL, p_config, p_columns, p_run_id, p_state, p_result);
END;
$$;

-- События из перекрытия доставляются повторно. Приёмник может не иметь
-- ключа и прав на чтение, поэтому записываем всю дельту без сопоставления.
CREATE OR REPLACE PROCEDURE etl.append_events(
    INOUT p_steps jsonb, p_tag text,
    p_config etl.table_config, p_columns text, p_run_id bigint, p_state etl.table_state,
    OUT p_result etl.load_result
)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_stage text;
    v_target text;
    v_expected bigint;
    v_candidate timestamp;
    v_inserted bigint := 0;
BEGIN
    CALL etl.stage_source(p_steps, p_tag, p_config, p_columns, p_run_id, p_state,
                          v_stage, v_target, v_expected, v_candidate);
    IF v_expected > 0 THEN
        CALL etl.load_step(p_steps, p_tag, 'insert');
        EXECUTE format('INSERT INTO %s (%s) SELECT %s FROM pg_temp.%I',
                       v_target, p_columns, p_columns, v_stage);
        GET DIAGNOSTICS v_inserted = ROW_COUNT;
        CALL etl.load_step(p_steps, p_tag, 'verify');
        IF v_inserted <> v_expected THEN
            RAISE EXCEPTION 'Поток %: ожидалось % событий, вставлено %',
                p_config.id, v_expected, v_inserted;
        END IF;
    END IF;
    p_result := ROW(v_inserted, 0, 0, 0, v_candidate, NULL);
END;
$$;

CREATE OR REPLACE PROCEDURE etl.append_events(
    p_config etl.table_config, p_columns text, p_run_id bigint, p_state etl.table_state,
    OUT p_result etl.load_result
)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_steps jsonb;
BEGIN
    CALL etl.append_events(v_steps, NULL, p_config, p_columns, p_run_id, p_state, p_result);
END;
$$;

-- Все ветки получают колонки и состояние только после ожидания общей цели.
CREATE OR REPLACE PROCEDURE etl.begin_load(
    INOUT p_steps jsonb, p_tag text,
    p_config etl.table_config, p_started timestamptz,
    OUT p_columns text, OUT p_state etl.table_state, OUT p_run_id bigint
)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_fdw_schema name;
BEGIN
    PERFORM etl.validate_relations(p_config);
    PERFORM etl.load_columns(p_config);

    -- Первый ключ резервирует пространство ETL, второй содержит OID общей таблицы.
    CALL etl.load_step(p_steps, p_tag, 'target_lock');
    PERFORM pg_advisory_xact_lock(4543564, p_config.target::oid::int);
    CALL etl.load_step(p_steps, p_tag, 'relation_lock');
    -- Откат к SAVEPOINT снимает блокировки PostgreSQL, но может оставить
    -- прежний снимок oracle_fdw. Закрываем старые соединения или получаем
    -- отказ расширения при незавершённой записи в Oracle.
    -- Владелец ETL выполняет вызов с повышенными правами. Принимаем только
    -- функцию самого расширения, независимо от имени схемы и search_path.
    SELECT n.nspname INTO v_fdw_schema
    FROM pg_extension e JOIN pg_namespace n ON n.oid = e.extnamespace
    JOIN pg_proc p ON p.pronamespace = n.oid
    JOIN pg_depend d ON d.classid = 'pg_proc'::regclass AND d.objid = p.oid
                    AND d.refclassid = 'pg_extension'::regclass AND d.refobjid = e.oid AND d.deptype = 'e'
    WHERE e.extname = 'oracle_fdw' AND p.proname = 'oracle_close_connections'
      AND p.prokind = 'f' AND p.pronargs = 0;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Поток %: не найдена функция расширения oracle_fdw oracle_close_connections()', p_config.id;
    END IF;
    EXECUTE format('SELECT %I.oracle_close_connections()', v_fdw_schema);
    PERFORM etl.lock_relation(p_config.target, true);
    IF p_config.direction = 'pg2oracle' AND EXISTS (
        SELECT FROM pg_class WHERE oid = p_config.source AND relkind IN ('v','m')
    ) THEN
        PERFORM etl.lock_local_view(p_config.source);
    ELSE
        PERFORM etl.lock_relation(p_config.source, false);
    END IF;
    PERFORM etl.validate_relations(p_config);
    p_columns := etl.load_columns(p_config);
    CALL etl.load_step(p_steps, p_tag, 'prepare');
    SELECT * INTO p_state FROM etl.table_state WHERE id = p_config.id;
    INSERT INTO etl.run_log (id, profile, direction, started_at, status)
    VALUES (p_config.id, p_config.profile, p_config.direction, p_started, 'running')
    RETURNING run_id INTO p_run_id;
END;
$$;

CREATE OR REPLACE PROCEDURE etl.begin_load(
    p_config etl.table_config, p_started timestamptz,
    OUT p_columns text, OUT p_state etl.table_state, OUT p_run_id bigint
)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_steps jsonb;
BEGIN
    CALL etl.begin_load(v_steps, NULL, p_config, p_started, p_columns, p_state, p_run_id);
END;
$$;

-- Счётчики задаёт ветка загрузки. Отсутствие результата не равнозначно нулю.
CREATE OR REPLACE PROCEDURE etl.finish_load(
    INOUT p_steps jsonb, p_tag text, p_id text, p_run_id bigint, p_result etl.load_result
)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_finished timestamptz;
BEGIN
    IF num_nulls(p_result.inserted, p_result.updated, p_result.deleted, p_result.new_versions) > 0 THEN
        RAISE EXCEPTION 'Запуск %: не заданы все счётчики загрузки', p_run_id;
    END IF;

    INSERT INTO etl.table_state AS s (id, last_run_id, updated_at, last_load_id)
    VALUES (p_id, p_run_id, clock_timestamp(), p_result.load_id_candidate)
    ON CONFLICT (id) DO UPDATE SET last_run_id = excluded.last_run_id, updated_at = excluded.updated_at,
                                   last_load_id = coalesce(excluded.last_load_id, s.last_load_id);
    IF p_result.watermark_candidate IS NOT NULL THEN
        UPDATE etl.table_state
           SET last_watermark = p_result.watermark_candidate
         WHERE id = p_id AND (last_watermark IS NULL OR last_watermark < p_result.watermark_candidate);
    END IF;

    v_finished := clock_timestamp();
    UPDATE etl.run_log
       SET status = 'ok', finished_at = v_finished,
           steps = jsonb_set(p_steps, '{-1,end_us}',
                             to_jsonb((extract(epoch FROM v_finished) * 1000000)::bigint)),
           inserted = p_result.inserted, updated = p_result.updated,
           deleted = p_result.deleted, new_versions = p_result.new_versions
     WHERE run_id = p_run_id AND id = p_id AND status = 'running';
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Поток %: нет активного запуска %', p_id, p_run_id;
    END IF;
END;
$$;

CREATE OR REPLACE PROCEDURE etl.finish_load(p_id text, p_run_id bigint, p_result etl.load_result)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_steps jsonb;
BEGIN
    CALL etl.finish_load(v_steps, NULL, p_id, p_run_id, p_result);
END;
$$;

-- Одна попытка в транзакции вызывающего. Успех сохраняет состояние и журнал,
-- ошибки валидации, чтения и DML уходят вызывающему для отката без подмены.
CREATE OR REPLACE PROCEDURE etl.load(
    p_id text, p_load_mode text DEFAULT NULL, p_delete_check text DEFAULT NULL,
    p_direction text DEFAULT NULL
)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
SET row_security = off AS $$
DECLARE
    v_started timestamptz := clock_timestamp();
    v_config etl.table_config;
    v_state etl.table_state;
    v_columns text;
    v_run_id bigint;
    v_result etl.load_result;
    v_remaining boolean;
    v_steps jsonb := '[]';
    v_saved text := current_setting('application_name');
    v_attempt bigint := (extract(epoch FROM statement_timestamp()) * 1000000)::bigint;
    v_tag text;
    v_visible boolean := false;
BEGIN
    -- Только диагностический сигнал. В split владелец не видит query_start
    -- исполнителя. Для проверки начала запроса резервируем один разделяемый
    -- ключ без ожидания. Два int отличают его от ключей bigint. Старшая
    -- часть вне пространства 4543564 общей цели. Истории в блокировках нет.
    BEGIN
        SELECT 'E2:' || left(md5(p_id || ':' || l.pid::text || ':' || l.virtualtransaction), 16)
               || ':' || v_attempt::text || ':'
        INTO v_tag
        FROM pg_locks l
        WHERE l.pid = pg_backend_pid() AND l.locktype = 'virtualxid' AND l.granted
          AND l.mode = 'ExclusiveLock' AND l.virtualxid = l.virtualtransaction;
        IF v_tag IS NOT NULL AND (
            (SELECT role_mode = 'single' FROM etl.core_version WHERE singleton)
            OR pg_try_advisory_xact_lock_shared(
                (1000000000 + (v_attempt >> 31))::int, (v_attempt & 2147483647)::int)
        ) THEN
            LOCK TABLE ONLY etl.load_activity IN SHARE MODE NOWAIT;
            v_visible := true;
        END IF;
    EXCEPTION WHEN lock_not_available OR insufficient_privilege OR undefined_table THEN
        NULL;
    END;
    CALL etl.load_step(v_steps, v_tag, 'validate', false, v_started);
    -- Только в READ COMMITTED оператор после ожидания получит свежий снимок.
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'Поток %: требуется READ COMMITTED', p_id;
    END IF;
    -- Наши блокировки живут до завершения транзакции. Повторный CALL мог бы
    -- использовать снимок Oracle, открытый для другого приёмника.
    IF EXISTS (SELECT FROM pg_locks WHERE pid = pg_backend_pid() AND granted
               AND locktype = 'advisory' AND classid = 4543564 AND objsubid = 2) THEN
        RAISE EXCEPTION 'Поток %: только одна загрузка в транзакции', p_id USING ERRCODE = '25001';
    END IF;

    SELECT * INTO v_config FROM etl.table_config WHERE id = p_id;
    IF NOT FOUND OR NOT v_config.enabled THEN
        RAISE EXCEPTION 'Поток % не найден или отключён', p_id;
    END IF;
    IF (p_delete_check IN ('by_key_full', 'by_key_period')
        OR v_config.delete_check_mode IN ('by_key_full', 'by_key_period'))
       AND p_delete_check IS NOT NULL AND p_delete_check <> v_config.delete_check_mode THEN
        RAISE EXCEPTION 'Поток %: измените режим сверки при регистрации', p_id;
    END IF;
    v_config.direction := coalesce(p_direction, v_config.direction);
    v_config.load_mode := coalesce(p_load_mode, v_config.load_mode);
    v_config.delete_check_mode := coalesce(p_delete_check, v_config.delete_check_mode);

    -- Оверрайды меняют оси, но не профиль. Разрешаем только реализованные
    -- сочетания прямо в диспетчере, до блокировок и записи running.
    CASE
        WHEN v_config.direction IN ('oracle2pg', 'pg2oracle')
             AND (v_config.profile, v_config.load_mode, v_config.write_mode, v_config.delete_check_mode)
                 = ('State-replace', 'full', 'replace', 'none') THEN
            CALL etl.begin_load(v_steps, v_tag, v_config, v_started, v_columns, v_state, v_run_id);
            CALL etl.replace_snapshot(v_steps, v_tag, v_config, v_columns, v_run_id, v_result.deleted, v_result.inserted);
            v_result.updated := 0;
            v_result.new_versions := 0;
        WHEN v_config.direction IN ('oracle2pg', 'pg2oracle')
             AND (v_config.profile, v_config.load_mode, v_config.write_mode, v_config.delete_check_mode)
                 IN (('State-full', 'full', 'upsert', 'none'),
                     ('State-incremental', 'incremental', 'upsert', 'none'),
                     ('State-full', 'full', 'upsert', 'by_key_full'),
                     ('State-incremental', 'incremental', 'upsert', 'by_key_full'),
                     ('State-full', 'full', 'upsert', 'by_key_period'),
                     ('State-incremental', 'incremental', 'upsert', 'by_key_period')) THEN
            CALL etl.begin_load(v_steps, v_tag, v_config, v_started, v_columns, v_state, v_run_id);
            IF v_config.delete_check_mode <> 'none' THEN
                -- Исключаем смену режима и появление соседа после ожидания
                -- общей цели, включая прямые записи в конфигурацию.
                LOCK TABLE etl.table_config IN SHARE MODE;
                IF NOT EXISTS (SELECT FROM etl.table_config c
                               WHERE c.id = p_id AND to_jsonb(c) = to_jsonb(v_config)) THEN
                    RAISE EXCEPTION 'Поток %: конфигурация сверки изменилась', p_id;
                END IF;
                PERFORM etl.validate_relations(v_config);
            END IF;
            IF v_config.direction = 'oracle2pg' THEN
                CALL etl.upsert_pg(v_steps, v_tag, v_config, v_columns, v_run_id, v_state,
                                   v_result.inserted, v_result.updated, v_result.watermark_candidate);
            ELSE
                CALL etl.upsert_oracle(v_steps, v_tag, v_config, v_columns, v_run_id, v_state,
                                       v_result.inserted, v_result.updated, v_result.watermark_candidate);
            END IF;
            v_result.deleted := 0;
            IF v_config.delete_check_mode <> 'none' THEN
                IF v_result.inserted + v_result.updated = 0 THEN
                    CALL etl.load_step(v_steps, v_tag, 'verify');
                END IF;
                -- Число уже сверено с ROW_COUNT операции DELETE. Убеждаемся,
                -- что триггеры последующей записи не вернули прежние ключи.
                EXECUTE format('SELECT count(*) FROM pg_temp.%I', format('etl_missing_%s', v_run_id))
                    INTO v_result.deleted;
                IF v_result.deleted > 0 THEN
                    EXECUTE format('SELECT EXISTS (SELECT FROM ONLY %s JOIN pg_temp.%I USING (%s))',
                                   v_config.target, format('etl_missing_%s', v_run_id),
                                   (SELECT string_agg(format('%I', k), ', ') FROM unnest(v_config.key_cols) k))
                        INTO v_remaining;
                    IF v_remaining THEN
                        RAISE EXCEPTION 'Поток %: исчезнувшие ключи остались в приёмнике', p_id;
                    END IF;
                END IF;
            END IF;
            v_result.new_versions := 0;
        WHEN v_config.direction IN ('oracle2pg', 'pg2oracle')
             AND (v_config.profile, v_config.load_mode, v_config.write_mode, v_config.delete_check_mode)
                 = ('Event-append', 'incremental', 'append_only', 'none') THEN
            CALL etl.begin_load(v_steps, v_tag, v_config, v_started, v_columns, v_state, v_run_id);
            CALL etl.append_events(v_steps, v_tag, v_config, v_columns, v_run_id, v_state, v_result);
        WHEN v_config.direction = 'oracle2pg'
             AND (v_config.profile, v_config.load_mode, v_config.write_mode, v_config.delete_check_mode)
                 = ('History-diff', 'full', 'diff_append', 'by_hash') THEN
            CALL etl.begin_load(v_steps, v_tag, v_config, v_started, v_columns, v_state, v_run_id);
            CALL etl.append_history_diff(v_steps, v_tag, v_config, v_columns, v_run_id, v_state, v_result);
        WHEN v_config.direction = 'oracle2pg'
             AND (v_config.profile, v_config.load_mode, v_config.write_mode, v_config.delete_check_mode)
                 = ('History-generation', 'full', 'generation', 'generation') THEN
            CALL etl.begin_load(v_steps, v_tag, v_config, v_started, v_columns, v_state, v_run_id);
            CALL etl.append_history_generation(v_steps, v_tag, v_config, v_columns, v_run_id, v_state, v_result);
        ELSE
            RAISE EXCEPTION 'Поток %: неподдерживаемые параметры %, %, %, %, %',
                p_id, v_config.direction, v_config.profile, v_config.load_mode,
                v_config.write_mode, v_config.delete_check_mode;
    END CASE;
    CALL etl.load_step(v_steps, v_tag, 'finish');
    CALL etl.finish_load(v_steps, v_tag, p_id, v_run_id, v_result);
    -- После возврата из CALL клиент может долго не фиксировать транзакцию.
    -- При ошибке обе блокировки и локальную метку снимет откат.
    IF v_visible THEN
        LOCK TABLE ONLY etl.load_activity IN ROW SHARE MODE NOWAIT;
    END IF;
    PERFORM set_config('application_name', v_saved, true);
END;
$$;

-- В транзакции установки заменяем только прежнюю сигнатуру. С двумя
-- перегрузками и DEFAULT прежние вызовы стали бы неоднозначными.
DROP PROCEDURE IF EXISTS etl.log_load_error(text,timestamptz,text,text,text);

-- После отката или при неопределённом исходе фиксации вызывающая сторона
-- передаёт параметры попытки. Настройка к этому времени могла измениться.
CREATE OR REPLACE PROCEDURE etl.log_load_error(
    p_id text, p_started_at timestamptz, p_status text, p_error text,
    p_direction text DEFAULT NULL, p_profile text DEFAULT NULL
)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_count bigint := CASE WHEN p_status = 'error' THEN 0 END;
BEGIN
    IF p_status IS NULL OR p_status NOT IN ('error', 'unknown') OR nullif(p_error, '') IS NULL THEN
        RAISE EXCEPTION 'Поток %: требуются статус error/unknown и сообщение', p_id;
    END IF;
    INSERT INTO etl.run_log (id, profile, direction, started_at, finished_at, status, error,
                             inserted, updated, deleted, new_versions)
    SELECT p_id, coalesce(p_profile, c.profile), coalesce(p_direction, c.direction),
           p_started_at, clock_timestamp(),
           p_status, p_error, v_count, v_count, v_count, v_count
      FROM (VALUES (p_id)) AS attempt(id) LEFT JOIN etl.table_config c USING (id);
END;
$$;

-- 03_load_pg2oracle.sql SHA-256 795cd0cde6a34d343a25505269156d92d751b8024373395ce2d2072d7c8f96bf
    RAISE NOTICE '03_load_pg2oracle.sql';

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

-- 04_retention.sql SHA-256 88b2a063466b491eec7c12eb8b20332b5293133498e63a57cb388bfcf3aed6b6
    RAISE NOTICE '04_retention.sql';

-- Те же ограничения на оси действуют для отключённых соседей по OID.
CREATE OR REPLACE FUNCTION etl.retention_profile(p_config etl.table_config)
RETURNS boolean LANGUAGE sql IMMUTABLE SET search_path = pg_catalog, pg_temp AS $$
    SELECT p_config.direction = 'oracle2pg'
       AND p_config.write_mode = 'upsert'
       AND p_config.delete_check_mode IN ('none', 'by_key_full', 'by_key_period')
       AND (p_config.profile, p_config.load_mode) IN
           (('State-incremental', 'incremental'), ('State-full', 'full'))
$$;

-- Не передаём foreign table в lock_relation, где возможен EXPLAIN через FDW.
CREATE OR REPLACE FUNCTION etl.retention_target(p_target regclass)
RETURNS text LANGUAGE sql SET search_path = pg_catalog, pg_temp AS $$
    SELECT format('%I.%I', n.nspname, c.relname)
    FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE c.oid = p_target AND c.relkind = 'r' AND NOT c.relispartition
      AND n.nspname NOT IN ('etl', 'information_schema') AND n.nspname !~ '^pg_'
      AND NOT EXISTS (SELECT FROM pg_inherits WHERE inhparent = c.oid OR inhrelid = c.oid)
$$;

-- Момент задаёт только вызывающая функция ядра. UTC нужен и для вычитания
-- календарных компонентов скользящего интервала при смене зоны сеанса.
CREATE OR REPLACE FUNCTION etl.retention_bound(p_mode text, p_interval interval, p_start timestamptz)
RETURNS timestamptz LANGUAGE plpgsql STABLE
SET search_path = pg_catalog, pg_temp SET TimeZone = 'UTC' AS $$
DECLARE
    v_months int;
    v_local timestamp;
    v_bound timestamptz;
BEGIN
    IF p_mode IS NULL OR p_mode NOT IN ('rolling', 'calendar_month', 'calendar_year') THEN
        RAISE EXCEPTION 'неизвестный retention_mode %', p_mode USING CONSTRAINT = 'etl_retention_mode';
    END IF;
    IF p_interval IS NULL OR NOT isfinite(p_interval) OR p_interval <= interval '0' THEN
        RAISE EXCEPTION 'требуется конечный положительный retention_interval'
            USING CONSTRAINT = 'etl_retention_interval';
    END IF;
    IF p_mode = 'rolling' THEN
        v_bound := p_start - p_interval;
        IF NOT isfinite(v_bound) OR v_bound >= p_start THEN
            RAISE EXCEPTION 'retention_interval должен сдвигать порог в прошлое'
                USING CONSTRAINT = 'etl_retention_interval';
        END IF;
        RETURN v_bound;
    END IF;

    -- PostgreSQL хранит годы и месяцы вместе. Сравнение бинарных полей
    -- исключает дни и время, даже если их суммарное смещение равно нулю.
    v_months := extract(year FROM p_interval) * 12 + extract(month FROM p_interval);
    IF v_months <= 0 OR interval_send(p_interval) <> interval_send(make_interval(months => v_months))
       OR (p_mode = 'calendar_year' AND v_months % 12 <> 0) THEN
        RAISE EXCEPTION 'недопустимый retention_interval для %', p_mode
            USING CONSTRAINT = 'etl_retention_calendar';
    END IF;
    -- Текущий период уже входит в срок хранения.
    v_local := p_start AT TIME ZONE 'Europe/Moscow';
    IF p_mode = 'calendar_month' THEN
        v_local := date_trunc('month', v_local) - make_interval(months => v_months - 1);
    ELSE
        v_local := date_trunc('year', v_local) - make_interval(years => v_months / 12 - 1);
    END IF;
    v_bound := v_local AT TIME ZONE 'Europe/Moscow';
    IF NOT isfinite(v_bound) OR v_bound > p_start THEN
        RAISE EXCEPTION 'недопустимая календарная граница' USING CONSTRAINT = 'etl_retention_interval';
    END IF;
    RETURN v_bound;
END;
$$;

-- Одна проверка для предварительной сверки и каждой порции под блокировкой.
CREATE OR REPLACE FUNCTION etl.retention_column(p_config etl.table_config)
RETURNS pg_attribute LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_target regclass := p_config.target;
    v_column pg_attribute;
    v_select boolean := has_table_privilege(v_target, 'SELECT');
    v_delete boolean := has_table_privilege(v_target, 'DELETE');
    v_rls boolean := row_security_active(v_target);
BEGIN
    IF NOT v_select OR NOT v_delete OR v_rls THEN
        RAISE EXCEPTION 'нужны SELECT и DELETE без RLS, получено SELECT=%, DELETE=%, RLS=%',
            v_select, v_delete, v_rls
            USING CONSTRAINT = CASE WHEN NOT v_select THEN 'etl_retention_select'
                                    WHEN NOT v_delete THEN 'etl_retention_delete'
                                    ELSE 'etl_target_rls' END;
    END IF;
    IF EXISTS (SELECT FROM pg_rewrite WHERE ev_class = v_target AND ev_enabled <> 'D')
       OR EXISTS (SELECT FROM pg_trigger WHERE tgrelid = v_target AND NOT tgisinternal
                  AND tgenabled <> 'D' AND tgtype & 8 <> 0) THEN
        RAISE EXCEPTION 'правило или триггер DELETE на приёмнике' USING CONSTRAINT = 'etl_retention_trigger';
    END IF;
    -- Каскад может затронуть свежие строки той же таблицы за пределами LIMIT.
    IF EXISTS (SELECT FROM pg_constraint WHERE contype = 'f' AND confrelid = v_target
               AND confdeltype IN ('c', 'n', 'd')) THEN
        RAISE EXCEPTION 'входящий внешний ключ с изменением строк при DELETE'
            USING CONSTRAINT = 'etl_retention_cascade';
    END IF;

    SELECT * INTO v_column FROM pg_attribute
    WHERE attrelid = v_target AND attnum > 0 AND NOT attisdropped
      AND attname::text = p_config.retention_col;
    IF NOT FOUND OR v_column.atttypid NOT IN ('date'::regtype, 'timestamp'::regtype,
                                              'timestamptz'::regtype) THEN
        RAISE EXCEPTION 'недопустимая колонка retention_col %, ожидается date, timestamp или timestamptz, получено %',
            p_config.retention_col, coalesce(format_type(v_column.atttypid, v_column.atttypmod), 'нет колонки')
            USING CONSTRAINT = 'etl_retention_col';
    END IF;
    RETURN v_column;
END;
$$;

-- Одна порция на транзакцию. Возвращает порог UTC, маркер правила для
-- продолжения и число удалённых строк. Ошибка отменяет всю порцию.
CREATE OR REPLACE FUNCTION etl.retention_batch(
    p_id text, INOUT p_cutoff timestamptz, INOUT p_rule text DEFAULT NULL, OUT p_deleted bigint
)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
SET row_security = off SET TimeZone = 'UTC' SET DateStyle = 'ISO, YMD' SET IntervalStyle = 'postgres'
AS $$
DECLARE
    v_config etl.table_config;
    v_target regclass;
    v_name text;
    v_column pg_attribute;
    v_bound timestamptz;
    v_rule text;
    v_selected bigint;
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'требуется READ COMMITTED';
    END IF;
    IF EXISTS (SELECT FROM pg_locks WHERE pid = pg_backend_pid() AND granted
               AND locktype = 'advisory' AND classid = 4543564 AND objsubid = 2) THEN
        RAISE EXCEPTION 'только одна операция ETL в транзакции' USING ERRCODE = '25001';
    END IF;

    -- Не наследуем нечувствительную к регистру сортировку аргументов вызова.
    SELECT * INTO v_config FROM etl.table_config WHERE id = p_id COLLATE "default";
    IF NOT FOUND OR NOT v_config.enabled THEN
        RAISE EXCEPTION 'поток не найден или отключён';
    END IF;
    IF NOT etl.retention_profile(v_config) THEN
        RAISE EXCEPTION 'требуется профиль State-upsert oracle2pg';
    END IF;
    v_target := v_config.target;
    PERFORM pg_advisory_xact_lock(4543564, v_target::oid::int);

    -- Только после ожидания фиксируем правило. SHARE защищает и от появления
    -- нового соседа, которого ещё не было в исходном снимке.
    LOCK TABLE etl.table_config IN SHARE MODE;
    SELECT * INTO v_config FROM etl.table_config WHERE id = p_id COLLATE "default";
    -- Между порциями OID входит в уже принятое правило. Не берём второй
    -- ключ в той же транзакции, даже если новая цель сама по себе допустима.
    IF FOUND AND v_config.enabled AND v_config.target <> v_target AND p_rule IS NOT NULL THEN
        RAISE EXCEPTION 'изменилось правило хранения';
    END IF;
    IF NOT FOUND OR NOT v_config.enabled OR v_config.target <> v_target THEN
        RAISE EXCEPTION 'поток удалён, отключён или сменил приёмник';
    END IF;
    IF nullif(btrim(v_config.retention_col), '') IS NULL THEN
        RAISE EXCEPTION 'требуются retention_col и retention_interval';
    END IF;
    v_bound := etl.retention_bound(v_config.retention_mode, v_config.retention_interval,
                                   statement_timestamp());
    IF coalesce(v_config.retention_batch, 0) <= 0 THEN
        RAISE EXCEPTION 'требуется положительный retention_batch';
    END IF;

    -- Обычное сравнение интервалов приравнивает месяц к 30 дням.
    -- В бинарном представлении месяцы, дни и микросекунды независимы.
    IF EXISTS (
        SELECT FROM etl.table_config c WHERE c.target = v_target
          AND (NOT etl.retention_profile(c)
               OR ((c.retention_col IS NOT NULL OR c.retention_interval IS NOT NULL)
                   AND (c.retention_col IS DISTINCT FROM v_config.retention_col
                        OR c.retention_mode <> v_config.retention_mode
                        OR interval_send(c.retention_interval) IS DISTINCT FROM
                           interval_send(v_config.retention_interval))))
    ) THEN
        RAISE EXCEPTION 'несовместимые профили или правила общей цели';
    END IF;

    IF p_cutoff IS NULL AND p_rule IS NOT NULL THEN
        RAISE EXCEPTION 'маркер без порога';
    END IF;
    p_cutoff := coalesce(p_cutoff, v_bound);
    IF NOT isfinite(p_cutoff) OR p_cutoff > v_bound THEN
        RAISE EXCEPTION 'недопустимый порог хранения';
    END IF;

    IF etl.retention_target(v_target) IS NULL THEN
        RAISE EXCEPTION 'требуется обычный локальный приёмник без наследования';
    END IF;
    PERFORM etl.lock_relation(v_target, true);
    v_name := etl.retention_target(v_target);
    IF v_name IS NULL OR to_regclass(v_name) IS DISTINCT FROM v_target THEN
        RAISE EXCEPTION 'приёмник изменился при блокировке';
    END IF;
    v_column := etl.retention_column(v_config);
    v_rule := jsonb_build_array(p_id, v_config.direction, v_config.profile, v_config.load_mode,
        v_config.write_mode, v_config.delete_check_mode, v_target::oid, v_column.attname,
        v_column.attnum, v_column.atttypid, v_column.atttypmod,
        encode(interval_send(v_config.retention_interval), 'hex'), v_config.retention_batch,
        v_config.retention_mode)::text;
    IF p_rule IS NOT NULL AND p_rule COLLATE "C" <> v_rule THEN
        RAISE EXCEPTION 'изменилось правило хранения';
    END IF;
    p_rule := v_rule;

    -- Для локальных календарных значений переводим только параметр, чтобы
    -- сохранить индекс по колонке и время внутри дня при сравнении с date.
    EXECUTE format('
        WITH batch AS MATERIALIZED (
            SELECT t.ctid FROM ONLY %1$s t
            WHERE t.%2$I < %3$s
            ORDER BY t.%2$I, t.ctid LIMIT $2
        ), removed AS (
            DELETE FROM ONLY %1$s t USING batch b
            WHERE t.ctid = b.ctid AND t.tableoid = $3 RETURNING 1
        )
        SELECT (SELECT count(*) FROM batch), (SELECT count(*) FROM removed)',
        v_name, v_column.attname,
        CASE WHEN v_config.retention_mode <> 'rolling' AND v_column.atttypid <> 'timestamptz'::regtype
             THEN '($1 AT TIME ZONE ''Europe/Moscow'')' ELSE '$1' END)
    INTO v_selected, p_deleted USING p_cutoff, v_config.retention_batch, v_target::oid;
    IF p_deleted <> v_selected THEN
        RAISE EXCEPTION 'выбрано строк %, удалено %', v_selected, p_deleted;
    END IF;
EXCEPTION WHEN OTHERS THEN
    RAISE EXCEPTION 'Поток %: %', p_id, SQLERRM USING ERRCODE = SQLSTATE;
END;
$$;

-- Верхнеуровневый CALL в autocommit. Права на данные нужны только функции
-- порции. При ошибке уже зафиксированные порции остаются в силе.
CREATE OR REPLACE PROCEDURE etl.retention(p_id text)
LANGUAGE plpgsql SECURITY INVOKER AS $$
DECLARE
    v_cutoff timestamptz;
    v_rule text;
    v_batch_cutoff timestamptz;
    v_batch_rule text;
    v_deleted bigint;
BEGIN
    LOOP
        SELECT b.p_cutoff, b.p_rule, b.p_deleted
        INTO STRICT v_batch_cutoff, v_batch_rule, v_deleted
        FROM etl.retention_batch(p_id, v_cutoff, v_rule) AS b;

        IF v_cutoff IS NULL THEN
            v_cutoff := v_batch_cutoff;
            v_rule := v_batch_rule;
        ELSIF v_batch_cutoff IS DISTINCT FROM v_cutoff
           OR v_batch_rule COLLATE "C" IS DISTINCT FROM v_rule THEN
            RAISE EXCEPTION 'Поток %: изменился порог или правило хранения', p_id;
        END IF;

        -- Даже пустая цель должна выявить вызов внутри явного BEGIN.
        COMMIT;
        EXIT WHEN v_deleted = 0;
    END LOOP;
END;
$$;

-- Права применяем ко всему ядру после последнего CREATE OR REPLACE и до
-- общего COMMIT. Настройки ALTER DEFAULT PRIVILEGES владельца не меняем.
CREATE PROCEDURE pg_temp.etl_apply_privileges(p_runner text) LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp AS $privileges$
DECLARE
    v_owner oid := (SELECT oid FROM pg_roles WHERE rolname = current_user);
    v_runner oid := (SELECT oid FROM pg_roles WHERE rolname = p_runner);
    v_schema oid := 'etl'::regnamespace;
    v_api regprocedure[] := ARRAY[
        'etl.load(text,text,text,text)', 'etl.retention(text)',
        'etl.retention_batch(text,timestamptz,text)',
        'etl.log_load_error(text,timestamptz,text,text,text,text)'
    ]::regprocedure[];
    v_versions oid[] := ARRAY['etl.core_version'::regclass, 'etl.schema_migrations'::regclass];
    v_monitoring oid[] := ARRAY['etl.load_activity'::regclass, 'etl.active_loads'::regclass,
                               'etl.load_progress'::regclass, 'etl.load_step_history'::regclass];
    v_monitoring_routines regprocedure[] := pg_temp.etl_step_procedures() ||
        ARRAY['etl.load_step_codes()', 'etl.sample_loads()']::regprocedure[];
    v_role record;
    v_proc regprocedure;
    v_type name;
    v_table regclass;
    v_change boolean;
    v_retired text;
BEGIN
    IF v_runner IS NULL OR NOT EXISTS (SELECT FROM pg_namespace WHERE oid = v_schema AND nspowner = v_owner)
       OR EXISTS (SELECT FROM pg_class WHERE relnamespace = v_schema AND relowner <> v_owner)
       OR EXISTS (SELECT FROM pg_proc WHERE pronamespace = v_schema AND proowner <> v_owner)
       OR EXISTS (SELECT FROM pg_type WHERE typnamespace = v_schema AND typowner <> v_owner) THEN
        RAISE EXCEPTION 'Проверьте исполнителя % и владение объектами схемы etl ролью %', p_runner, current_user;
    END IF;
    SELECT (owner_role, runner_role) IS DISTINCT FROM (current_user::text, p_runner),
           CASE WHEN role_mode = 'split' AND runner_role NOT IN (p_runner, current_user::text) THEN runner_role END
    INTO STRICT v_change, v_retired FROM etl.core_version WHERE singleton;
    -- У прежнего исполнителя отзываем только штатные выдачи. Остальные
    -- привилегии, в том числе через группы, должны пройти проверку ниже.
    IF v_retired IS NOT NULL THEN
        EXECUTE format('REVOKE USAGE ON SCHEMA etl FROM %I', v_retired);
        FOREACH v_proc IN ARRAY v_api LOOP
            EXECUTE format('REVOKE EXECUTE ON ROUTINE %s FROM %I', v_proc, v_retired);
        END LOOP;
    END IF;
    -- У готовой схемы проверенные права владельца могли идти через PUBLIC.
    -- Сохраняем их при закрытии схемы, в том числе для повторной установки.
    GRANT USAGE, CREATE ON SCHEMA etl TO CURRENT_USER;
    REVOKE ALL ON SCHEMA etl FROM PUBLIC;
    REVOKE ALL ON ALL TABLES IN SCHEMA etl FROM PUBLIC;
    REVOKE ALL ON ALL SEQUENCES IN SCHEMA etl FROM PUBLIC;
    REVOKE EXECUTE ON ALL ROUTINES IN SCHEMA etl FROM PUBLIC;

    IF v_owner <> v_runner THEN
        -- При назначении нового исполнителя не стираем его прежние права.
        -- В обычном init по-прежнему устраняем прямые лишние выдачи.
        IF NOT v_change THEN
            EXECUTE format('REVOKE CREATE ON SCHEMA etl FROM %I', p_runner);
            EXECUTE format('REVOKE GRANT OPTION FOR USAGE ON SCHEMA etl FROM %I', p_runner);
            EXECUTE format('REVOKE ALL ON ALL TABLES IN SCHEMA etl FROM %I', p_runner);
            EXECUTE format('REVOKE ALL ON ALL SEQUENCES IN SCHEMA etl FROM %I', p_runner);
            EXECUTE format('REVOKE GRANT OPTION FOR EXECUTE ON ALL ROUTINES IN SCHEMA etl FROM %I', p_runner);
            -- На штатных вызовах не меняем порядок ACL при сторонних выдачах.
            FOR v_proc IN
                SELECT p.oid FROM pg_proc p WHERE p.pronamespace = v_schema AND p.oid <> ALL(v_api)
                  AND EXISTS (SELECT FROM aclexplode(p.proacl) a WHERE a.grantee = v_runner)
            LOOP
                EXECUTE format('REVOKE EXECUTE ON ROUTINE %s FROM %I', v_proc, p_runner);
            END LOOP;
        END IF;
        EXECUTE format('GRANT USAGE ON SCHEMA etl TO %I', p_runner);
        FOREACH v_proc IN ARRAY v_api LOOP
            EXECUTE format('GRANT EXECUTE ON ROUTINE %s TO %I', v_proc, p_runner);
        END LOOP;
    ELSE
        GRANT ALL ON ALL TABLES IN SCHEMA etl TO CURRENT_USER;
        GRANT ALL ON ALL SEQUENCES IN SCHEMA etl TO CURRENT_USER;
        GRANT EXECUTE ON ALL ROUTINES IN SCHEMA etl TO CURRENT_USER;
    END IF;
    -- Отдельный тип load_result и типы строк таблиц и представлений имеют
    -- собственные права. Массивы используют права соответствующего элемента.
    FOR v_type IN SELECT typname FROM pg_type WHERE typnamespace = v_schema AND typtype = 'c' LOOP
        EXECUTE format('REVOKE USAGE ON TYPE etl.%I FROM PUBLIC', v_type);
        IF v_owner <> v_runner AND NOT v_change THEN
            EXECUTE format('REVOKE USAGE ON TYPE etl.%I FROM %I', v_type, p_runner);
        ELSIF v_owner = v_runner THEN
            EXECUTE format('GRANT USAGE ON TYPE etl.%I TO CURRENT_USER', v_type);
        END IF;
    END LOOP;

    -- Права других ролей не отзываем. При конфликте с защитой истории
    -- откатываем установку целиком, в том числе выдачи по умолчанию.
    IF EXISTS (
        SELECT FROM (
            SELECT relacl AS acl FROM pg_class WHERE oid = ANY(v_versions)
            UNION ALL
            SELECT attacl FROM pg_attribute WHERE attrelid = ANY(v_versions)
        ) g, aclexplode(g.acl) a
        WHERE a.grantee <> v_owner AND a.privilege_type <> 'SELECT'
    ) THEN
        RAISE EXCEPTION 'Посторонней роли разрешён доступ к таблицам версий ETL с правом изменения'
            USING HINT = 'Проверьте права на таблицы и колонки и ALTER DEFAULT PRIVILEGES.';
    END IF;

    -- ALTER DEFAULT PRIVILEGES может открыть новые объекты даже без GRANT
    -- в установщике. Сторонние выдачи не снимаем, откатываем установку.
    IF EXISTS (
        SELECT FROM (
            SELECT relacl AS acl FROM pg_class WHERE oid = ANY(v_monitoring)
            UNION ALL SELECT attacl FROM pg_attribute WHERE attrelid = ANY(v_monitoring)
            UNION ALL SELECT typacl FROM pg_type WHERE typrelid = ANY(v_monitoring)
            UNION ALL SELECT proacl FROM pg_proc WHERE oid = ANY(v_monitoring_routines)
        ) g, aclexplode(g.acl) a
        WHERE a.grantee <> v_owner
    ) THEN
        RAISE EXCEPTION 'Объекты мониторинга загрузки доступны посторонней роли'
            USING HINT = 'Проверьте права на объекты и колонки и ALTER DEFAULT PRIVILEGES.';
    END IF;

    -- ADMIN OPTION может прийти через INHERIT без SET. Дальше исполнитель
    -- сможет выдать себе новую роль и продолжить переходы через SET ROLE.
    FOR v_role IN
        WITH RECURSIVE reachable(oid, active) AS (
            SELECT oid, oid = v_runner FROM pg_roles
            WHERE (oid = v_runner AND oid <> v_owner) OR rolname = v_retired
            UNION
            SELECT m.roleid, r.active FROM pg_auth_members m JOIN reachable r
              ON (m.member = r.oid AND m.set_option)
              OR (m.admin_option AND pg_has_role(r.oid, m.member, 'USAGE'))
        )
        SELECT oid, rolname, active FROM pg_roles JOIN reachable USING (oid)
        UNION ALL SELECT 0::oid, 'PUBLIC'::name, false
    LOOP
        IF pg_has_role(v_role.oid, v_owner, 'USAGE') OR EXISTS (
            SELECT FROM pg_roles WHERE rolname IN (
                'pg_read_all_data', 'pg_write_all_data', 'pg_maintain',
                'pg_read_server_files', 'pg_write_server_files', 'pg_execute_server_program'
            ) AND pg_has_role(v_role.oid, oid, 'USAGE')
        ) THEN
            RAISE EXCEPTION 'Роли % доступна роль владельца или привилегированная роль PostgreSQL', v_role.rolname;
        END IF;
        IF has_schema_privilege(v_role.oid, v_schema, 'CREATE,USAGE WITH GRANT OPTION')
           OR (NOT v_role.active AND has_schema_privilege(v_role.oid, v_schema, 'USAGE')) THEN
            RAISE EXCEPTION 'У роли % остались лишние права на схему etl', v_role.rolname;
        END IF;
        SELECT oid INTO v_table FROM pg_class
        WHERE relnamespace = v_schema AND relkind IN ('r','v','p','f','m') AND (
            has_table_privilege(v_role.oid, oid, 'DELETE,TRUNCATE,TRIGGER,MAINTAIN')
            OR has_any_column_privilege(v_role.oid, oid, 'SELECT,INSERT,UPDATE,REFERENCES')
        ) LIMIT 1;
        IF v_table = ANY(v_versions) THEN
            RAISE EXCEPTION 'У роли % остался доступ к таблицам версий ETL', v_role.rolname;
        ELSIF v_table IS NOT NULL THEN
            RAISE EXCEPTION 'У роли % остался доступ к %', v_role.rolname, v_table;
        END IF;
        -- Планировщик может проверить права раньше фильтра по relkind.
        -- Передаём функции только OID из каталога последовательностей.
        IF EXISTS (SELECT FROM pg_sequence s JOIN pg_class c ON c.oid = s.seqrelid
                   WHERE c.relnamespace = v_schema
                     AND has_sequence_privilege(v_role.oid, s.seqrelid, 'SELECT,UPDATE,USAGE'))
           OR EXISTS (SELECT FROM pg_type WHERE typnamespace = v_schema
                      AND has_type_privilege(v_role.oid, oid, 'USAGE')) THEN
            RAISE EXCEPTION 'У роли % остался доступ к последовательности или типу etl', v_role.rolname;
        END IF;
        SELECT oid INTO v_proc FROM pg_proc WHERE pronamespace = v_schema
          AND has_function_privilege(v_role.oid, oid, 'EXECUTE')
          AND (NOT v_role.active OR oid <> ALL(v_api)
               OR has_function_privilege(v_role.oid, oid, 'EXECUTE WITH GRANT OPTION')) LIMIT 1;
        IF v_proc IS NOT NULL THEN
            RAISE EXCEPTION 'У роли % осталось EXECUTE на %. Проверьте членство в ролях.', v_role.rolname, v_proc;
        END IF;
    END LOOP;
    IF v_change THEN
        -- При смене только исполнителя передача владения не нужна. Но даже
        -- тогда его логин с SET без INHERIT может сделать ранее разрешённое
        -- представление недоступным по правилу validate_local_view.
        IF v_owner <> v_runner AND EXISTS (
            SELECT FROM etl.table_config f
            JOIN pg_class c ON c.oid = f.source AND c.relkind IN ('v','m')
            JOIN pg_namespace n ON n.oid = c.relnamespace
            CROSS JOIN pg_roles a
            WHERE f.direction = 'pg2oracle' AND NOT a.rolsuper
              AND pg_has_role(a.oid, v_runner, 'MEMBER')
              AND pg_has_role(a.oid, n.nspowner, 'MEMBER')
        ) THEN
            RAISE EXCEPTION 'Исполнитель % или его логин входит в роль владельца схемы представления', p_runner;
        END IF;
        UPDATE etl.core_version SET role_mode = CASE WHEN v_owner = v_runner THEN 'single' ELSE 'split' END,
            owner_role = current_user, runner_role = p_runner WHERE singleton;
    END IF;
END;
$privileges$;

CALL pg_temp.etl_apply_privileges(v_etl_runner);

DROP PROCEDURE pg_temp.etl_apply_privileges(text);

DROP FUNCTION pg_temp.etl_step_procedures();

    IF pg_catalog.current_setting('role') <> v_original_role THEN
        PERFORM pg_catalog.set_config('role', v_original_role, true);
    END IF;
    PERFORM pg_catalog.set_config('quote_all_identifiers', v_original_quote, true);
    PERFORM pg_catalog.set_config('search_path', v_original_path, true);
    RAISE NOTICE 'Установка ядра ETL в БД % выполнена', pg_catalog.current_database();
END;
$etl_install$;
