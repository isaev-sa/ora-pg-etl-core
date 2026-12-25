-- Блокировка охватывает и первую установку, когда таблиц для LOCK ещё нет.
-- Одноаргументный ключ отделён от двухаргументных блокировок загрузки.
DO $install_lock$
BEGIN
    IF NOT pg_catalog.pg_try_advisory_xact_lock(4543564::bigint) THEN
        RAISE EXCEPTION 'В БД % уже выполняется установка ядра ETL', pg_catalog.current_database();
    END IF;
END;
$install_lock$;

SELECT pg_catalog.current_setting('search_path') AS etl_original_path,
       pg_catalog.current_setting('quote_all_identifiers') AS etl_original_quote \gset
SET LOCAL quote_all_identifiers = off;
SET LOCAL search_path = pg_catalog, pg_temp;

SELECT :{?etl_owner} OR :{?etl_runner} OR :{?single_user_mode} OR :{?allow_role_change}
       AS etl_obsolete_roles \gset
\if :etl_obsolete_roles
    DO $$ BEGIN RAISE EXCEPTION
        'Параметры etl_owner, etl_runner, single_user_mode и allow_role_change запрещены';
    END $$;
\endif

DO $prepare$
DECLARE
    v_owner oid := (SELECT oid FROM pg_roles WHERE rolname = current_user AND rolcanlogin);
    v_schema oid := (SELECT oid FROM pg_namespace WHERE nspname = 'etl');
BEGIN
    IF session_user <> current_user OR v_owner IS NULL THEN
        RAISE EXCEPTION 'Подключитесь непосредственно под доверенным логином владельца ETL';
    END IF;
    IF NOT has_database_privilege(v_owner, current_database(), 'CONNECT')
       OR NOT has_database_privilege(v_owner, current_database(), 'TEMPORARY') THEN
        RAISE EXCEPTION 'Владельцу % требуются CONNECT и TEMPORARY на БД %', current_user, current_database();
    END IF;
    IF v_schema IS NULL THEN
        IF NOT has_database_privilege(v_owner, current_database(), 'CREATE') THEN
            RAISE EXCEPTION 'Для создания схемы etl требуется CREATE на БД %', current_database();
        END IF;
        CREATE SCHEMA etl;
    ELSIF NOT EXISTS (SELECT FROM pg_namespace WHERE oid = v_schema AND nspowner = v_owner)
       OR EXISTS (SELECT FROM pg_class WHERE relnamespace = v_schema AND relowner <> v_owner)
       OR EXISTS (SELECT FROM pg_proc WHERE pronamespace = v_schema AND proowner <> v_owner)
       OR EXISTS (SELECT FROM pg_type WHERE typnamespace = v_schema AND typowner <> v_owner) THEN
        RAISE EXCEPTION 'Проверьте владельца схемы etl и её объектов. Для split нужна отдельная чистая установка';
    ELSIF NOT has_schema_privilege(v_owner, v_schema, 'USAGE')
       OR NOT has_schema_privilege(v_owner, v_schema, 'CREATE') THEN
        RAISE EXCEPTION 'Владельцу % требуются USAGE и CREATE на схему etl', current_user;
    END IF;
END;
$prepare$;

\ir migrations/001_initial.sql
\ir migrations/002_delete_check.sql
\ir migrations/003_role_mode.sql
\ir migrations/004_load_steps.sql
\ir migrations/005_view_bindings.sql
\ir migrations/006_owner.sql
\ir migrations/007_registered_route.sql
\ir migrations/008_flow_locks.sql
\ir migrations/009_delete_check_strategy.sql
\ir migrations/010_oracle_bulk_delete.sql

-- Сигнатуры для проверки прав в 04 разрешаются после создания всех перегрузок.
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

-- Нормализуем вывод pg_get_expr и pg_get_constraintdef только на время
-- проверки. Настройки клиента восстанавливаются при выходе из процедуры.
CREATE PROCEDURE pg_temp.etl_migrate() LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp SET quote_all_identifiers = off AS $migrate$
DECLARE
    v_target_release constant text := '0.11.1';
    v_target_revision constant integer := 10;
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
    v_schema oid := 'etl'::regnamespace;
    v_schema_owner oid := (SELECT nspowner FROM pg_namespace WHERE oid = v_schema);
    v_bad_table text;
BEGIN
    IF to_regclass('etl.core_version') IS NULL AND to_regclass('etl.schema_migrations') IS NULL THEN
        -- Отсутствие версии само по себе не означает, что БД пуста.
        IF EXISTS (SELECT FROM pg_class WHERE relnamespace = v_schema)
           OR EXISTS (SELECT FROM pg_proc WHERE pronamespace = v_schema)
           OR EXISTS (SELECT FROM pg_type WHERE typnamespace = v_schema) THEN
            RAISE EXCEPTION 'Нельзя подтвердить владельца установки без версии. Нужна отдельная чистая установка';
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

    -- До ревизии 3 существовал только split. Отказываем до первой
    -- миграции, включая перенос привязок представлений в ревизии 5.
    IF v_revision BETWEEN 1 AND 2 THEN
        RAISE EXCEPTION 'Для split нужна отдельная чистая установка';
    ELSIF v_revision BETWEEN 3 AND 5 THEN
        IF NOT EXISTS (SELECT FROM etl.core_version WHERE role_mode = 'single'
            AND owner_role = current_user::text AND runner_role = current_user::text) THEN
            RAISE EXCEPTION 'Требуется single с текущим владельцем. Для split нужна отдельная чистая установка';
        END IF;
    ELSIF v_revision >= 6 THEN
        IF NOT EXISTS (SELECT FROM etl.core_version WHERE owner_role = current_user::text) THEN
            RAISE EXCEPTION 'Владелец в etl.core_version не совпадает с текущим логином';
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
        coalesce(v_release, 'новая установка'),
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
                CREATE TEMP TABLE etl_install_roles ON COMMIT DROP AS SELECT current_user::text AS runner_role;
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
         'delete_check_interval interval, delete_check_period_mode text NOT NULL DEFAULT ''rolling''::text, registered_route jsonb, ' ||
         'delete_check_strategy text NOT NULL DEFAULT ''batches''::text, oracle_bulk_delete boolean NOT NULL DEFAULT false', 'id'),
        ('oracle_bulk_targets', 'target oid NOT NULL, server_oid oid NOT NULL, endpoint_sha256 text NOT NULL, ' ||
         'system_name text NOT NULL, pdb_name text NOT NULL, remote_schema text NOT NULL, remote_table text NOT NULL, ' ||
         'mapping_oid oid NOT NULL, database_name text NOT NULL, oracle_user text NOT NULL, object_id bigint NOT NULL', 'target'),
        ('oracle_bulk_peers', 'bulk_target oid NOT NULL, peer_target oid NOT NULL, bulk_identity jsonb NOT NULL, peer_signature jsonb NOT NULL',
         'bulk_target, peer_target'),
        ('oracle_server_identity', 'server_name text NOT NULL, system_name text NOT NULL, ' ||
         'pdb_name text NOT NULL, endpoint_sha256 text NOT NULL', 'server_name'),
        ('oracle_policy', 'singleton boolean NOT NULL DEFAULT true, project_mode boolean NOT NULL, ' ||
         'read_servers text[] NOT NULL, write_servers text[] NOT NULL, filter_schemas text[] NOT NULL', 'singleton'),
        ('oracle_bindings', 'id text NOT NULL, target oid NOT NULL, server_name text NOT NULL, ' ||
         'remote_schema text NOT NULL, remote_table text NOT NULL, ' ||
         'view_source oid, view_schema text, view_name text', 'id'),
        ('table_state', 'id text NOT NULL, last_watermark timestamp without time zone, last_load_id bigint, ' ||
         'last_run_id bigint, updated_at timestamp with time zone NOT NULL DEFAULT now()', 'id'),
        ('row_state', 'id text NOT NULL, row_hash text NOT NULL, first_seen_load bigint, last_seen_load bigint', 'id, row_hash'),
        ('run_log', 'run_id bigint NOT NULL, id text, profile text, direction text, started_at timestamp with time zone, ' ||
         'finished_at timestamp with time zone, inserted bigint, updated bigint, deleted bigint, ' ||
         'new_versions bigint, status text, error text, steps jsonb', 'run_id'),
        ('load_activity', 'singleton boolean NOT NULL', 'singleton'),
        ('core_version', 'singleton boolean NOT NULL DEFAULT true, release_version text NOT NULL, ' ||
         'schema_revision integer NOT NULL, installed_at timestamp with time zone NOT NULL DEFAULT clock_timestamp(), ' ||
         'owner_role text NOT NULL', 'singleton'),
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
    IF NOT EXISTS (
        SELECT FROM pg_constraint k JOIN pg_index i ON i.indexrelid = k.conindid
        WHERE k.conrelid = 'etl.oracle_bulk_targets'::regclass AND k.contype = 'u'
          AND pg_get_constraintdef(k.oid) = 'UNIQUE (database_name, pdb_name, object_id)'
          AND i.indisvalid
    ) THEN
        RAISE EXCEPTION 'Несовместимая структура etl.oracle_bulk_targets';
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

    -- Установщик и все четыре файла psql выполняются в одной транзакции.
    -- Ошибка в следующих разделах откатывает также версию и историю.
    INSERT INTO etl.core_version AS c (release_version, schema_revision, owner_role)
    VALUES (v_target_release, v_target_revision, current_user)
    ON CONFLICT (singleton) DO UPDATE SET release_version = excluded.release_version,
        schema_revision = excluded.schema_revision, installed_at = excluded.installed_at
    WHERE (c.release_version, c.schema_revision) IS DISTINCT FROM
          (excluded.release_version, excluded.schema_revision);
END;
$migrate$;

CALL pg_temp.etl_migrate();
DROP PROCEDURE pg_temp.etl_migrate();
