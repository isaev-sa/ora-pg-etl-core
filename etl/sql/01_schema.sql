-- Блокировка охватывает и первую установку, когда таблиц для LOCK ещё нет.
-- Одноаргументный ключ отделён от двухаргументных блокировок загрузки.
DO $install_lock$
BEGIN
    IF NOT pg_catalog.pg_try_advisory_xact_lock(4543564::bigint) THEN
        RAISE EXCEPTION 'В БД % уже выполняется установка ядра ETL', current_database();
    END IF;
END;
$install_lock$;

-- Выполняется psql от администратора. Пароль входа задаёт только тестовый контур.
\if :{?etl_owner}
\else
  \set etl_owner etl_owner
\endif
\if :{?etl_runner}
\else
  \set etl_runner etl_runner
\endif

SELECT format('CREATE ROLE %I NOLOGIN', role_name)
FROM (VALUES (:'etl_owner'), (:'etl_runner')) AS roles(role_name)
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = role_name)
\gexec

CREATE SCHEMA IF NOT EXISTS etl AUTHORIZATION :"etl_owner";
SET ROLE :"etl_owner";
REVOKE ALL ON SCHEMA etl FROM PUBLIC;
GRANT USAGE ON SCHEMA etl TO :"etl_runner";
ALTER DEFAULT PRIVILEGES REVOKE EXECUTE ON ROUTINES FROM PUBLIC;

\ir migrations/001_initial.sql
\ir migrations/002_delete_check.sql

-- Нормализуем вывод pg_get_expr и pg_get_constraintdef только на время
-- проверки. Настройки клиента восстанавливаются при выходе из процедуры.
CREATE PROCEDURE pg_temp.etl_migrate(p_runner text) LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp SET quote_all_identifiers = off AS $migrate$
DECLARE
    v_target_release constant text := '0.3.0';
    v_target_revision constant integer := 2;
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
    v_legacy boolean;
    v_bad_table text;
BEGIN
    IF (SELECT nspowner FROM pg_namespace WHERE oid = v_schema) <> v_owner THEN
        RAISE EXCEPTION 'Схема etl принадлежит другому владельцу';
    END IF;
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
    ELSE
        IF (SELECT count(*) FROM pg_class WHERE relnamespace = v_schema
            AND relname IN ('core_version','schema_migrations')
            AND relowner = v_owner AND relkind = 'r') <> 2 THEN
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
            EXECUTE format('SELECT pg_temp.%I()', v_name);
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
         'new_versions bigint, status text, error text', 'run_id'),
        ('core_version', 'singleton boolean NOT NULL DEFAULT true, release_version text NOT NULL, ' ||
         'schema_revision integer NOT NULL, installed_at timestamp with time zone NOT NULL DEFAULT clock_timestamp()', 'singleton'),
        ('schema_migrations', 'revision integer NOT NULL, description text NOT NULL, release_version text NOT NULL, ' ||
         'checksum text NOT NULL, applied_at timestamp with time zone NOT NULL DEFAULT clock_timestamp()', 'revision')
    )
    SELECT e.rel INTO v_bad_table
    FROM expected e LEFT JOIN pg_class c ON c.relnamespace = 'etl'::regnamespace AND c.relname = e.rel
    WHERE c.oid IS NULL OR c.relkind <> 'r' OR pg_get_userbyid(c.relowner) <> current_user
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
    IF NOT EXISTS (SELECT FROM pg_constraint WHERE conrelid = 'etl.oracle_bindings'::regclass
                   AND contype = 'f' AND confrelid = 'etl.table_config'::regclass
                   AND conkey = ARRAY[1]::smallint[] AND confkey = ARRAY[1]::smallint[]
                   AND confdeltype = 'c' AND convalidated)
       OR NOT EXISTS (SELECT FROM pg_attribute WHERE attrelid = 'etl.run_log'::regclass
                      AND attname = 'run_id' AND attidentity = 'a')
       -- У переименованного запрета общего сервера может быть любое имя.
       OR (SELECT count(*) <> 1 OR NOT bool_and(pg_get_expr(conbin, conrelid) = 'singleton' AND convalidated)
           FROM pg_constraint WHERE conrelid = 'etl.oracle_policy'::regclass AND contype = 'c')
       OR NOT EXISTS (SELECT FROM pg_constraint WHERE conrelid = 'etl.core_version'::regclass
                      AND contype = 'c' AND pg_get_expr(conbin, conrelid) = 'singleton' AND convalidated) THEN
        RAISE EXCEPTION 'Несовместимые ограничения таблиц ядра ETL';
    END IF;

    EXECUTE format('REVOKE ALL ON ALL TABLES IN SCHEMA etl FROM PUBLIC, %I', p_runner);
    EXECUTE format('REVOKE ALL ON ALL SEQUENCES IN SCHEMA etl FROM PUBLIC, %I', p_runner);
    -- REVOKE не снимает права через членство, в том числе от ALTER DEFAULT PRIVILEGES.
    -- Чужие выдачи не меняем, без закрытой истории обновление небезопасно.
    IF EXISTS (
        SELECT FROM (VALUES (p_runner), ('public')) AS roles(who)
        CROSS JOIN (VALUES ('etl.core_version'::regclass), ('etl.schema_migrations'::regclass)) AS tables(rel)
        WHERE has_table_privilege(who, rel, 'DELETE,TRUNCATE,TRIGGER,MAINTAIN')
           OR has_any_column_privilege(who, rel, 'SELECT,INSERT,UPDATE,REFERENCES')
    ) THEN
        RAISE EXCEPTION 'У исполнителя или PUBLIC остался доступ к таблицам версий ETL'
            USING HINT = 'Проверьте членство в ролях, права на колонки и ALTER DEFAULT PRIVILEGES.';
    END IF;

    -- Установщик и все четыре файла psql выполняются в одной транзакции.
    -- Ошибка в следующих разделах откатывает также версию и историю.
    INSERT INTO etl.core_version AS c (release_version, schema_revision)
    VALUES (v_target_release, v_target_revision)
    ON CONFLICT (singleton) DO UPDATE SET release_version = excluded.release_version,
        schema_revision = excluded.schema_revision, installed_at = excluded.installed_at
    WHERE (c.release_version, c.schema_revision) IS DISTINCT FROM
          (excluded.release_version, excluded.schema_revision);
END;
$migrate$;

CALL pg_temp.etl_migrate(:'etl_runner'::text);
DROP PROCEDURE pg_temp.etl_migrate(text);
RESET ROLE;
