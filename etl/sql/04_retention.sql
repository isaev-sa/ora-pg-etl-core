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

CALL pg_temp.etl_apply_privileges(:'etl_runner'::text);
DROP PROCEDURE pg_temp.etl_apply_privileges(text);
DROP FUNCTION pg_temp.etl_step_procedures();

SELECT CASE WHEN pg_catalog.current_setting('role') <> :'etl_original_role'
            THEN pg_catalog.set_config('role', :'etl_original_role', true) END AS etl_original_role,
       pg_catalog.set_config('quote_all_identifiers', :'etl_original_quote', true) AS etl_original_quote,
       pg_catalog.set_config('search_path', :'etl_original_path', true) AS etl_original_path \gset
