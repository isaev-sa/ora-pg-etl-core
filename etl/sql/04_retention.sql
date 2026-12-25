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

    -- После ожидания фиксируем состав соседей до конца порции. Прямой
    -- DML берёт встречную блокировку цели через etl.guard_config.
    PERFORM pg_advisory_xact_lock_shared(hashtextextended(p_id, 0));
    PERFORM pg_advisory_xact_lock_shared(4543565, v_target::oid::int);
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
    IF v_config.registered_route IS NOT NULL AND v_target IS DISTINCT FROM
        to_regclass(format('%I.%I', v_config.registered_route#>>'{target,0}', v_config.registered_route#>>'{target,1}')) THEN
        RAISE EXCEPTION 'Изменилось локальное имя приёмника' USING CONSTRAINT = 'etl_object_changed';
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
CREATE PROCEDURE pg_temp.etl_apply_privileges() LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp AS $privileges$
DECLARE
    v_owner oid := (SELECT oid FROM pg_roles WHERE rolname = current_user);
    v_protected oid[] := ARRAY['etl.core_version'::regclass, 'etl.schema_migrations'::regclass,
                               'etl.oracle_server_identity'::regclass, 'etl.oracle_bulk_targets'::regclass,
                               'etl.oracle_bulk_peers'::regclass];
    v_monitoring oid[] := ARRAY['etl.load_activity'::regclass, 'etl.active_loads'::regclass,
                               'etl.load_progress'::regclass, 'etl.load_step_history'::regclass];
    v_monitoring_routines regprocedure[] := pg_temp.etl_step_procedures() ||
        ARRAY['etl.load_step_codes()', 'etl.sample_loads()']::regprocedure[];
    v_type name;
BEGIN
    -- У готовой схемы проверенные права владельца могли идти через PUBLIC.
    -- Сохраняем их при закрытии схемы, в том числе для повторной установки.
    GRANT USAGE, CREATE ON SCHEMA etl TO CURRENT_USER;
    REVOKE ALL ON SCHEMA etl FROM PUBLIC;
    REVOKE ALL ON ALL TABLES IN SCHEMA etl FROM PUBLIC;
    REVOKE ALL ON ALL SEQUENCES IN SCHEMA etl FROM PUBLIC;
    REVOKE EXECUTE ON ALL ROUTINES IN SCHEMA etl FROM PUBLIC;

    GRANT ALL ON ALL TABLES IN SCHEMA etl TO CURRENT_USER;
    GRANT ALL ON ALL SEQUENCES IN SCHEMA etl TO CURRENT_USER;
    GRANT EXECUTE ON ALL ROUTINES IN SCHEMA etl TO CURRENT_USER;
    -- Отдельный тип load_result и типы строк таблиц и представлений имеют
    -- собственные права. Массивы используют права соответствующего элемента.
    FOR v_type IN SELECT typname FROM pg_type WHERE typnamespace = 'etl'::regnamespace AND typtype = 'c' LOOP
        EXECUTE format('REVOKE USAGE ON TYPE etl.%I FROM PUBLIC', v_type);
        EXECUTE format('GRANT USAGE ON TYPE etl.%I TO CURRENT_USER', v_type);
    END LOOP;

    -- Права других ролей не отзываем. При конфликте с защитой истории
    -- откатываем установку целиком, в том числе выдачи по умолчанию.
    IF EXISTS (
        SELECT FROM (
            SELECT relacl AS acl FROM pg_class WHERE oid = ANY(v_protected)
            UNION ALL
            SELECT attacl FROM pg_attribute WHERE attrelid = ANY(v_protected)
        ) g, aclexplode(g.acl) a
        WHERE a.grantee <> v_owner AND a.privilege_type <> 'SELECT'
    ) THEN
        RAISE EXCEPTION 'Посторонней роли разрешён доступ к таблицам версий или подтверждённых серверов и выделенных целей ETL с правом изменения'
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

    -- REVOKE на таблицы не должен оставлять доступ через отдельную колонку.
    IF EXISTS (SELECT FROM pg_attribute a JOIN pg_class c ON a.attrelid = c.oid,
                      aclexplode(a.attacl) g WHERE c.relnamespace = 'etl'::regnamespace AND g.grantee = 0) THEN
        RAISE EXCEPTION 'У PUBLIC остались права на колонки схемы etl';
    END IF;
END;
$privileges$;

DROP TABLE IF EXISTS etl.oracle_policy;
CALL pg_temp.etl_apply_privileges();
DROP PROCEDURE pg_temp.etl_apply_privileges();
DROP FUNCTION pg_temp.etl_step_procedures();

SELECT pg_catalog.set_config('quote_all_identifiers', :'etl_original_quote', true) AS etl_original_quote,
       pg_catalog.set_config('search_path', :'etl_original_path', true) AS etl_original_path \gset
