SET ROLE :"etl_owner";

-- Имена сервера и доверенной схемы задаёт установщик, не вызывающая роль.
-- У фильтра должна быть хотя бы одна зависимость от таблицы и все они ведут
-- прямо к источникам настроенного сервера чтения.
CREATE OR REPLACE VIEW etl.oracle_sources AS
WITH sources AS (
    SELECT f.ftrelid AS oid
    FROM pg_foreign_table f
    JOIN pg_foreign_server s ON s.oid = f.ftserver
    JOIN pg_foreign_data_wrapper w ON w.oid = s.srvfdw
    WHERE w.fdwname = 'oracle_fdw' AND s.srvname = :'rs'
)
SELECT oid FROM sources
UNION ALL
SELECT c.oid
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
JOIN pg_rewrite r ON r.ev_class = c.oid AND r.rulename = '_RETURN'
JOIN pg_depend d ON d.classid = 'pg_rewrite'::regclass AND d.objid = r.oid
                AND d.refclassid = 'pg_class'::regclass AND d.refobjid <> c.oid
LEFT JOIN sources s ON s.oid = d.refobjid
WHERE c.relkind = 'v' AND n.nspname = :'filt'
GROUP BY c.oid HAVING bool_and(s.oid IS NOT NULL);

-- Проверяем объекты и перед ожиданием, и под блокировками после него.
CREATE OR REPLACE FUNCTION etl.validate_relations(p_config etl.table_config)
RETURNS void LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF p_config.direction = 'oracle2pg' THEN
        IF NOT EXISTS (SELECT FROM pg_class WHERE oid = p_config.target AND relkind = 'r')
           OR NOT EXISTS (SELECT FROM etl.oracle_sources WHERE oid = p_config.source) THEN
            RAISE EXCEPTION 'Поток %: ожидаются источник oracle_fdw и локальный приёмник', p_config.id;
        END IF;
    ELSE
        PERFORM etl.validate_pg2oracle(p_config);
    END IF;
    IF EXISTS (SELECT FROM pg_inherits WHERE inhparent = p_config.target) THEN
        RAISE EXCEPTION 'Поток %: приёмник с наследованием не поддерживается', p_config.id;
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

-- Переносимые поля в порядке load_cols, по умолчанию в порядке приёмника.
-- В динамический SQL попадают только имена из каталога, каждое экранировано отдельно.
CREATE OR REPLACE FUNCTION etl.load_columns(p_config etl.table_config)
RETURNS text LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_columns text;
    v_count int;
    v_keys smallint[];
    v_usable boolean;
BEGIN
    IF array_ndims(p_config.load_cols) > 1 THEN
        RAISE EXCEPTION 'Поток %: ожидается одномерный load_cols', p_config.id;
    END IF;
    -- Каждое имя встречается в проекции ровно один раз. Номера ключевых
    -- колонок собираем из того же пересечения, до экранирования имён.
    SELECT string_agg(format('%I', t.attname), ', ' ORDER BY
               array_position(p_config.load_cols, t.attname::text), t.attnum),
           count(*), array_agg(t.attnum) FILTER (WHERE t.attname::text = ANY(p_config.key_cols))
      INTO v_columns, v_count, v_keys
      FROM pg_attribute t
      JOIN pg_attribute s ON s.attrelid = p_config.source AND s.attname = t.attname
     WHERE t.attrelid = p_config.target
       AND t.attnum > 0 AND NOT t.attisdropped AND s.attnum > 0 AND NOT s.attisdropped
       AND CASE WHEN p_config.load_cols IS NULL
                THEN t.attname NOT IN ('load_id', 'loaded_at', 'row_hash')
                ELSE t.attname::text = ANY(p_config.load_cols) END;

    IF v_count = 0 OR v_count <> cardinality(p_config.load_cols) THEN
        RAISE EXCEPTION 'Поток %: нет общих колонок, повтор или неизвестная колонка в load_cols (%)',
            p_config.id, p_config.load_cols;
    END IF;
    IF p_config.write_mode = 'upsert' THEN
        IF array_ndims(p_config.key_cols) IS DISTINCT FROM 1 OR v_keys IS NULL
           OR cardinality(v_keys) <> cardinality(p_config.key_cols) THEN
            RAISE EXCEPTION 'Поток %: требуется непустой список key_cols из переносимых колонок без NULL и повторов, получено %',
                p_config.id, p_config.key_cols;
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
                    p_config.id, p_config.target, p_config.key_cols;
            END IF;
        END IF;
    END IF;
    RETURN v_columns;
END;
$$;
REVOKE EXECUTE ON FUNCTION etl.load_columns(etl.table_config) FROM :"etl_runner";

-- Один путь замены для обоих направлений. Никогда не переиспользуем
-- временную таблицу вызывающей роли.
CREATE OR REPLACE PROCEDURE etl.replace_snapshot(
    p_config etl.table_config, p_columns text, p_run_id bigint,
    OUT p_deleted bigint, OUT p_inserted bigint
)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    v_stage text := format('etl_snapshot_%s', p_run_id);
    v_source text;
    v_target text;
    v_expected bigint;
    v_mismatch boolean;
    v_column name;
BEGIN
    SELECT format('%I.%I', n.nspname, c.relname) INTO STRICT v_source
    FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.oid = p_config.source;
    SELECT format('%I.%I', n.nspname, c.relname) INTO STRICT v_target
    FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.oid = p_config.target;

    EXECUTE format('CREATE TEMP TABLE %I ON COMMIT DROP AS SELECT %s FROM %s',
                   v_stage, p_columns, v_source);
    GET DIAGNOSTICS v_expected = ROW_COUNT;
    IF p_config.direction = 'pg2oracle' THEN
        -- Oracle преобразует пустую строку в NULL. Пробелы сохраняют значение.
        FOR v_column IN
            SELECT a.attname FROM pg_attribute a JOIN pg_type t ON t.oid = a.atttypid
            WHERE a.attrelid = format('pg_temp.%I', v_stage)::regclass AND a.attnum > 0
              AND t.typcategory = 'S'
        LOOP
            EXECUTE format('SELECT EXISTS (SELECT FROM pg_temp.%I WHERE octet_length(%I) = 0)',
                           v_stage, v_column) INTO v_mismatch;
            IF v_mismatch THEN
                RAISE EXCEPTION 'Поток %: пустая строка в колонке % не представима в Oracle',
                    p_config.id, v_column;
            END IF;
        END LOOP;
    END IF;

    -- Отложенный триггер может изменить данные после сверки. Правила могут
    -- перенаправить запись в другой объект, минуя блокировку приёмника.
    IF EXISTS (SELECT FROM pg_trigger WHERE tgrelid = p_config.target
               AND tgdeferrable AND NOT tgisinternal AND tgenabled <> 'D')
       OR EXISTS (SELECT FROM pg_rewrite WHERE ev_class = p_config.target
                  AND ev_type IN ('3','4') AND ev_enabled <> 'D') THEN
        RAISE EXCEPTION 'Поток %: отложенный триггер или правило записи на приёмнике', p_config.id;
    END IF;
    IF to_regclass(v_source) IS DISTINCT FROM p_config.source
       OR to_regclass(v_target) IS DISTINCT FROM p_config.target THEN
        RAISE EXCEPTION 'Поток %: изменилось имя источника или приёмника', p_config.id;
    END IF;
    EXECUTE format('DELETE FROM ONLY %s', v_target);
    GET DIAGNOSTICS p_deleted = ROW_COUNT;
    EXECUTE format('SELECT EXISTS (SELECT FROM ONLY %s)', v_target) INTO v_mismatch;
    IF v_mismatch THEN
        RAISE EXCEPTION 'Поток %: после DELETE в приёмнике остались строки', p_config.id;
    END IF;
    EXECUTE format('INSERT INTO %s (%s) SELECT %s FROM pg_temp.%I',
                   v_target, p_columns, p_columns, v_stage);
    GET DIAGNOSTICS p_inserted = ROW_COUNT;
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

-- NULL в кандидате означает, что профиль не продвигает watermark.
DO $$
BEGIN
    IF to_regtype('etl.load_result') IS NULL THEN
        CREATE TYPE etl.load_result AS (
            inserted bigint, updated bigint, deleted bigint, new_versions bigint,
            watermark_candidate timestamp
        );
    END IF;
END;
$$;
REVOKE USAGE ON TYPE etl.load_result FROM PUBLIC;

-- Все ветки получают колонки и состояние только после ожидания общей цели.
CREATE OR REPLACE PROCEDURE etl.begin_load(
    p_config etl.table_config, p_started timestamptz,
    OUT p_columns text, OUT p_state etl.table_state, OUT p_run_id bigint
)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    PERFORM etl.validate_relations(p_config);
    PERFORM etl.load_columns(p_config);

    -- Первый ключ резервирует пространство ETL, второй содержит OID общей таблицы.
    PERFORM pg_advisory_xact_lock(4543564, p_config.target::oid::int);
    -- Откат к SAVEPOINT снимает блокировки PostgreSQL, но может оставить
    -- прежний снимок oracle_fdw. Закрываем старые соединения или получаем
    -- отказ расширения при незавершённой записи в Oracle.
    PERFORM public.oracle_close_connections();
    PERFORM etl.lock_relation(p_config.target, true);
    PERFORM etl.lock_relation(p_config.source, false);
    PERFORM etl.validate_relations(p_config);
    p_columns := etl.load_columns(p_config);
    SELECT * INTO p_state FROM etl.table_state WHERE id = p_config.id;
    INSERT INTO etl.run_log (id, profile, direction, started_at, status)
    VALUES (p_config.id, p_config.profile, p_config.direction, p_started, 'running')
    RETURNING run_id INTO p_run_id;
END;
$$;

-- Счётчики задаёт ветка загрузки. Отсутствие результата не равнозначно нулю.
CREATE OR REPLACE PROCEDURE etl.finish_load(p_id text, p_run_id bigint, p_result etl.load_result)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF num_nulls(p_result.inserted, p_result.updated, p_result.deleted, p_result.new_versions) > 0 THEN
        RAISE EXCEPTION 'Запуск %: не заданы все счётчики загрузки', p_run_id;
    END IF;

    INSERT INTO etl.table_state (id, last_run_id, updated_at)
    VALUES (p_id, p_run_id, clock_timestamp())
    ON CONFLICT (id) DO UPDATE SET last_run_id = excluded.last_run_id, updated_at = excluded.updated_at;
    IF p_result.watermark_candidate IS NOT NULL THEN
        UPDATE etl.table_state
           SET last_watermark = p_result.watermark_candidate
         WHERE id = p_id AND (last_watermark IS NULL OR last_watermark < p_result.watermark_candidate);
    END IF;

    UPDATE etl.run_log
       SET status = 'ok', finished_at = clock_timestamp(),
           inserted = p_result.inserted, updated = p_result.updated,
           deleted = p_result.deleted, new_versions = p_result.new_versions
     WHERE run_id = p_run_id AND id = p_id AND status = 'running';
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Поток %: нет активного запуска %', p_id, p_run_id;
    END IF;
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
BEGIN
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
    v_config.direction := coalesce(p_direction, v_config.direction);
    v_config.load_mode := coalesce(p_load_mode, v_config.load_mode);
    v_config.delete_check_mode := coalesce(p_delete_check, v_config.delete_check_mode);

    -- Оверрайды меняют оси, но не профиль. Разрешаем только реализованные
    -- сочетания прямо в диспетчере, до блокировок и записи running.
    CASE
        WHEN v_config.direction IN ('oracle2pg', 'pg2oracle')
             AND (v_config.profile, v_config.load_mode, v_config.write_mode, v_config.delete_check_mode)
                 = ('State-replace', 'full', 'replace', 'none') THEN
            CALL etl.begin_load(v_config, v_started, v_columns, v_state, v_run_id);
            CALL etl.replace_snapshot(v_config, v_columns, v_run_id, v_result.deleted, v_result.inserted);
            v_result.updated := 0;
            v_result.new_versions := 0;
        ELSE
            RAISE EXCEPTION 'Поток %: неподдерживаемые параметры %, %, %, %, %',
                p_id, v_config.direction, v_config.profile, v_config.load_mode,
                v_config.write_mode, v_config.delete_check_mode;
    END CASE;
    CALL etl.finish_load(p_id, v_run_id, v_result);
END;
$$;

-- Вызывается отдельно после отката либо при неопределённом исходе фиксации.
CREATE OR REPLACE PROCEDURE etl.log_load_error(
    p_id text, p_started_at timestamptz, p_status text, p_error text, p_direction text DEFAULT NULL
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
    SELECT p_id, c.profile, coalesce(p_direction, c.direction), p_started_at, clock_timestamp(),
           p_status, p_error, v_count, v_count, v_count, v_count
      FROM (VALUES (p_id)) AS attempt(id) LEFT JOIN etl.table_config c USING (id);
END;
$$;

REVOKE EXECUTE ON ALL ROUTINES IN SCHEMA etl FROM PUBLIC;
GRANT EXECUTE ON PROCEDURE etl.load(text,text,text,text),
    etl.log_load_error(text,timestamptz,text,text,text) TO :"etl_runner";
RESET ROLE;
