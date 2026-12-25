"""Сверка batches/range на выделенном стенде с Oracle и PostgreSQL.

Запускать из docker после установки ревизии 010. Требуется проверенный
контур lab.py. Фикстуры period04 живут только в рамках этой программы.
"""

import argparse
from contextlib import contextmanager
import json
import re

from fixtures import oracle_admin
from lab import pg, prepare, state
from load_trace import TRACE, nodes, traced_pg


MARK = "2024-01-01 00:00:00"
OLD = "2001-01-01 00:00:00"
NEW = "2025-01-01 12:34:56.123456"
STAMP = "2024-12-01 12:34:56"
FUTURE = "2099-01-01 00:00:00"
FLOW = "period04"


@contextmanager
def fixture():
    """Временные объекты одного тестового маршрута с явной позицией ключей."""
    oracle_admin("""
        CREATE TABLE period04 (
            visible NUMBER(1), gap VARCHAR2(10) INVISIBLE,
            k_stamp DATE NOT NULL, oracle_id NUMBER(9) NOT NULL,
            changed_at TIMESTAMP(6), label VARCHAR2(100), divisor NUMBER(2), national_key NVARCHAR2(20),
            filter_stamp TIMESTAMP WITH LOCAL TIME ZONE DEFAULT CURRENT_TIMESTAMP,
            CONSTRAINT period04_pk PRIMARY KEY (oracle_id, k_stamp)
        );
        CREATE VIEW period04_read_error AS
            SELECT oracle_id, CAST(1/divisor AS NUMBER(9,4)) AS broken FROM period04;
        BEGIN
            FOR perm IN (SELECT DISTINCT grantee FROM dba_tab_privs
                         WHERE owner=SYS_CONTEXT('USERENV','CURRENT_SCHEMA')
                           AND table_name='CASE_SRC' AND privilege='SELECT')
            LOOP
                EXECUTE IMMEDIATE 'GRANT SELECT ON period04 TO ' || DBMS_ASSERT.ENQUOTE_NAME(perm.grantee);
                EXECUTE IMMEDIATE 'GRANT SELECT ON period04_read_error TO ' || DBMS_ASSERT.ENQUOTE_NAME(perm.grantee);
            END LOOP;
        END;
        /
    """)
    try:
        pg("""
            BEGIN;
            SET LOCAL ROLE :"owner";
            CREATE FOREIGN TABLE :"src".period04 (
                visible int, unused_column text, fdw_stamp timestamp, fdw_id int,
                changed_at timestamp, label text, divisor int, national_key text, filter_stamp timestamptz
            ) SERVER :"rs" OPTIONS (schema :'ora', table 'PERIOD04');
            ALTER FOREIGN TABLE :"src".period04 DROP COLUMN unused_column;
            CREATE VIEW :"filt".period04 AS
                SELECT fdw_id AS id, fdw_stamp AS event_at, changed_at, label FROM :"src".period04
                WHERE visible=1 AND filter_stamp IS NOT NULL;
            RESET ROLE;
            CREATE TABLE :"app".period04 (
                id int NOT NULL, event_at timestamp NOT NULL, changed_at timestamp, label text,
                PRIMARY KEY (id, event_at), CHECK (label <> 'reject')
            );
            GRANT SELECT, INSERT, UPDATE, DELETE ON :"app".period04 TO :"owner";
            INSERT INTO etl.table_config(
                id, profile, source, target, key_cols, load_mode, write_mode,
                watermark_col, delete_check_mode, delete_check_col, delete_check_interval
            ) VALUES ('period04', 'State-incremental', format('%I.period04', :'filt')::regclass,
                      format('%I.period04', :'app')::regclass, '[0:1]={id,event_at}', 'incremental', 'upsert',
                      'changed_at', 'by_key_period', 'event_at', '100 years');
            COMMIT;
        """)
        yield
    finally:
        pg("""
            BEGIN;
            DELETE FROM etl.table_state WHERE id='period04';
            DELETE FROM etl.table_config WHERE id='period04';
            DROP TABLE IF EXISTS :"app".period04;
            DROP VIEW IF EXISTS :"filt".period04;
            DROP FOREIGN TABLE IF EXISTS :"src".period04;
            COMMIT;
        """)
        oracle_admin("DROP VIEW period04_read_error;\nDROP TABLE period04 PURGE;")


def remote_rows(rows):
    oracle_admin("DELETE FROM period04;\n" + "\n".join(
        f"INSERT INTO period04 (k_stamp,oracle_id,changed_at,label,visible,divisor) VALUES (TO_DATE('{stamp}','YYYY-MM-DD HH24:MI:SS'), "
        f"{key}, timestamp '{changed}', '{label}', {visible}, {divisor});"
        for key, stamp, changed, label, visible, divisor in rows
    ) + "\nCOMMIT;")


def seed_target(count, *, extras=""):
    pg(f"""
        BEGIN;
        DELETE FROM :"app".period04;
        INSERT INTO :"app".period04 SELECT n, timestamp '{STAMP}', timestamp '{OLD}', 'previous'
        FROM generate_series(1,{count}) n;
        {extras}
        DELETE FROM etl.table_state WHERE id='period04';
        INSERT INTO etl.table_state(id,last_watermark) VALUES ('period04',timestamp '{MARK}');
        COMMIT;
    """)


def scan_events(trace, prefixes=("INSERT INTO pg_temp.etl_present_",)):
    """Возвращает только реально выполненные обращения к источнику данных."""
    scans = []
    for match in re.finditer(r"duration: [\d.]+ ms  plan:\n", trace):
        plan, _ = json.JSONDecoder().raw_decode(trace, match.end())
        if prefixes and not plan["Query Text"].startswith(prefixes):
            continue
        for node in nodes(plan["Plan"]):
            if node.get("Relation Name") == "period04" and node.get("Node Type") == "Foreign Scan":
                assert node.get("Actual Loops") == 1 and "Filter" not in node, node
                scans.append(node)
    return scans


def attempt(strategy, *, rollback=False):
    """Фиксирует результат и возвращает точные удалённые ключи и реальные планы."""
    result, trace = traced_pg(f"""
        BEGIN;
        UPDATE etl.table_config SET delete_check_strategy='{strategy}' WHERE id='period04';
        {TRACE}
        SET LOCAL ROLE :"owner";
        CALL etl.load('period04');
        RESET ROLE;
        CREATE TEMP TABLE removed (id int,event_at timestamp) ON COMMIT DROP;
        SELECT format('INSERT INTO removed TABLE pg_temp.%I',
                      'etl_missing_' || s.last_run_id) FROM etl.table_state s WHERE s.id='period04' \\gexec
        SELECT jsonb_build_object('counts', ARRAY[r.inserted,r.updated,r.deleted],
           'watermark', s.last_watermark,
           'removed', (SELECT coalesce(jsonb_agg(array[id::text,event_at::text] ORDER BY id,event_at),'[]') FROM removed),
           'rows', (SELECT coalesce(jsonb_agg(to_jsonb(t) ORDER BY t.id,t.event_at),'[]') FROM :"app".period04 t))
        FROM etl.run_log r JOIN etl.table_state s ON (s.id,s.last_run_id)=(r.id,r.run_id)
        WHERE s.id='period04' AND EXISTS (SELECT FROM etl.load_step_history h
                                        WHERE h.run_id=r.run_id AND h.step_name='check_keys');
        {"ROLLBACK" if rollback else "COMMIT"};
    """)
    record = json.loads(result)
    scans = scan_events(trace)
    print(strategy, "reads", len(scans), "loops", [s["Actual Loops"] for s in scans],
          "rows", [s["Actual Rows"] for s in scans], "counts", record["counts"],
          "watermark", record["watermark"], flush=True)
    return record, scans


def registration():
    # Диагностика проекта проверяет планы в транзакции READ ONLY.
    pg("""
        BEGIN READ ONLY;
        SET LOCAL ROLE :"owner";
        SELECT etl.load_columns(c) FROM etl.table_config c WHERE id='period04';
        SELECT etl.load_columns(jsonb_populate_record(c, '{"delete_check_strategy":"range"}'))
          FROM etl.table_config c WHERE id='period04';
        ROLLBACK;
    """)
    print("registration plans for both strategies in READ ONLY", flush=True)


def direct_source():
    """Обе стратегии сверяют составной ключ непосредственно через foreign table."""
    remote_rows([])
    seed_target(1)
    for strategy in ("batches", "range"):
        result = pg(f"""
            BEGIN;
            SET LOCAL ROLE :"owner";
            ALTER FOREIGN TABLE :"src".period04 RENAME fdw_id TO id;
            ALTER FOREIGN TABLE :"src".period04 RENAME fdw_stamp TO event_at;
            UPDATE etl.table_config SET source=format('%I.period04', :'src')::regclass,
                   delete_check_strategy='{strategy}' WHERE id='period04';
            CALL etl.load('period04');
            SELECT deleted FROM etl.run_log r JOIN etl.table_state s
                ON (s.id,s.last_run_id)=(r.id,r.run_id) WHERE s.id='period04';
            ROLLBACK;
        """)
        assert result == "1", result
    print("direct foreign table: both strategies deleted the missing key", flush=True)


def inline_source_rejected():
    # Сохраняем те же данные и позиции. Меняется только вид удалённого источника.
    error = pg("""
        \\set VERBOSITY verbose
        BEGIN;
        SET LOCAL ROLE :"owner";
        SELECT format('ALTER FOREIGN TABLE %I.period04 OPTIONS (SET table %L)', :'src',
            format('(SELECT visible, k_stamp, oracle_id, changed_at, label, divisor, national_key, filter_stamp FROM "%s"."PERIOD04")',
                   upper(:'ora'))) \\gexec
        UPDATE etl.table_config SET registered_route=etl.flow_route(source,target,direction)
        WHERE id='period04';
        CALL etl.load('period04');
    """, failure=True)
    assert "etl_delete_precision" in error and "нужны точный объект Oracle" in error, error
    print("inline Oracle source rejected before key lookup", flush=True)


def equivalence():
    """Удаления сравниваются с anti-join ко всему отфильтрованному источнику."""
    # Оба значения Oracle DATE 12:34:56 и 12:34:57 реально присутствуют.
    # Ключ id=2 существует после правки даты, но прежнего полного ключа уже нет.
    remote_rows([
        (1, STAMP, OLD, "same", 1, 1),
        (2, "2024-12-01 12:34:57", OLD, "different date", 1, 1),
        (3, STAMP, OLD, "hidden", 0, 1),
        (900, "1900-01-01 00:00:00", NEW, "late outside period", 1, 1),
        (901, STAMP, OLD, "unrelated", 1, 1),
    ])
    seed_target(501, extras=f"""
        INSERT INTO :"app".period04 VALUES
            (1, timestamp '2024-12-01 12:34:57', timestamp '{OLD}', 'near'),
            (800, timestamp '{FUTURE}', timestamp '{OLD}', 'future');
    """)
    # Здесь остаётся 502 кандидата, поэтому ожидание 500 + 2 проверяет также полный кортеж.
    expected = json.loads(pg("""
        SELECT jsonb_agg(array[t.id::text,t.event_at::text] ORDER BY t.id,t.event_at)
        FROM :"app".period04 t WHERE t.id <> 800 AND NOT EXISTS (
            SELECT FROM :"filt".period04 s WHERE (s.id,s.event_at)=(t.id,t.event_at)
        );
    """))
    batches, scans = attempt("batches", rollback=True)
    sizes = [len(re.findall(r'"ORACLE_ID" = \d+', s["Oracle query"])) for s in scans]
    assert sorted(sizes) == [2, 500], sizes
    ranged, scans = attempt("range")
    assert len(scans) == 1, scans
    sql = scans[0]["Oracle query"]
    assert re.search(r'"K_STAMP" >=', sql) and re.search(r'"K_STAMP" <=', sql), sql
    assert '"VISIBLE" = 1' in sql and '"FILTER_STAMP" IS NOT NULL' in sql, sql
    # oracle_fdw 2.7.0 может добавить в физическую проекцию колонку условия VIEW.
    projection = sql.split(" FROM ", 1)[0]
    fields = set(re.findall(r'r[0-9]+\."([^"]+)"', projection))
    assert {"K_STAMP", "ORACLE_ID"} <= fields <= {"K_STAMP", "ORACLE_ID", "VISIBLE", "FILTER_STAMP"}, sql
    print("Oracle range projection", projection, flush=True)
    assert ranged == batches and ranged["removed"] == expected, (ranged, batches, expected)
    assert ranged["counts"] == [1, 0, 501] and ranged["watermark"] == NEW.replace(" ", "T"), ranged
    assert len(ranged["rows"]) == 3 and {row["id"] for row in ranged["rows"]} == {1, 800, 900}
    repeated, scans = attempt("range")
    assert repeated["counts"] == [0, 0, 0] and repeated["rows"] == ranged["rows"], repeated
    assert repeated["watermark"] == ranged["watermark"] and len(scans) == 1


def actual_reads():
    """Проверяет 500 + 1 и ноль дополнительных чтений при пустом остатке."""
    remote_rows([])
    for strategy in ("batches", "range"):
        seed_target(501)
        outcome, scans = attempt(strategy)
        assert outcome["counts"] == [0, 0, 501] and outcome["watermark"] == MARK.replace(" ", "T")
        if strategy == "batches":
            groups = [re.findall(r'"ORACLE_ID" = (\d+)', s["Oracle query"]) for s in scans]
            assert sorted(map(len, groups)) == [1, 500]
            assert sorted(int(key) for group in groups for key in group) == list(range(1, 502))
        else:
            assert len(scans) == 1 and scans[0]["Actual Rows"] == 0
    remote_rows([(1, STAMP, NEW, "delta", 1, 1)])
    for strategy in ("batches", "range"):
        for count in (0, 1):
            seed_target(count)
            outcome, scans = attempt(strategy)
            assert not scans and outcome["counts"] == ([1, 0, 0] if not count else [0, 1, 0]), (outcome, scans)


def boundaries():
    """Доказывает включение обеих границ источника и приёмника в одной попытке."""
    for mode, interval, lo, hi in (
        ("rolling", "1 month", "2026-11-24 12:00:00", "2026-12-24 12:00:00"),
        ("calendar_month", "2 months", "2026-11-01 00:00:00", "2026-12-24 15:00:00"),
    ):
        remote_rows([(1, lo, OLD, "lower", 1, 1), (2, hi, OLD, "upper", 1, 1)])
        result = pg(f"""
            BEGIN;
            SET LOCAL ROLE :"owner";
            SET LOCAL TIME ZONE 'America/Los_Angeles';
            SET LOCAL DateStyle TO 'German, MDY';
            DO $$
            DECLARE
                v_config etl.table_config;
                v_query text;
                v_keys int[];
            BEGIN
                SELECT * INTO STRICT v_config FROM etl.table_config WHERE id='period04';
                v_config.delete_check_period_mode := '{mode}';
                v_config.delete_check_interval := '{interval}';
                v_query := etl.oracle_range_lookup(v_config, 'id, event_at', '2026-12-24 12:00+00');
                EXECUTE format('SELECT array_agg(id ORDER BY id) FROM (%s) s', v_query) INTO v_keys;
                IF v_keys IS DISTINCT FROM ARRAY[1,2] THEN RAISE EXCEPTION 'Границы Oracle: %', v_keys; END IF;
            END
            $$;
            ROLLBACK;
        """)
        assert not result, result
        print(mode, lo, hi, "closed Oracle bounds", flush=True)


def utc_during_dst():
    """Проверяет границы обоих алгоритмов в сеансе с переходом на зимнее время."""
    before = "2026-10-31 11:30:00"
    lower = "2026-10-31 12:00:00"
    upper = "2026-11-01 12:00:00"
    after = "2026-11-01 12:00:01"
    remote_rows([
        (1, lower, OLD, "lower", 1, 1),
        (2, upper, OLD, "upper", 1, 1),
        (3, before, OLD, "inside the extra DST hour", 1, 1),
        (4, after, OLD, "after the upper bound", 1, 1),
    ])
    for strategy in ("batches", "range"):
        pg(f"""
            BEGIN;
            SET LOCAL ROLE :"owner";
            SET LOCAL TIME ZONE 'America/Los_Angeles';
            CREATE TEMP TABLE period04_bounds(id int, event_at timestamp) ON COMMIT DROP;
            INSERT INTO period04_bounds VALUES
                (1, timestamp '{lower}'), (2, timestamp '{upper}'),
                (3, timestamp '{before}'), (4, timestamp '{after}');
            DO $$
            DECLARE
                v_config etl.table_config;
                v_started constant timestamptz := '{upper}+00';
                v_run_id bigint;
                v_candidates int[];
                v_present int[];
                v_delta_count bigint;
            BEGIN
                SELECT * INTO STRICT v_config FROM etl.table_config WHERE id='period04';
                v_config.target := 'pg_temp.period04_bounds'::regclass;
                v_config.delete_check_strategy := '{strategy}';
                v_config.delete_check_period_mode := 'rolling';
                v_config.delete_check_interval := '1 day';
                INSERT INTO etl.run_log(id,started_at,status) VALUES ('period04',v_started,'running')
                RETURNING run_id INTO v_run_id;
                CALL etl.stage_delete_candidates(v_config, v_run_id, v_started);
                EXECUTE format('SELECT array_agg(id ORDER BY id) FROM pg_temp.%I', 'etl_candidates_' || v_run_id)
                    INTO v_candidates;
                CALL etl.stage_checked_delta(v_config, v_run_id, 'period04_delta', v_config.source::text,
                    'id,event_at,changed_at,label', $predicate$ WHERE changed_at > timestamp '2099-01-01'$predicate$,
                    v_delta_count);
                EXECUTE format('SELECT array_agg(id ORDER BY id) FROM pg_temp.%I', 'etl_present_' || v_run_id)
                    INTO v_present;
                IF v_candidates IS DISTINCT FROM ARRAY[1,2] OR v_present IS DISTINCT FROM ARRAY[1,2]
                   OR v_delta_count IS DISTINCT FROM 0 THEN
                    RAISE EXCEPTION 'Границы UTC: кандидаты %, источник %, дельта %',
                        v_candidates, v_present, v_delta_count;
                END IF;
            END
            $$;
            ROLLBACK;
        """)
        print(strategy, lower, upper, "UTC bounds during DST, preceding hour excluded", flush=True)


def rejects():
    """Проверяет отказ по стратегии, потерю точности, локальный фильтр и откат."""
    remote_rows([(2, STAMP, NEW, "reject", 1, 1)])
    seed_target(1)
    before = state(FLOW)
    rows = 'SELECT jsonb_agg(to_jsonb(t)) FROM :"app".period04 t;'
    previous = pg(rows)
    for strategy in ("batches", "range"):
        for ddl, reason in (
            ("""
                SET LOCAL ROLE :"owner";
                CREATE FOREIGN TABLE :"src".period04_lossy (
                    visible int, event_at date, id int, changed_at timestamp, label text, divisor int
                ) SERVER :"rs" OPTIONS (schema :'ora', table 'PERIOD04');
                CREATE VIEW :"filt".period04_lossy AS
                    SELECT id,event_at,changed_at,label FROM :"src".period04_lossy WHERE visible=1;
                UPDATE etl.table_config SET source=format('%I.period04_lossy',:'filt')::regclass WHERE id='period04';
            """, "etl_delete_precision"),
            ('ALTER TABLE :"app".period04 ALTER COLUMN id TYPE real;', "etl_delete_precision"),
            ("""
                ALTER TABLE :"app".period04 ALTER COLUMN event_at TYPE timestamp(0);
            """, "etl_delete_precision"),
            ('ALTER TABLE :"app".period04 ALTER COLUMN id TYPE smallint;', "etl_delete_precision"),
            ('CREATE OR REPLACE VIEW :"filt".period04 AS '
             'SELECT fdw_id AS id,fdw_stamp AS event_at,changed_at,label FROM :"src".period04 WHERE hashtext(label) <> 0;',
             "etl_delete_plan"),
            ("", "period04_label_check"),
        ):
            error = pg(f"""
                \\set VERBOSITY verbose
                BEGIN;
                UPDATE etl.table_config SET delete_check_strategy='{strategy}' WHERE id='period04';
                {ddl}
                SET LOCAL ROLE :"owner";
                CALL etl.load('period04');
                COMMIT;
            """, failure=True)
            assert reason in error, error
            assert state(FLOW) == before and pg(rows) == previous
            print(strategy, reason, "rows and state preserved", flush=True)
    for update in ("delete_check_strategy='bad'",
                   "delete_check_strategy='range', key_cols=ARRAY['id']",
                   "delete_check_strategy='range', profile='State-full', load_mode='full'"):
        error = pg(f"""
            \\set VERBOSITY verbose
            BEGIN;
            UPDATE etl.table_config SET {update} WHERE id='period04';
            SET LOCAL ROLE :"owner";
            CALL etl.load('period04');
        """, failure=True)
        assert "etl_delete_strategy" in error, error
        assert state(FLOW) == before and pg(rows) == previous


def runtime_failures():
    """Внедряет сбои после чтения дельты. Любой отказ сохраняет строки и состояние."""
    remote_rows([(2, STAMP, NEW, "reject", 1, 0)])
    before = state(FLOW)
    rows = 'SELECT jsonb_agg(to_jsonb(t)) FROM :"app".period04 t;'
    previous = pg(rows)
    cases = (
        ("""
            ALTER FUNCTION etl.oracle_key_scan(text, boolean) RENAME TO period04_scan;
            CREATE FUNCTION etl.oracle_key_scan(p_query text, p_generic boolean) RETURNS text
            LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
            DECLARE
                v_query text := etl.period04_scan(p_query, p_generic);
            BEGIN
                -- Обе проекции одинаково неполны. Сравнения только с базовым
                -- SELECT недостаточно для проверки всего составного ключа.
                IF NOT p_generic AND EXISTS (
                    SELECT FROM pg_class WHERE relnamespace=pg_my_temp_schema() AND relname LIKE 'etl_snapshot_%'
                ) THEN
                    RETURN regexp_replace(v_query, ', r[0-9]+[.]"ORACLE_ID"', '');
                END IF;
                RETURN v_query;
            END
            $$;
        """, "etl_delete_range_plan"),
        ("""
            ALTER FUNCTION etl.oracle_key_scan(text, boolean) RENAME TO period04_scan;
            CREATE FUNCTION etl.oracle_key_scan(p_query text, p_generic boolean) RETURNS text
            LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
            DECLARE
                v_query text := etl.period04_scan(p_query, p_generic);
                v_parts text[];
            BEGIN
                IF p_query LIKE '% BETWEEN %' AND EXISTS (
                    SELECT FROM pg_class WHERE relnamespace=pg_my_temp_schema() AND relname LIKE 'etl_snapshot_%'
                ) THEN
                    v_parts := etl.oracle_key_scan_parts(v_query);
                    RETURN v_parts[1] || ' WHERE ' || (
                        SELECT string_agg(clause, ' AND ' ORDER BY n)
                        FROM unnest(v_parts[2:]) WITH ORDINALITY t(clause,n) WHERE clause NOT LIKE '% >= %'
                    );
                END IF;
                RETURN v_query;
            END
            $$;
        """, "etl_delete_range_plan"),
        ("""
            CREATE FOREIGN TABLE :"src".period04_read_error (id int, broken numeric)
                SERVER :"rs" OPTIONS (schema :'ora', table 'PERIOD04_READ_ERROR');
            ALTER FUNCTION etl.oracle_range_lookup(etl.table_config,text,timestamptz) RENAME TO period04_lookup;
            CREATE FUNCTION etl.oracle_range_lookup(p_config etl.table_config, p_keys text, p_started timestamptz)
            RETURNS text LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
            DECLARE
                v_query text := etl.period04_lookup(p_config, p_keys, p_started);
            BEGIN
                IF EXISTS (
                    SELECT FROM pg_class WHERE relnamespace=pg_my_temp_schema() AND relname LIKE 'etl_snapshot_%'
                ) THEN
                    v_query := v_query || format(' AND (SELECT broken FROM %I.period04_read_error WHERE id=2) > 0',
                        etl.flow_route(p_config.source, p_config.target, p_config.direction)->'relation'->>0);
                END IF;
                RETURN v_query;
            END
            $$;
        """, "ORA-01476"),
    )
    for ddl, reason in cases:
        error = pg(f"""
            \\set VERBOSITY verbose
            BEGIN;
            SET LOCAL ROLE :"owner";
            SET LOCAL lock_timeout='3s';
            UPDATE etl.table_config SET delete_check_strategy='range' WHERE id='period04';
            {ddl}
            CALL etl.load('period04');
        """, failure=True)
        assert reason in error, error
        assert state(FLOW) == before and pg(rows) == previous
        print("runtime range", reason, "rows and state preserved", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--xe", action="store_true")
    prepare(parser.parse_args().xe, airflow=False)
    with fixture():
        registration()
        direct_source()
        inline_source_rejected()
        equivalence()
        actual_reads()
        boundaries()
        utc_during_dst()
        rejects()
        runtime_failures()
