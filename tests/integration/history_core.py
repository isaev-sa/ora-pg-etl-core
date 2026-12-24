"""Р6.2. Внутренний контракт History на отдельном стенде."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import json
from uuid import uuid4

from access import check_contract
from fixtures import snapshot
from history_fixtures import TARGETS, check_objects
from keys import attempt, reject
from lab import check_log, initialize, last_run_id, pg, prepare, state
from load_trace import TRACE, source_scan, traced_pg
from relations import session, wait_for_lock


SEQUENCE = "SELECT last_value,is_called FROM etl.run_log_run_id_seq;"
CATALOG = [(11, "birch", 1), (12, None, 1), (-1, "invalid", 2)]


def probe(profile, marker, source, *, rollback=False):
    """Записывает проекцию во временную цель. Только состояние и журнал пробы переживают COMMIT."""
    schema = "src" if source == "catalog_src" else "filt"
    columns = "ARRAY['label']" if source == "catalog_src" else "NULL"
    return f"""
        BEGIN ISOLATION LEVEL READ COMMITTED;
        SET LOCAL statement_timeout='30s';
        SET LOCAL row_security=off;
        {TRACE}
        SET LOCAL ROLE :"owner";
        CREATE TEMP TABLE probe(label text,load_id bigint,loaded_at timestamptz,row_hash text)
            ON COMMIT DROP;
        SELECT set_config('probe.source',format('%I.{source}', :'{schema}'),true);
        DO $$
        DECLARE
            v_config etl.table_config;
            v_state etl.table_state;
            v_result etl.load_result;
            v_run bigint;
            v_columns text;
            v_stage text;
            v_target text;
            v_count bigint;
            v_loaded_at timestamptz;
            v_rows json;
        BEGIN
            SELECT * INTO STRICT v_config FROM etl.table_config WHERE id='in_history_{profile}';
            v_config.id := '{marker}';
            v_config.target := 'pg_temp.probe'::regclass;
            v_config.source := current_setting('probe.source')::regclass;
            v_config.load_cols := {columns};
            -- У временного приёмника свой OID. Триггер регистрирует фактический маршрут.
            INSERT INTO etl.table_config SELECT (v_config).* RETURNING * INTO v_config;
            CALL etl.begin_load(v_config,clock_timestamp(),v_columns,v_state,v_run);
            CALL etl.stage_history(v_config,v_columns,v_run,v_state,v_stage,v_target,v_count,
                                   v_result.load_id_candidate,v_loaded_at);
            -- json сохраняет порядок колонок источника в отличие от jsonb.
            EXECUTE format('SELECT json_agg(s) FROM pg_temp.%I s', v_stage) INTO v_rows;
            EXECUTE format('INSERT INTO %s (%s,load_id,loaded_at)
                            SELECT %s,$1,$2 FROM pg_temp.%I', v_target,v_columns,v_columns,v_stage)
                USING v_result.load_id_candidate,v_loaded_at;
            GET DIAGNOSTICS v_result.inserted = ROW_COUNT;
            v_result.updated := 0;
            v_result.deleted := 0;
            v_result.new_versions := 0;
            IF (SELECT to_jsonb(s) FROM etl.table_state s WHERE id=v_config.id)
               IS DISTINCT FROM (CASE WHEN v_state.id IS NOT NULL THEN to_jsonb(v_state) END) THEN
                RAISE EXCEPTION 'Состояние изменилось до finish_load';
            END IF;
            CALL etl.finish_load(v_config.id,v_run,v_result);
            RAISE NOTICE 'probe=%', json_build_object(
                'run',v_run,'columns',v_columns,'count',v_count,'rows',v_rows,'stamp',v_loaded_at,
                'target',(SELECT json_agg(t) FROM pg_temp.probe t),
                'state',(SELECT s FROM etl.table_state s WHERE id=v_config.id),
                'log',(SELECT r FROM etl.run_log r WHERE run_id=v_run));
            -- После COMMIT временная таблица исчезнет. Журнал и состояние нужны следующей пробе.
            DELETE FROM etl.table_config WHERE id=v_config.id;
        END;
        $$;
        {'ROLLBACK' if rollback else 'COMMIT'};
    """


def check_snapshot(profile, marker, source, number, *, rollback=False):
    """Сверяет форму и данные снимка, один скан, номер, время, состояние и журнал."""
    before, last = state(marker), last_run_id()
    _, trace = traced_pg(probe(profile, marker, source, rollback=rollback))
    # json_agg составных строк разделяет их переводами строк.
    _, payload = trace.split("NOTICE:  probe=")
    result, _ = json.JSONDecoder().raw_decode(payload)
    rows = {"catalog_src": CATALOG, "catalog": CATALOG[:2], "catalog_empty": []}[source]
    assert result["columns"] == "label" and result["count"] == len(rows), result
    fields = ["id", "label", "variant"] if source == "catalog_src" else ["id", "label"]
    expected = [dict(zip(fields, row)) if profile == "diff" else {"label": row[1]} for row in rows]
    assert Counter(tuple(r.items()) for r in result["rows"] or []) == Counter(
        tuple(r.items()) for r in expected
    ), result
    stamp, log, after = result["stamp"], result["log"], result["state"]
    assert log["started_at"] <= stamp <= log["finished_at"], result
    assert Counter(tuple(r.values()) for r in result["target"] or []) == Counter(
        (label, number, stamp, None) for _, label, _ in rows
    ), result
    assert after["last_load_id"] == number and after["last_run_id"] == result["run"], result
    assert after["last_watermark"] == (before or {}).get("last_watermark"), result
    assert after["updated_at"] != (before or {}).get("updated_at"), result
    assert log["status"] == "ok" and log["run_id"] == result["run"], log
    _, scan = source_scan(trace, result["run"], "catalog_src", len(rows))
    if rollback:
        assert state(marker) == before and last_run_id() == last
    else:
        assert state(marker) == after
        assert check_log(last, marker, "History-" + profile, "oracle2pg", (len(rows), 0, 0, 0)) == log
    print(profile, source, scan["Node Type"], len(rows), "rollback" if rollback else "commit",
          "run", result["run"], "load", number, stamp)


def check_state(profile, setup):
    """Проверяет первый и следующий номер, откат, пустой снимок и повтор init между ними."""
    marker = "r62_" + uuid4().hex
    try:
        check_snapshot(profile, marker, "catalog_src", 1)
        pg(f"UPDATE etl.table_state SET last_watermark='2025-01-01' WHERE id='{marker}';")
        check_snapshot(profile, marker, "catalog", 2, rollback=True)
        check_snapshot(profile, marker, "catalog_empty", 2)
        before = snapshot({})
        initialize(setup)
        assert snapshot({}) == before
        check_snapshot(profile, marker, "catalog", 3)
        saved = state(marker)
        error = pg(f"""
            SET ROLE :"owner";
            CALL etl.finish_load('{marker}',-1,ROW(1,2,3,4,NULL,99)::etl.load_result);
        """, failure=True)
        assert "нет активного запуска" in error and state(marker) == saved, error
    finally:
        pg(f"DELETE FROM etl.run_log WHERE id='{marker}'; DELETE FROM etl.table_state WHERE id='{marker}';")


def check_targets():
    """Требует отказа до running для несовместимых, вычисляемых и закрытых для INSERT полей."""
    for profile, table in TARGETS.items():
        flow = "in_history_" + profile
        assert pg(attempt(flow)) == "label"
        # Зависимое представление не даст испортить колонку для отрицательной
        # пробы. Убираем его только внутри откатываемой транзакции с DDL.
        drop_view = 'DROP VIEW :"app".history_generation_current;' if profile == "generation" else ""
        alter = f'RESET ROLE; {drop_view} ALTER TABLE :"app".{table} {{}}; SET LOCAL ROLE :"owner";'
        for name, wrong in (("load_id", "int"), ("loaded_at", "timestamp"), ("row_hash", "varchar")):
            reject(flow, f"UPDATE etl.table_config SET load_cols=ARRAY['label','{name}'] WHERE id='{flow}';",
                   "служебные поля истории")
            if name == "row_hash" and profile == "generation":
                continue
            for change in (f"DROP COLUMN {name}", f"ALTER COLUMN {name} TYPE {wrong} USING NULL"):
                reject(flow, alter.format(change), f"колонка {name}")
        for change in ("ALTER COLUMN load_id ADD GENERATED ALWAYS AS IDENTITY",
                       "DROP COLUMN load_id, ADD load_id bigint GENERATED ALWAYS AS (1) STORED"):
            reject(flow, alter.format(change), "колонка load_id")
        extra = ",row_hash" if profile == "diff" else ""
        reject(flow, f"""
            RESET ROLE;
            REVOKE INSERT ON :"app".{table} FROM :"owner";
            GRANT INSERT(label,load_id{extra}) ON :"app".{table} TO :"owner";
            SET LOCAL ROLE :"owner";
        """, "колонка loaded_at")
        reject(flow, f"""
            RESET ROLE;
            ALTER TABLE :"app".{table} ENABLE ROW LEVEL SECURITY;
            SET LOCAL ROLE :"owner";
        """, "применяется RLS")
    print("service columns, types and INSERT checked before running")


def check_conflict():
    """Один OID запрещён с обеих сторон даже при отключённом втором потоке."""
    generation = "in_history_generation"
    setup = """
        UPDATE etl.table_config SET target=format('%I.history_generation_dst', :'app')::regclass
        WHERE id='in';
    """
    reason = "History-generation требует отдельный приёмник"
    reject(generation, setup, reason)
    before = pg(SEQUENCE)
    error = pg("BEGIN;" + setup + """SET LOCAL ROLE :"runner"; CALL etl.load('in');""", failure=True)
    assert reason in error and "Поток in:" in error, error
    error = pg("BEGIN;" + setup + """
        UPDATE etl.table_config SET enabled=true WHERE id='in_history_generation';
        SET LOCAL ROLE :"runner";
        CALL etl.load('in_history_generation');
    """, failure=True)
    assert reason in error and f"Поток {generation}:" in error, error
    assert pg(SEQUENCE) == before
    assert pg(attempt("in")) == "id, label"
    print("dedicated generation OID and shared State-replace OK")


def check_wait():
    """Меняет структуру после первой валидации и проверяет повтор до running."""
    before = pg(SEQUENCE)
    oid = pg("""
        SET ROLE :"owner";
        CREATE TABLE etl.wait_history(label text,load_id bigint,loaded_at timestamptz);
        SELECT 'etl.wait_history'::regclass::oid;
    """)
    try:
        sql = attempt("in_history_generation", """
            UPDATE etl.table_config SET target='etl.wait_history' WHERE id='in_history_generation';
        """)
        with ThreadPoolExecutor() as pool, session() as holder:
            holder(f"DO $$BEGIN PERFORM pg_advisory_xact_lock(4543564,{oid}); END$$;")
            result = pool.submit(pg, sql, failure=True)
            wait_for_lock(f"classid=4543564 AND objid={oid}")
            holder("ALTER TABLE etl.wait_history DROP COLUMN loaded_at; COMMIT;")
            error = result.result()
            assert "колонка loaded_at" in error and pg(SEQUENCE) == before, error
    finally:
        pg("DROP TABLE etl.wait_history;")
    print("target rechecked after waiting")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--xe", action="store_true")
    setup = prepare(parser.parse_args().xe)
    check_objects()
    check_contract()
    baseline = snapshot({})
    check_targets()
    check_conflict()
    check_wait()
    for profile in TARGETS:
        check_state(profile, setup)
    check_contract()
    assert snapshot({}) == baseline
