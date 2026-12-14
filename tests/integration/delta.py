"""Р5.6. Внутреннее чтение от владельца на отдельном стенде, без etl.load."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import json
import re
from uuid import uuid4

from fixtures import CASES, seed_case
from keys import reject
from lab import PG_COMMAND, execute, pg, prepare, state
from relations import session, wait_for_lock


CUTOFF = "2025-01-01 02:46:35.123456"
ANCHOR = "2025-02-01 12:05:00"
COLUMNS = "label, region_id, id, changed_at"


def nodes(plan):
    """Обходит узлы плана, не смешивая условия разных сканирований."""
    yield plan
    for child in plan.get("Plans", []):
        yield from nodes(child)


def check_pushdown(plan):
    """Для active_state требует оба строгих условия в одном запросе oracle_fdw 2.7."""
    scans = [n for n in nodes(plan) if n["Node Type"] == "Foreign Scan"]
    assert len(scans) == 1 and scans[0]["Relation Name"] == "state_src", scans
    query = scans[0].get("Oracle query", "")
    terms = query.partition(" WHERE ")[2].split(" AND ")
    assert any(re.fullmatch(r'\(r\d+\."ID" > 50\)', term) for term in terms), query
    literal = re.escape(f"'{CUTOFF} AD'")
    pattern = rf'\(r\d+\."CHANGED_AT" > \(CAST \({literal} AS TIMESTAMP\)\)\)'
    assert any(re.fullmatch(pattern, term) for term in terms), query


def attempt(flow, setup="", *, zone="UTC", probe_id=None, fail_insert=False):
    """Изолирует состояние и пробную вставку от настоящих загрузок и общего журнала."""
    probe_id = probe_id or flow
    # Только для ошибки CHECK отправляем заведомо недопустимую строку в настоящую цель.
    destination = "v_target" if fail_insert else "'pg_temp.probe'"
    return f"""
        BEGIN ISOLATION LEVEL READ COMMITTED;
        SET LOCAL statement_timeout='30s';
        SET LOCAL TIME ZONE '{zone}';
        SET LOCAL row_security=off;
        LOAD 'auto_explain';
        SET LOCAL auto_explain.log_level=notice;
        SET LOCAL auto_explain.log_analyze=on;
        SET LOCAL auto_explain.log_nested_statements=on;
        SET LOCAL auto_explain.log_format=json;
        SET LOCAL ROLE :"owner";
        {setup}
        SAVEPOINT before_load;
        RESET ROLE;
        SET LOCAL auto_explain.log_min_duration=0;
        SET LOCAL ROLE :"owner";
        DO $$
        DECLARE
            v_config etl.table_config;
            v_state etl.table_state;
            v_columns text;
            v_run bigint;
            v_stage text;
            v_target text;
            v_count bigint;
            v_rows jsonb;
            v_result etl.load_result;
        BEGIN
            SELECT * INTO STRICT v_config FROM etl.table_config WHERE id='{flow}';
            v_config.id := '{probe_id}';
            CALL etl.begin_load(v_config, clock_timestamp(), v_columns, v_state, v_run);
            CALL etl.stage_source(v_config, v_columns, v_run, v_state, v_stage, v_target,
                                  v_count, v_result.watermark_candidate);
            EXECUTE format('SELECT jsonb_agg(s) FROM pg_temp.%I s', v_stage) INTO v_rows;

            -- Приёмник опыта не имеет ключа. Сохраняем все версии для сверки
            -- дельты и проверяем завершение после DML без реализации профиля.
            EXECUTE format('CREATE TEMP TABLE probe ON COMMIT DROP AS
                            SELECT %s FROM pg_temp.%I WITH NO DATA', v_columns, v_stage);
            EXECUTE format('INSERT INTO %s (%s) SELECT %s FROM pg_temp.%I',
                           {destination}, v_columns, v_columns, v_stage);
            GET DIAGNOSTICS v_result.inserted = ROW_COUNT;
            v_result.updated := 0;
            v_result.deleted := 0;
            v_result.new_versions := 0;
            IF (SELECT to_jsonb(s) FROM etl.table_state s WHERE id=v_config.id)
               IS DISTINCT FROM (CASE WHEN v_state.id IS NOT NULL THEN to_jsonb(v_state) END) THEN
                RAISE EXCEPTION 'Состояние изменилось до finish_load';
            END IF;
            CALL etl.finish_load(v_config.id, v_run, v_result);
            IF NOT EXISTS (SELECT FROM etl.run_log WHERE run_id=v_run AND id=v_config.id
                           AND profile=v_config.profile AND direction=v_config.direction
                           AND started_at <= finished_at) THEN
                RAISE EXCEPTION 'Некорректная запись журнала %', v_run;
            END IF;
            RAISE NOTICE 'delta=%', jsonb_build_object(
                'columns', v_columns, 'count', v_count, 'rows', v_rows, 'before', v_state,
                'candidate', v_result.watermark_candidate,
                'after', (SELECT s FROM etl.table_state s WHERE id=v_config.id),
                'log', (SELECT r FROM etl.run_log r WHERE run_id=v_run));
        END;
        $$;
        ROLLBACK TO before_load;
        SELECT 'restored=' || coalesce((SELECT row_to_json(s)::text FROM etl.table_state s
                                        WHERE id='{probe_id}'), 'null');
        ROLLBACK;
    """


def read(sql, expected, *, source="case_src", columns=COLUMNS, watermark="changed_at"):
    """Сверяет все строки и повторы, максимум, журнал, состояние и фактические сканы."""
    trace = execute(*PG_COMMAND[:-1], "exec 2>&1\n" + PG_COMMAND[-1], sql=sql)
    result, = [json.loads(line.split("delta=", 1)[1]) for line in trace.splitlines()
               if line.startswith("NOTICE:  delta=")]
    restored, = [json.loads(line.removeprefix("restored=")) for line in trace.splitlines()
                 if line.startswith("restored=")]
    log, before, after = result["log"], result["before"], result["after"]
    assert restored == (before if before["id"] else None), (before, restored)
    assert result["columns"] == columns and result["count"] == len(expected), result
    assert Counter(json.dumps(row, sort_keys=True) for row in result["rows"] or []) == Counter(
        json.dumps(row, sort_keys=True) for row in expected
    ), result
    candidate = max((r[watermark] for r in expected), default=None)
    assert result["candidate"] == candidate, result
    values = [t for t in (before["last_watermark"], candidate) if t is not None]
    assert after["last_watermark"] == max(values, default=None), result
    assert after["last_load_id"] == before["last_load_id"] and after["updated_at"] != before["updated_at"]
    assert (after["id"], after["last_run_id"]) == (log["id"], log["run_id"])
    assert (log["status"], log["error"]) == ("ok", None)
    assert [log[k] for k in ("inserted", "updated", "deleted", "new_versions")] == [len(expected), 0, 0, 0]

    query, scan = source_scan(trace, log["run_id"], source, len(expected))
    print(log["id"], log["run_id"], scan["Node Type"], len(expected), candidate, after["last_watermark"])
    return query, scan, after


def source_scan(trace, run_id, source, count):
    """Извлекает SELECT единственного фактически выполненного чтения источника."""
    plans = [json.JSONDecoder().raw_decode(trace, m.end())[0]
             for m in re.finditer(r"duration: [\d.]+ ms  plan:\n", trace)]
    scans = [(p["Query Text"], n) for p in plans for n in nodes(p["Plan"])
             if n.get("Relation Name") == source and n.get("Actual Loops", 0)]
    assert len(scans) == 1, scans
    query, scan = scans[0]
    prefix = f"CREATE TEMP TABLE etl_snapshot_{run_id} ON COMMIT DROP AS "
    assert query.startswith(prefix + "SELECT "), query
    assert (scan["Actual Rows"], scan["Actual Loops"]) == (count, 1), scan
    return query.removeprefix(prefix), scan


def seed_state(flow, last):
    """Задаёт все поля исходного состояния, включая маркеры для проверки отката."""
    stamp = "NULL" if last is None else f"timestamp '{last}'"
    return f"""
        DELETE FROM etl.table_state WHERE id='{flow}';
        INSERT INTO etl.table_state VALUES ('{flow}',{stamp},35,-1,'2025-03-01 00:00+00');
    """


def rows(name, watermark="changed_at"):
    """Преобразует тестовые метки в формат JSON PostgreSQL с точностью до микросекунд."""
    return [dict(zip(("region_id", "id", "label", watermark),
                     (region, key, label, stamp.replace(" ", "T").removesuffix(".000000") if stamp else None)))
            for region, key, label, stamp in CASES[name]]


def check_boundaries():
    """Обе стороны эпохи и повторной границы, NULL, поздний коммит и пустая дельта."""
    flows = ("in_case", "out_case")
    # В этих режимах обычный вывод timestamp не совпадает с порядком разбора даты.
    styles = ("German, MDY", "SQL, YMD")
    seed_case("epoch")
    seed_case("nulls", append=True)
    expected = rows("epoch")[2:] + rows("nulls")[:1]
    for flow in flows:
        read(attempt(flow, f"DELETE FROM etl.table_state WHERE id='{flow}';"), expected)
        read(attempt(flow, seed_state(flow, None), zone="Asia/Tokyo"), expected)
        for style in styles:
            read(attempt(flow, seed_state(flow, None) + f"SET LOCAL DateStyle='{style}';"), expected)

    seed_case("anchor")
    for flow in flows:
        _, _, after = read(attempt(flow, seed_state(flow, None)), rows("anchor"))
        assert after["last_watermark"] == ANCHOR.replace(" ", "T")
    seed_case("late", append=True)
    for flow in flows:
        setup = seed_state(flow, ANCHOR)
        expected = rows("anchor") + rows("late")[2:]
        read(attempt(flow, setup), expected)
        for style in styles:
            read(attempt(flow, setup + f"SET LOCAL DateStyle='{style}';"), expected)
        for lag, wanted in [("NULL", expected), ("'0'", []),
                            ("'6 minutes'", rows("anchor") + rows("late")),
                            ("'4 minutes 59.999999 seconds'", rows("anchor"))]:
            read(attempt(flow, setup + f"""
                SET LOCAL DateStyle='SQL, DMY';
                UPDATE etl.table_config SET safety_lag={lag} WHERE id='{flow}';
            """, zone="America/Los_Angeles"), wanted)

    seed_case("late")
    for flow in flows:
        read(attempt(flow, seed_state(flow, ANCHOR)), rows("late")[2:])
        read(attempt(flow, seed_state(flow, "2025-02-01 12:00:00") + f"""
            UPDATE etl.table_config SET safety_lag='0' WHERE id='{flow}';
        """), rows("late")[2:])
    seed_case("empty")
    for flow in flows:
        read(attempt(flow, seed_state(flow, ANCHOR)), [])
        read(attempt(flow, seed_state(flow, None)), [])


def check_projection():
    """Метка в проекции, вне списка и только в источнике. Обе версии ключа остаются."""
    seed_case("versions")
    for flow in ("in_case", "out_case"):
        setup = seed_state(flow, None)
        read(attempt(flow, setup + f"""
            UPDATE etl.table_config SET load_cols=ARRAY['id','label','region_id'] WHERE id='{flow}';
        """), rows("versions"), columns="id, label, region_id")
        name = 'Time,"stamp'
        source = ('''CREATE VIEW :"filt".marked AS SELECT region_id,id,label,changed_at AS "Time,""stamp"
                         FROM :"src".case_src;''' if flow == "in_case" else
                  '''CREATE TEMP TABLE marked AS SELECT region_id,id,label,changed_at AS "Time,""stamp"
                         FROM :"app".case_src;''')
        relation = "format('%I.marked', :'filt')" if flow == "in_case" else "'pg_temp.marked'"
        for cols, columns in [("NULL", "region_id, id, label"),
                              (f"""ARRAY['label','{name}','id','region_id']""", "label, id, region_id")]:
            read(attempt(flow, setup + source + f"""
                UPDATE etl.table_config SET source={relation}::regclass, watermark_col='{name}',
                    load_cols={cols} WHERE id='{flow}';
            """), rows("versions", name), source="case_src" if flow == "in_case" else "marked",
                 columns=columns, watermark=name)
        reject(flow, source + f"""
            UPDATE etl.table_config SET source={relation}::regclass, watermark_col='{name}',
                load_cols=ARRAY['region_id','id','{name}','{name}'] WHERE id='{flow}';
        """, "load_cols")

    for flow in ("in_event", "out_event"):
        read(attempt(flow, seed_state(flow, "2025-01-01 00:05:02")),
             [{"label": "sample-3", "changed_at": "2025-01-01T00:00:03"}],
             source="event_src", columns="label, changed_at")


def check_invalid():
    """Проверяет ошибки до running и фактический сдвиг после чтения состояния."""
    for flow in ("in_case", "out_case"):
        for value in ("NULL", "''", "'unknown'", "'label'", "'id'", "'CHANGED_AT'"):
            reject(flow, f"UPDATE etl.table_config SET watermark_col={value} WHERE id='{flow}';",
                   "watermark_col")
        reject(flow, f"UPDATE etl.table_config SET safety_lag='-1 microsecond' WHERE id='{flow}';",
               "отрицательный safety_lag")
    reject("out_case", """
        CREATE TEMP TABLE zoned (region_id int, id int, label text, changed_at timestamptz);
        UPDATE etl.table_config SET source='pg_temp.zoned' WHERE id='out_case';
    """, "timestamp without time zone")
    error = pg(attempt("out_case", seed_state("out_case", "2025-03-01") + """
        UPDATE etl.table_config SET safety_lag='1 month -30 days' WHERE id='out_case';
    """), failure=True)
    assert "сдвигает границу вперёд" in error, error
    print("invalid watermark and negative lag rejected")


def check_wait():
    """Ожидающий видит и новую границу, и строку, добавленную до снятия блокировки."""
    for flow in ("in_peer", "out_peer"):
        seed_case("first")
        probe_id = f"delta_{uuid4().hex}"
        oid = pg(f"SELECT target::oid FROM etl.table_config WHERE id='{flow}';")
        sql = attempt(flow, f"UPDATE etl.table_config SET safety_lag='0' WHERE id='{flow}';",
                      probe_id=probe_id)
        try:
            with ThreadPoolExecutor() as pool, session() as holder:
                holder(f"DO $$BEGIN PERFORM pg_advisory_xact_lock(4543564,{oid}); END$$;")
                result = pool.submit(read, sql, rows("peer"))
                wait_for_lock(f"classid=4543564 AND objid={oid}")
                seed_case("peer", append=True)
                holder(seed_state(probe_id, ANCHOR) + "COMMIT;")
                result.result()
        finally:
            pg(f"DELETE FROM etl.table_state WHERE id='{probe_id}';")


def check_rollback():
    """При ошибке реального INSERT новая сессия должна увидеть все прежние поля."""
    seed_case("error")
    for flow, reason in [("in_case", "violates check constraint"), ("out_case", "ORA-02290")]:
        probe_id = f"delta_{uuid4().hex}"
        pg(seed_state(probe_id, "2025-01-01"))
        try:
            before = state(probe_id)
            error = pg(attempt(flow, probe_id=probe_id, fail_insert=True), failure=True)
            assert reason in error and "INSERT INTO" in error, error
            assert before and state(probe_id) == before
            assert not pg(f"SELECT 1 FROM etl.run_log WHERE id='{probe_id}';")
            print(flow, "rollback", reason, before)
        finally:
            pg(f"DELETE FROM etl.table_state WHERE id='{probe_id}';")


def check_plan():
    """Объясняет точный SELECT из трассировки и сверяет оба Oracle query."""
    setup = seed_state("in_state", "2025-01-01 02:51:35.123456") + "SET LOCAL DateStyle='SQL, YMD';"
    expected = [{"id": i, "label": f"sample-{i}", "changed_at": f"2025-01-01T02:46:{i - 9960}"}
                for i in range(9996, 10001)]
    query, scan, _ = read(attempt("in_state", setup, zone="Europe/Moscow"), expected,
                          source="state_src", columns="id, label, changed_at")
    check_explain(query, scan)


def check_explain(query, scan):
    """Проверяет оба предиката в выполненном запросе и в плане того же SELECT."""
    check_pushdown(scan)
    assert query.endswith(f".active_state WHERE changed_at > TIMESTAMP '{CUTOFF}'"), query
    plan = pg(f"""
        BEGIN;
        SET LOCAL ROLE :"owner";
        EXPLAIN (FORMAT JSON) {query};
        ROLLBACK;
    """)
    check_pushdown(json.loads(plan)[0]["Plan"])
    print(query)
    print(plan)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--xe", action="store_true")
    prepare(parser.parse_args().xe)
    metadata = """
        SELECT row_to_json(c) FROM etl.table_config c ORDER BY id;
        SELECT row_to_json(s) FROM etl.table_state s ORDER BY id;
        SELECT row_to_json(r) FROM etl.run_log r ORDER BY run_id;
    """
    before = pg(metadata)
    check_plan()
    try:
        check_boundaries()
        check_projection()
        check_wait()
        check_rollback()
        check_invalid()
        assert pg(metadata) == before, "Пробы изменили конфигурацию, состояние или журнал"
    finally:
        seed_case("empty")
