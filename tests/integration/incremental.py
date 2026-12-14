"""Р5.8. На выделенном стенде заменяет обе case_src, keyed_dst и состояния in_case/out_case."""

import argparse
from collections import Counter
import json
import re

from delta import check_explain, seed_state, source_scan
from fixtures import CASES, seed_rows
from full_oracle import target as oracle_target
from lab import PG_COMMAND, check_log, execute, last_run_id, oracle, pg, prepare, state


FLOWS = {"in_case": ("oracle2pg", "app"), "out_case": ("pg2oracle", "dst")}
OLD = "2025-02-01 10:00:00.000000"
NEW = "2025-02-01 10:05:00.000000"
BEFORE = [
    (3, 1, "old", OLD, "keep", 42),
    (9, 9, "outside", "2030-01-01 00:00:00.000000", "stay", 23),
]
TRACE = """
    LOAD 'auto_explain';
    SET LOCAL auto_explain.log_level=notice;
    SET LOCAL auto_explain.log_analyze=on;
    SET LOCAL auto_explain.log_nested_statements=on;
    SET LOCAL auto_explain.log_format=json;
    SET LOCAL auto_explain.log_min_duration=0;
"""


def target(flow):
    """Читает все строки в новом соединении, дополнительно возвращает физические PK Oracle."""
    if flow == "out_case":
        rows = oracle_target()
        return [tuple(r[2:]) for r in rows], {tuple(r[2:4]): tuple(r[:2]) for r in rows}
    data = pg("""
        SELECT json_build_array(region_id,id,label,to_char(changed_at,'YYYY-MM-DD HH24:MI:SS.US'),
                                note,priority)
        FROM :"app".keyed_dst ORDER BY region_id,id;
    """)
    return [tuple(json.loads(row)) for row in data.splitlines()], {}


def seed():
    """У цели есть строка для замены и строка с меткой выше всех меток источника."""
    pg(f"""
        BEGIN;
        DELETE FROM :"app".keyed_dst;
        INSERT INTO :"app".keyed_dst VALUES
            (3,1,'old','{OLD}','keep',42), (9,9,'outside','2030-01-01','stay',23);
        {seed_state("in_case", None)}
        {seed_state("out_case", None)}
        COMMIT;
    """)
    oracle(f"""
        delete from keyed_dst;
        insert into keyed_dst values (8,-51,3,1,'old',timestamp '{OLD}','keep',42);
        insert into keyed_dst values (9,-51,9,9,'outside',timestamp '2030-01-01 00:00:00','stay',23);
        commit;
    """)
    for flow in FLOWS:
        keys = {(3, 1): (8, -51), (9, 9): (9, -51)} if flow == "out_case" else {}
        assert target(flow) == (BEFORE, keys)
        assert state(flow)["last_watermark"] is None


def attempt(flow, setup, cleanup=""):
    """Включает профиль только на время вызова. Ошибка psql откатывает всю попытку."""
    return f"""
        BEGIN;
        CREATE TEMP TABLE saved ON COMMIT DROP AS SELECT * FROM etl.table_config WHERE id='{flow}';
        UPDATE etl.table_config SET enabled=true WHERE id='{flow}';
        {setup}
        SET LOCAL ROLE :"runner";
        CALL etl.load('{flow}');
        RESET ROLE;
        {cleanup}
        UPDATE etl.table_config c SET enabled=s.enabled,load_cols=s.load_cols,key_cols=s.key_cols,
            safety_lag=s.safety_lag FROM saved s WHERE c.id=s.id;
        COMMIT;
    """


def success(flow, source_count, expected, watermark, options):
    """Сверяет сырую дельту, логические счётчики, физические операции и все поля после фиксации."""
    direction, schema = FLOWS[flow]
    table = f':"{schema}".keyed_dst'
    previous, keys = target(flow)
    old = {row[:2]: row for row in previous}
    added = [row[:2] for row in expected if row[:2] not in old]
    changed = [row[:2] for row in expected if row[:2] in old and old[row[:2]] != row]
    last, before = last_run_id(), state(flow)
    configure = f"UPDATE etl.table_config SET {options} WHERE id='{flow}';" if options else ""
    setup = configure + f"""
        CREATE FUNCTION pg_temp.observe() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF TG_LEVEL='STATEMENT' THEN
                RAISE NOTICE 'statement %', TG_OP;
            ELSIF TG_OP='DELETE' THEN
                RAISE NOTICE 'physical % %, %', TG_OP, OLD.region_id, OLD.id;
            ELSE
                RAISE NOTICE 'physical % %, %', TG_OP, NEW.region_id, NEW.id;
            END IF;
            RETURN NULL;
        END;
        $$;
        CREATE TRIGGER writes AFTER INSERT OR UPDATE OR DELETE ON {table}
            FOR EACH ROW EXECUTE FUNCTION pg_temp.observe();
        CREATE TRIGGER operations AFTER INSERT OR UPDATE OR DELETE ON {table}
            FOR EACH STATEMENT EXECUTE FUNCTION pg_temp.observe();
    """ + TRACE
    cleanup = f"""
        SET LOCAL auto_explain.log_min_duration=-1;
        DROP TRIGGER writes ON {table};
        DROP TRIGGER operations ON {table};
    """
    trace = execute(*PG_COMMAND[:-1], "exec 2>&1\n" + PG_COMMAND[-1], sql=attempt(flow, setup, cleanup))
    counts = (len(added), len(changed), 0, 0)
    log = check_log(last, flow, "State-incremental", direction, counts)
    _, scan = source_scan(trace, log["run_id"], "case_src", source_count)
    writes = re.findall(r"NOTICE:  physical (\w+) (-?\d+), (-?\d+)", trace)
    actions = [("INSERT", *k) for k in added]
    for key in changed:
        if flow == "out_case":
            actions.extend([("DELETE", *key), ("INSERT", *key)])
        else:
            actions.append(("UPDATE", *key))
    assert Counter((op, int(r), int(i)) for op, r, i in writes) == Counter(actions), writes
    if not actions:
        assert "NOTICE:  statement " not in trace, writes

    after = state(flow)
    assert after["updated_at"] != before["updated_at"]
    assert after == {**before, "last_run_id": log["run_id"], "last_watermark": watermark,
                     "updated_at": after["updated_at"]}, after
    rows, current = target(flow)
    assert rows == sorted(expected), (rows, expected)
    if flow == "out_case":
        assert all(current[k] == pk for k, pk in keys.items()), current
        assert all(current[k][0] == 7 and current[k][1] > 0 for k in added), current
    print(flow, log["run_id"], "ok", counts, scan["Node Type"], source_count, watermark, writes)


def rejected(flow, reason, *, dml=False):
    """При спорных данных запрещает начало DML. Для проверки отката срывает реальную запись."""
    direction, schema = FLOWS[flow]
    event = "AFTER INSERT OR UPDATE" if dml else "BEFORE INSERT OR UPDATE OR DELETE"
    level = "ROW" if dml else "STATEMENT"
    last, before, rows = last_run_id(), state(flow), target(flow)
    started = pg("SELECT clock_timestamp();")
    output = pg(attempt(flow, f"""
        CREATE FUNCTION pg_temp.guard() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE EXCEPTION 'guard % %', TG_WHEN, TG_OP; END;
        $$;
        CREATE TRIGGER guard {event} ON :"{schema}".keyed_dst
            FOR EACH {level} EXECUTE FUNCTION pg_temp.guard();
    """), failure=True)
    assert reason in output, output
    assert last_run_id() == last and state(flow) == before and target(flow) == rows
    error = output[output.index("ERROR:"):]
    pg(f"""
        SET ROLE :"runner";
        CALL etl.log_load_error('{flow}','{started}','error','{error.replace("'", "''")}');
    """)
    counts = (0, 0, 0, 0)
    log = check_log(last, flow, "State-incremental", direction, counts, error)
    assert log["error"] == error and state(flow) == before and target(flow) == rows
    print(flow, log["run_id"], "error", counts, reason, before)


def check_versions():
    """Проверяет 01, 04–06, 17–18 и 21 на одной последовательности коммитов обоих источников."""
    seed()
    expected = {r[:2]: r for r in BEFORE}

    def deliver(rows, count, watermark, *changes, options=""):
        seed_rows(rows)
        expected.update((r[:2], r) for r in changes)
        for flow in FLOWS:
            success(flow, count, list(expected.values()), watermark, options)

    epoch = CASES["epoch"]
    deliver([*epoch, (1, 4, "no timestamp", None)], 1, "1970-01-01T00:00:00.000001",
            (*epoch[2], "auto", 17))
    versions = [(3, 1, "B", NEW), (3, 2, "A", NEW), (3, 1, "A", OLD), (3, 2, "A", NEW)]
    anchor = "2025-02-01T10:05:00"
    deliver(versions, 4, anchor, (3, 1, "B", NEW, "keep", 42), (3, 2, "A", NEW, "auto", 17))
    # Без изменения источника и настроек метка 10:00 уже на границе.
    for flow in FLOWS:
        success(flow, 3, list(expected.values()), anchor, "")
    # Расширяем окно, чтобы проверить обратный порядок всех четырёх строк.
    deliver(reversed(versions), 4, anchor, options="safety_lag='6 minutes', key_cols=ARRAY['id','region_id']")
    deliver([], 0, anchor)

    late = "2025-02-01 10:00:00.000001"
    deliver([(4, 1, "late", late), (4, 2, "cutoff", OLD), (4, 3, "outside", "2025-02-01 09:59:59")],
            1, anchor, (4, 1, "late", late, "auto", 17))
    fresh = "2025-02-01 10:06:00.000000"
    deliver([(3, 1, "A", NEW), (5, 2, None, NEW), (3, 1, None, fresh),
             (5, 2, None, NEW), (3, 1, "B", NEW)], 5, "2025-02-01T10:06:00",
            (3, 1, None, fresh, "keep", 42), (5, 2, None, NEW, "auto", 17), options="load_cols=NULL")

    # Метка участвует в выборе версии, но прежнее значение цели сохраняется.
    projection = "load_cols=ARRAY['id','label','region_id']"
    deliver([(3, 1, "B", "2025-02-01 10:07:00"), (3, 1, "C", fresh),
             (4, 1, "late", "2025-02-01 10:10:00")], 3, "2025-02-01T10:10:00",
            (3, 1, "B", fresh, "keep", 42), options=projection)
    deliver([(3, 1, "B", "2025-02-01 10:11:00")] * 2, 2, "2025-02-01T10:11:00", options=projection)
    deliver([(3, 1, value, "2025-02-01 10:12:00") for value in ("A", "B")],
            2, "2025-02-01T10:12:00", options="load_cols=ARRAY['id','region_id']")
    # Oracle не представит пустую строку, но в запись попадает только свежая версия.
    seed_rows([(3, 1, "", "2025-02-01 10:11:00"), (3, 1, "B", "2025-02-01 10:12:00")])
    success("out_case", 2, list(expected.values()), "2025-02-01T10:12:00", projection)


def check_errors():
    """Новые максимумы при ошибках не должны сдвинуть сохранённую метку."""
    stamp = "2025-02-02 10:05:00"
    for left in ("A", None):
        seed_rows([(6, 2, "valid", stamp), (3, 1, left, stamp), (3, 1, "B", stamp)])
        for flow in FLOWS:
            rejected(flow, f'Поток {flow}: разные данные на максимальной метке дельты, '
                           'ключ {"region_id":3,"id":1}')
    for region, key in ((None, 1), (3, None)):
        seed_rows([(region, key, "bad", stamp)])
        bad = json.dumps({"region_id": region, "id": key}, separators=(",", ":"))
        for flow in FLOWS:
            rejected(flow, f"Поток {flow}: NULL в ключе дельты, ключ {bad}")
    seed_rows([(3, 1, "", stamp)])
    rejected("out_case", "Поток out_case: пустая строка в колонке label")
    seed_rows([(3, 1, "rollback", stamp)])
    rejected("in_case", "guard AFTER UPDATE", dml=True)
    rejected("out_case", "guard AFTER INSERT", dml=True)


def check_plan():
    """Сценарий 14 через публичный вход с откатом тестовых данных и настроек."""
    sql = f"""
        BEGIN;
        DELETE FROM :"app".state_dst;
        UPDATE etl.table_config SET enabled=true WHERE id='in_state';
        {seed_state("in_state", "2025-01-01 02:51:35.123456")}
        {TRACE}
        SET LOCAL ROLE :"runner";
        CALL etl.load('in_state');
        RESET ROLE;
        SET LOCAL auto_explain.log_min_duration=-1;
        SELECT 'result=' || json_build_array(r.run_id,r.status,r.inserted,r.updated,r.deleted,r.new_versions,
                                             s.last_watermark)
        FROM etl.run_log r JOIN etl.table_state s ON r.run_id=s.last_run_id AND r.id=s.id
        WHERE r.id='in_state';
        SELECT 'row=' || json_build_array(id,label,changed_at) FROM :"app".state_dst ORDER BY id;
        ROLLBACK;
    """
    trace = execute(*PG_COMMAND[:-1], "exec 2>&1\n" + PG_COMMAND[-1], sql=sql)
    result, = [json.loads(line[7:]) for line in trace.splitlines() if line.startswith("result=")]
    assert result[1:] == ["ok", 5, 0, 0, 0, "2025-01-01T02:51:35.123456"], result
    rows = [json.loads(line[4:]) for line in trace.splitlines() if line.startswith("row=")]
    assert rows == [[i, f"sample-{i}", f"2025-01-01T02:46:{i - 9960}"] for i in range(9996, 10001)], rows
    print("in_state", result)
    check_explain(*source_scan(trace, result[0], "state_src", 5))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--xe", action="store_true")
    prepare(parser.parse_args().xe)
    config = "SELECT to_jsonb(c) FROM etl.table_config c ORDER BY id;"
    saved = pg(config)
    try:
        check_plan()
        check_versions()
        check_errors()
        assert pg(config) == saved, "Изменилась конфигурация потоков"
    finally:
        seed_rows([])
