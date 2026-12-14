"""Р5.7. Выделенный контур, обе case_src, event_dst и состояние in_event/out_event."""

import argparse
from collections import Counter
import json
import re

from delta import nodes
from fixtures import CASES, seed_case
from lab import PG_COMMAND, check_log, execute, last_run_id, oracle, pg, prepare, state


FLOWS = {
    "in_event": ("oracle2pg", "src", "app"),
    "out_event": ("pg2oracle", "app", "dst"),
}
OLD = ("old", "2030-01-01 00:00:00.000000")


def target(flow):
    """Читает обе колонки и все копии после завершения CALL в новом соединении."""
    if flow == "in_event":
        data = pg("""
            SELECT json_build_array(label,to_char(changed_at,'YYYY-MM-DD HH24:MI:SS.US'))
            FROM :"app".event_dst;
        """)
    else:
        data = oracle("""
            select json_array(label,to_char(changed_at,'YYYY-MM-DD HH24:MI:SS.FF6') null on null)
            from event_dst;
        """)
    return Counter(tuple(json.loads(line)) for line in data.splitlines() if line.strip())


def seed():
    """Метка старой строки цели заведомо больше всех меток источника."""
    pg(f"""
        BEGIN;
        DELETE FROM :"app".event_dst;
        INSERT INTO :"app".event_dst VALUES ('{OLD[0]}','{OLD[1]}');
        DELETE FROM etl.table_state WHERE id IN ('in_event','out_event');
        INSERT INTO etl.table_state(id,last_load_id,last_run_id,updated_at)
        VALUES ('in_event',35,-1,'2025-01-01'), ('out_event',35,-1,'2025-01-01');
        COMMIT;
    """)
    oracle(f"""
        delete from event_dst;
        insert into event_dst values ('{OLD[0]}',timestamp '{OLD[1]}');
        commit;
    """)
    for flow in FLOWS:
        assert target(flow) == Counter([OLD]) and state(flow)["last_watermark"] is None


def attempt(flow, setup="", cleanup=""):
    """Подставляет case_src для граничных наборов и восстанавливает настройки до коммита."""
    _, source, _ = FLOWS[flow]
    return f"""
        BEGIN;
        CREATE TEMP TABLE saved ON COMMIT DROP AS
            SELECT * FROM etl.table_config WHERE id='{flow}';
        UPDATE etl.table_config SET enabled=true, source=format('%I.case_src', :'{source}')::regclass
            WHERE id='{flow}';
        {setup}
        SET LOCAL ROLE :"runner";
        CALL etl.load('{flow}');
        RESET ROLE;
        {cleanup}
        UPDATE etl.table_config c SET enabled=s.enabled, source=s.source,
            load_cols=s.load_cols, safety_lag=s.safety_lag FROM saved s WHERE c.id=s.id;
        COMMIT;
    """


def success(flow, expected, added, watermark, options):
    """Сверяет чтение, операции на цели, весь накопленный набор, журнал и состояние."""
    direction, _, schema = FLOWS[flow]
    table = f':"{schema}".event_dst'
    # На foreign table PostgreSQL не допускает триггер TRUNCATE.
    actions = "INSERT OR UPDATE OR DELETE" + (" OR TRUNCATE" if schema == "app" else "")
    setup = f"""
        UPDATE etl.table_config SET {options} WHERE id='{flow}';
        CREATE FUNCTION pg_temp.observe() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE NOTICE 'event % %', TG_LEVEL, TG_OP; RETURN NULL; END;
        $$;
        CREATE TRIGGER operations AFTER {actions} ON {table}
            FOR EACH STATEMENT EXECUTE FUNCTION pg_temp.observe();
        CREATE TRIGGER writes AFTER INSERT OR UPDATE OR DELETE ON {table}
            FOR EACH ROW EXECUTE FUNCTION pg_temp.observe();
        LOAD 'auto_explain';
        SET LOCAL auto_explain.log_level=notice;
        SET LOCAL auto_explain.log_analyze=on;
        SET LOCAL auto_explain.log_nested_statements=on;
        SET LOCAL auto_explain.log_format=json;
        SET LOCAL auto_explain.log_min_duration=0;
    """
    cleanup = f"""
        SET LOCAL auto_explain.log_min_duration=-1;
        DROP TRIGGER writes ON {table};
        DROP TRIGGER operations ON {table};
    """
    last, before = last_run_id(), state(flow)
    trace = execute(*PG_COMMAND[:-1], "exec 2>&1\n" + PG_COMMAND[-1], sql=attempt(flow, setup, cleanup))
    writes = re.findall(r"NOTICE:  event (\w+ \w+)", trace)
    assert writes == (["ROW INSERT"] * len(added) + ["STATEMENT INSERT"] if added else []), writes
    plans = [json.JSONDecoder().raw_decode(trace, m.end())[0]
             for m in re.finditer(r"duration: [\d.]+ ms  plan:\n", trace)]
    scans = [n for plan in plans for n in nodes(plan["Plan"])
             if n.get("Relation Name") in ("case_src", "event_dst") and "Scan" in n["Node Type"]
             and n.get("Actual Loops", 0)]
    assert len(scans) == 1 and scans[0]["Relation Name"] == "case_src", scans
    assert (scans[0]["Actual Rows"], scans[0]["Actual Loops"]) == (len(added), 1), scans
    counts = (len(added), 0, 0, 0)
    log = check_log(last, flow, "Event-append", direction, counts)
    after = state(flow)
    assert after["updated_at"] != before["updated_at"]
    assert after == {**before, "last_run_id": log["run_id"], "last_watermark": watermark,
                     "updated_at": after["updated_at"]}, after
    rows = target(flow)
    assert rows == expected, (rows - expected, expected - rows)
    print(flow, log["run_id"], "ok", counts, scans[0]["Node Type"], watermark, rows.total())


def rejected(flow, setup, reason):
    """Проверяет полный откат и запись исходной ошибки отдельным вызовом runner."""
    last, before, rows = last_run_id(), state(flow), target(flow)
    started = pg("SELECT clock_timestamp();")
    output = pg(attempt(flow, setup), failure=True)
    assert reason in output, output
    assert last_run_id() == last and state(flow) == before and target(flow) == rows
    error = output[output.index("ERROR:"):]
    pg(f"""
        SET ROLE :"runner";
        CALL etl.log_load_error('{flow}','{started}','error','{error.replace("'", "''")}');
    """)
    counts = (0, 0, 0, 0)
    log = check_log(last, flow, "Event-append", FLOWS[flow][0], counts, error)
    assert log["error"] == error and state(flow) == before and target(flow) == rows
    print(flow, log["run_id"], "error", counts, reason, before)


def check_errors():
    """Подавляет одну из десяти вставок, затем вызывает ошибки СУБД и проверку до DML."""
    for flow, (_, _, schema) in FLOWS.items():
        rejected(flow, f"""
            CREATE FUNCTION pg_temp.skip_one() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN IF NEW.label='second' THEN RETURN NULL; END IF; RETURN NEW; END;
            $$;
            CREATE TRIGGER suppress BEFORE INSERT ON :"{schema}".event_dst
                FOR EACH ROW EXECUTE FUNCTION pg_temp.skip_one();
        """, "ожидалось 10 событий, вставлено 9")
    rejected("in_event", """
        ALTER TABLE :"app".event_dst ADD CONSTRAINT reject_second CHECK (label <> 'second');
    """, 'violates check constraint "reject_second"')
    rejected("out_event", """
        INSERT INTO :"app".case_src VALUES (1,1,repeat('x',61),'2025-02-02');
    """, "ORA-12899")
    rejected("out_event", """
        INSERT INTO :"app".case_src VALUES (1,1,'','2025-02-02');
        CREATE FUNCTION pg_temp.guard() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE EXCEPTION 'Преждевременная вставка'; END;
        $$;
        CREATE TRIGGER guard BEFORE INSERT ON :"dst".event_dst
            FOR EACH STATEMENT EXECUTE FUNCTION pg_temp.guard();
    """, "пустая строка в колонке label")


def check_events():
    """Проверяет 05, 06, 10, 19, 21 на одинаковой последовательности коммитов."""
    seed()
    expected = Counter([OLD])

    def deliver(added, watermark, options="load_cols=NULL"):
        expected.update(added)
        for flow in FLOWS:
            success(flow, expected, added, watermark, options)

    seed_case("epoch")
    for name in ("ties", "nulls", "composite"):
        seed_case(name, append=True)
    anchor = "2025-02-01T12:05:00"
    window = [row[2:] for row in CASES["ties"] + CASES["nulls"][:1] + CASES["composite"]]
    deliver([CASES["epoch"][2][2:], *window], anchor)
    seed_case("late", append=True)
    window.append(CASES["late"][2][2:])
    deliver(window, anchor, "load_cols=ARRAY['changed_at','label']")
    deliver(window, anchor)
    deliver([], anchor, "safety_lag='0'")
    seed_case("peer", append=True)
    check_errors()
    # Техническая метка участвует в продвижении состояния, но отсутствует в INSERT.
    deliver([("second", None)], "2025-02-01T12:06:00", "safety_lag='0', load_cols=ARRAY['label']")
    deliver([], "2025-02-01T12:06:00", "safety_lag='0'")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--xe", action="store_true")
    prepare(parser.parse_args().xe)
    config = "SELECT to_jsonb(c) FROM etl.table_config c WHERE id IN ('in_event','out_event') ORDER BY id;"
    saved = pg(config)
    try:
        check_events()
        assert pg(config) == saved, "Изменились настройки событий"
    finally:
        seed_case("empty")
