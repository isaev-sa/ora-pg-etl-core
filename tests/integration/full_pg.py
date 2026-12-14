"""Р5.4. Перезаписывает обе case_src, локальную keyed_dst и состояние in_case_full."""

import argparse
import json
import re

from fixtures import seed_case
from lab import PG_COMMAND, check_log, execute, last_run_id, pg, prepare, state


FLOW = "in_case_full"
ZERO = (0, 0, 0, 0)
BEFORE = [
    [3, 1, "old", "2025-02-01 12:01:00", "keep", 42],
    [4, 1, "filled", "2025-02-01 12:03:00", None, None],
    [4, 2, "outside", None, "stay", 23],
]
AFTER = [
    [3, 1, None, "2025-02-01 12:01:00", "keep", 42],
    [3, 2, "new", "2025-02-01 12:02:00", "auto", 17],
    *BEFORE[1:],
]


def target():
    """Читает все поля и физическую версию каждой строки из нового соединения."""
    data = pg("""
        SELECT json_build_array(region_id,id,label,changed_at::text,note,priority,ctid,xmin)
        FROM :"app".keyed_dst ORDER BY region_id,id;
    """)
    rows = [json.loads(row) for row in data.splitlines()]
    return [r[:-2] for r in rows], {tuple(r[:2]): r[-2:] for r in rows}


def seed():
    """Возвращает цель и состояние к известным значениям для независимого опыта."""
    pg(f"""
        BEGIN;
        DELETE FROM :"app".keyed_dst;
        INSERT INTO :"app".keyed_dst VALUES
            (3,1,'old','2025-02-01 12:01','keep',42),
            (4,1,'filled','2025-02-01 12:03',NULL,NULL),
            (4,2,'outside',NULL,'stay',23);
        DELETE FROM etl.table_state WHERE id='{FLOW}';
        INSERT INTO etl.table_state VALUES ('{FLOW}','2025-03-01',35,-1,'2025-03-02 00:00+00');
        COMMIT;
    """)
    assert target()[0] == BEFORE
    assert state(FLOW) == {
        "id": FLOW, "last_watermark": "2025-03-01T00:00:00", "last_load_id": 35,
        "last_run_id": -1, "updated_at": "2025-03-02T00:00:00+00:00",
    }


def attempt(setup=""):
    """Включает поток только на время попытки. Ошибка psql откатывает всю транзакцию."""
    return rf"""
        BEGIN;
        SELECT enabled AS was_enabled FROM etl.table_config WHERE id='{FLOW}' FOR UPDATE \gset
        UPDATE etl.table_config SET enabled=true WHERE id='{FLOW}';
        {setup}
        SET LOCAL ROLE :"runner";
        CALL etl.load('{FLOW}');
        RESET ROLE;
        UPDATE etl.table_config SET enabled=:'was_enabled' WHERE id='{FLOW}';
        COMMIT;
    """


def success(expected, counts, changed, *, trace_rows=None):
    """Сверяет данные, физические версии, запись журнала и все поля состояния."""
    last, saved = last_run_id(), state(FLOW)
    _, versions = target()
    if trace_rows is None:
        pg(attempt())
    else:
        # EXPLAIN в lock_relation также выводит Foreign Scan, но не выполняет его.
        trace = execute(*PG_COMMAND[:-1], "exec 2>&1\n" + PG_COMMAND[-1], sql=attempt("""
            LOAD 'auto_explain';
            SET LOCAL auto_explain.log_level=notice;
            SET LOCAL auto_explain.log_min_duration=0;
            SET LOCAL auto_explain.log_analyze=on;
            SET LOCAL auto_explain.log_nested_statements=on;
        """))
        scans = [line for line in trace.splitlines() if "Foreign Scan" in line and "actual " in line]
        assert len(scans) == 1 and f"rows={trace_rows} loops=1)" in scans[0], scans
        assert re.search(r"Query Text: CREATE TEMP TABLE etl_snapshot_\d+ ON COMMIT DROP AS SELECT "
                         r".* FROM .*case_src\nForeign Scan on case_src ", trace), scans
        print(scans[0])
    log = check_log(last, FLOW, "State-full", "oracle2pg", counts)
    after = state(FLOW)
    assert after["updated_at"] != saved["updated_at"]
    assert after == {**saved, "last_run_id": log["run_id"], "updated_at": after["updated_at"]}
    rows, current = target()
    assert rows == expected, rows
    assert {k for k in versions if versions[k] != current[k]} == changed, current
    print(FLOW, log["run_id"], log["status"], counts, after)


def check_snapshot():
    """Проверяет сценарий 07, повтор, пустой снимок и замену NULL значением."""
    seed_case("composite")
    seed()
    success(AFTER, (1, 1, 0, 0), {(3, 1)}, trace_rows=3)
    success(AFTER, ZERO, set(), trace_rows=3)
    seed_case("empty")
    success(AFTER, ZERO, set(), trace_rows=0)
    seed_case("composite")
    pg('UPDATE :"app".keyed_dst SET label=NULL WHERE region_id=4 AND id=1;')
    success(AFTER, (0, 1, 0, 0), {(4, 1)})


def check_columns():
    """Проверяет список SET, проекцию ключей и пересечение с нестандартными именами."""
    seed()
    seed_case("composite")
    result = pg(f"""
        BEGIN;
        UPDATE etl.table_config SET enabled=true WHERE id='{FLOW}';
        UPDATE :"app".keyed_dst SET changed_at=NULL WHERE region_id=4 AND id=1;
        INSERT INTO :"app".keyed_dst VALUES (3,2,'old',NULL);
        CREATE FUNCTION :"app".unexpected() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE EXCEPTION 'Обновление неизменённой колонки'; END;
        $$;
        CREATE TRIGGER unexpected BEFORE UPDATE OF id,region_id,note,priority
            ON :"app".keyed_dst FOR EACH ROW EXECUTE FUNCTION :"app".unexpected();
        CREATE TRIGGER same_time BEFORE UPDATE OF changed_at ON :"app".keyed_dst
            FOR EACH ROW WHEN (OLD.region_id=3 AND OLD.id=1) EXECUTE FUNCTION :"app".unexpected();
        CREATE TRIGGER same_label BEFORE UPDATE OF label ON :"app".keyed_dst
            FOR EACH ROW WHEN (OLD.region_id=4) EXECUTE FUNCTION :"app".unexpected();
        SET LOCAL ROLE :"runner"; CALL etl.load('{FLOW}'); RESET ROLE;
        SELECT inserted,updated FROM etl.run_log r JOIN etl.table_state s USING(id)
            WHERE id='{FLOW}' AND r.run_id=s.last_run_id;
        SELECT region_id,id,label,changed_at::time FROM :"app".keyed_dst ORDER BY region_id,id;
        ROLLBACK;
    """)
    assert result == "0|3\n3|1||12:01:00\n3|2|new|12:02:00\n4|1|filled|12:03:00\n4|2|outside|", result

    for cols, counts, expected in [
        ("NULL", "1|1", "3|1||keep\n3|2|new|auto\n4|1|filled|auto"),
        ("""ARRAY['a"b','a,b']""", "1|0", "3|1|old|keep\n3|2||auto\n4|1|filled|auto"),
    ]:
        result = pg(f"""
            BEGIN;
            SET LOCAL ROLE :"owner";
            CREATE VIEW :"filt".quoted AS
                SELECT id AS "a""b",region_id AS "a,b",label AS "Order",id::text AS row_hash
                FROM :"src".case_src;
            CREATE TEMP TABLE excluded ("a,b" int,"a""b" int,"Order" text,row_hash text DEFAULT 'auto',
                                        PRIMARY KEY ("a,b","a""b"));
            INSERT INTO excluded VALUES (3,1,'old','keep'),(4,1,'filled',DEFAULT);
            UPDATE etl.table_config SET enabled=true,source=format('%I.quoted', :'filt')::regclass,
                target='pg_temp.excluded'::regclass,key_cols=ARRAY['a"b','a,b'],load_cols={cols}
                WHERE id='{FLOW}';
            SET LOCAL ROLE :"runner"; CALL etl.load('{FLOW}'); RESET ROLE;
            SELECT inserted,updated FROM etl.run_log r JOIN etl.table_state s USING(id)
                WHERE id='{FLOW}' AND r.run_id=s.last_run_id AND status='ok' AND deleted=0 AND new_versions=0;
            SELECT * FROM excluded ORDER BY 1,2;
            ROLLBACK;
        """)
        assert result == counts + "\n" + expected, result
    print("UPDATE OF, quoted intersection, key-only projection OK")


def rejected(reason, setup="", *, log_error=False):
    """Требует исходную ошибку и полный откат, отдельно проверяет журнал вызывающей стороны."""
    saved, rows, last = state(FLOW), target(), last_run_id()
    if log_error:
        started = pg("SELECT clock_timestamp();")
    error = pg(attempt(setup), failure=True)
    assert reason in error, error
    assert last_run_id() == last and state(FLOW) == saved and target() == rows
    if log_error:
        message = error.replace("'", "''")
        pg(f"""
            SET ROLE :"runner";
            CALL etl.log_load_error('{FLOW}','{started}','error','{message}');
        """)
        log = check_log(last, FLOW, "State-full", "oracle2pg", ZERO, error)
        assert log["error"] == error and state(FLOW) == saved and target() == rows
        print(FLOW, log["run_id"], log["status"], ZERO, saved)
    print("rejected", reason)


def check_failures():
    """Отличает ошибки до записи от подавления и искажения DML триггерами."""
    seed()
    guard = """
        CREATE FUNCTION :"app".unexpected() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE EXCEPTION 'Преждевременный DML'; END;
        $$;
        CREATE TRIGGER unexpected BEFORE INSERT OR UPDATE OR DELETE ON :"app".keyed_dst
            FOR EACH STATEMENT EXECUTE FUNCTION :"app".unexpected();
    """
    for case, kind, region in [
        ("nulls", "NULL в ключе", "null"),
        ("versions", "повтор ключа", "5"),
        ("first", "повтор ключа", "9"),
    ]:
        seed_case(case)
        if case == "first":
            seed_case(case, append=True)
        rejected(f'Поток {FLOW}: {kind} полного снимка, ключ {{"region_id":{region},"id":1}}', guard)

    seed_case("composite")
    rejected("source failure", guard + f"""
        SET LOCAL ROLE :"owner";
        CREATE FUNCTION :"filt".fail(text) RETURNS text LANGUAGE plpgsql AS $$
            BEGIN RAISE EXCEPTION 'source failure'; END;
        $$;
        CREATE VIEW :"filt".broken AS SELECT region_id,id,:"filt".fail(label) AS label,changed_at
            FROM :"src".case_src;
        UPDATE etl.table_config SET source=format('%I.broken', :'filt')::regclass WHERE id='{FLOW}';
    """, log_error=True)
    for event, action, reason in [
        ("UPDATE", "RETURN NULL;", "ожидалось строк upsert 1, записано 0"),
        ("INSERT", "IF NEW.id=2 THEN RETURN NULL; END IF; RETURN NEW;", "записано 0"),
        ("UPDATE", "NEW.label:='wrong'; RETURN NEW;", "не соответствует набору изменений"),
    ]:
        rejected(reason, f"""
            CREATE FUNCTION :"app".interfere() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN {action} END;
            $$;
            CREATE TRIGGER interfere BEFORE {event} ON :"app".keyed_dst
                FOR EACH ROW EXECUTE FUNCTION :"app".interfere();
        """)
    for table in ("snapshot", "changes"):
        rejected("already exists", rf"""
            SELECT last_value+1 AS next FROM etl.run_log_run_id_seq \gset
            SET LOCAL ROLE :"runner";
            CREATE TEMP TABLE etl_{table}_:next (dummy int);
        """)
    seed_case("error", append=True)
    rejected("violates check constraint", log_error=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--xe", action="store_true")
    prepare(parser.parse_args().xe)
    config = f"SELECT to_jsonb(c) FROM etl.table_config c WHERE id='{FLOW}';"
    before = pg(config)
    try:
        check_snapshot()
        check_columns()
        check_failures()
        assert pg(config) == before, "Изменилась конфигурация in_case_full"
    finally:
        seed_case("empty")
