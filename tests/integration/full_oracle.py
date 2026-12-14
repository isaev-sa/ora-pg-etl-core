"""Р5.5. Выделенный контур, обе case_src, Oracle keyed_dst и состояние out_case_full."""

import argparse
from collections import Counter
import json
import re

from fixtures import seed_case
from lab import PG_COMMAND, check_log, execute, last_run_id, oracle, pg, prepare, state


FLOW = "out_case_full"
ZERO = (0, 0, 0, 0)
BEFORE = [
    [8, -51, 3, 1, "old", "2025-02-01 12:01:00.000000", "keep", 42],
    [8, -52, 4, 1, "filled", "2025-02-01 12:03:00.000000", "same", 22],
    [9, -51, 4, 2, "outside", None, "stay", 23],
]


def target():
    """Читает все поля, включая фактический PK, в новом соединении SQL*Plus."""
    data = oracle("""
        select json_array(batch_no,record_no,region_id,id,label,
                          to_char(changed_at,'YYYY-MM-DD HH24:MI:SS.FF6'),note,priority null on null)
        from keyed_dst order by region_id,id;
    """)
    return [json.loads(row) for row in data.splitlines() if row.strip()]


def seed():
    """Две строки имеют общий record_no, две другие совпадают по batch_no."""
    oracle("""
        delete from keyed_dst;
        insert into keyed_dst values (8,-51,3,1,'old',timestamp '2025-02-01 12:01:00','keep',42);
        insert into keyed_dst values (8,-52,4,1,'filled',timestamp '2025-02-01 12:03:00','same',22);
        insert into keyed_dst values (9,-51,4,2,'outside',null,'stay',23);
        commit;
    """)
    assert target() == BEFORE
    pg(f"""
        BEGIN;
        DELETE FROM etl.table_state WHERE id='{FLOW}';
        INSERT INTO etl.table_state VALUES ('{FLOW}','2025-03-01',35,-1,'2025-03-02 00:00+00');
        COMMIT;
    """)
    assert state(FLOW) == {
        "id": FLOW, "last_watermark": "2025-03-01T00:00:00", "last_load_id": 35,
        "last_run_id": -1, "updated_at": "2025-03-02T00:00:00+00:00",
    }


def attempt(setup="", cleanup=""):
    """Выполняет один CALL от runner и возвращает исходные настройки перед коммитом."""
    return rf"""
        BEGIN;
        SELECT enabled,coalesce(load_cols::text,'') AS cols FROM etl.table_config
            WHERE id='{FLOW}' FOR UPDATE \gset
        UPDATE etl.table_config SET enabled=true WHERE id='{FLOW}';
        {setup}
        SET LOCAL ROLE :"runner";
        CALL etl.load('{FLOW}');
        RESET ROLE;
        {cleanup}
        UPDATE etl.table_config SET enabled=:'enabled',load_cols=nullif(:'cols','')::text[]
            WHERE id='{FLOW}';
        COMMIT;
    """


TRACE = """
    CREATE FUNCTION :"dst".observe() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN
        IF TG_LEVEL = 'STATEMENT' THEN
            RAISE NOTICE 'statement %', TG_OP;
        ELSIF TG_OP = 'DELETE' THEN
            RAISE NOTICE 'physical DELETE %, %', OLD.region_id, OLD.id;
        ELSE
            RAISE NOTICE 'physical % %, %', TG_OP, NEW.region_id, NEW.id;
        END IF;
        RETURN NULL;
    END;
    $$;
    CREATE TRIGGER observed AFTER DELETE OR INSERT OR UPDATE ON :"dst".keyed_dst
        FOR EACH ROW EXECUTE FUNCTION :"dst".observe();
    CREATE TRIGGER statements AFTER DELETE OR INSERT OR UPDATE ON :"dst".keyed_dst
        FOR EACH STATEMENT EXECUTE FUNCTION :"dst".observe();
    LOAD 'auto_explain';
    SET LOCAL auto_explain.log_level=notice;
    SET LOCAL auto_explain.log_min_duration=0;
    SET LOCAL auto_explain.log_analyze=on;
    SET LOCAL auto_explain.log_nested_statements=on;
"""
STOP_TRACE = """
    SET LOCAL auto_explain.log_min_duration=-1;
    DROP TRIGGER observed ON :"dst".keyed_dst;
    DROP TRIGGER statements ON :"dst".keyed_dst;
    DROP FUNCTION :"dst".observe();
"""


def success(expected, source_rows, *, added=(), changed=(), setup="", cleanup=""):
    """Сверяет единственное чтение, физические операции, журнал, состояние и все строки."""
    last, saved = last_run_id(), state(FLOW)
    trace = execute(*PG_COMMAND[:-1], "exec 2>&1\n" + PG_COMMAND[-1],
                    sql=attempt(setup + TRACE, STOP_TRACE + cleanup))
    scans = [s for s in trace.splitlines() if "Scan on case_src " in s and "actual " in s]
    assert len(scans) == 1 and f"rows={source_rows} loops=1)" in scans[0], scans
    assert re.search(r"CREATE TEMP TABLE etl_snapshot_\d+ ON COMMIT DROP AS SELECT .* FROM .*case_src\n"
                     r"Seq Scan on case_src ", trace), scans
    physical = re.findall(r"NOTICE:  physical (\w+) (\d+), (\d+)", trace)
    actions = [(op, str(r), str(i)) for op, keys in
               (("DELETE", changed), ("INSERT", changed + added)) for r, i in keys]
    assert Counter(physical) == Counter(actions), physical
    statements = re.findall(r"NOTICE:  statement (\w+)", trace)
    assert Counter(statements) == Counter(
        (["DELETE", "INSERT"] if changed else []) + (["INSERT"] if added else [])
    ), statements
    counts = (len(added), len(changed), 0, 0)
    log = check_log(last, FLOW, "State-full", "pg2oracle", counts)
    after = state(FLOW)
    assert after["updated_at"] != saved["updated_at"]
    assert after == {**saved, "last_run_id": log["run_id"], "updated_at": after["updated_at"]}
    rows = target()
    assert len(rows) == len(expected), rows
    for row, wanted in zip(rows, expected):
        if wanted[1] is None:
            assert row[1] > 0, row
            wanted = [wanted[0], row[1], *wanted[2:]]
        assert row == wanted, (row, wanted)
    print(FLOW, log["run_id"], "ok", counts, physical, rows)
    return rows


def check_snapshot():
    """Проверяет 17 в полном режиме, отсутствие DML, обе проекции и разные DEFAULT."""
    seed()
    seed_case("composite")
    rows = success([
        [8, -51, 3, 1, None, BEFORE[0][5], "keep", 42],
        [7, None, 3, 2, "new", "2025-02-01 12:02:00.000000", "auto", 17],
        *BEFORE[1:],
    ], 3, added=((3, 2),), changed=((3, 1),))
    success(rows, 3)
    seed_case("empty")
    success(rows, 0)

    # changed_at исключён из проекции. Сохраняются и прежняя дата, и NULL.
    pg("""INSERT INTO :"app".case_src VALUES (3,1,' ',NULL),(4,2,'edited','2025-03-01');""")
    rows[0][4], rows[3][4] = " ", "edited"
    success(rows, 2, changed=((3, 1), (4, 2)), setup=f"""
        UPDATE etl.table_config SET load_cols=ARRAY['id','label','region_id'] WHERE id='{FLOW}';
    """)
    seed_case("first")
    assert pg("""
        SELECT atthasdef FROM pg_attribute WHERE attrelid=format('%I.keyed_dst', :'dst')::regclass
            AND attname='note';
    """) == "f"
    rows = success([*rows, [7, None, 9, 1, "first", "2025-02-01 12:05:00.000000", "local", 17]],
                   1, added=((9, 1),), setup=f"""
        ALTER FOREIGN TABLE :"dst".keyed_dst ALTER note SET DEFAULT 'local';
        UPDATE etl.table_config SET load_cols=NULL WHERE id='{FLOW}';
    """, cleanup='ALTER FOREIGN TABLE :"dst".keyed_dst ALTER note DROP DEFAULT;')

    # Единственное отличие от предыдущей версии — микросекунда в переносимой дате.
    pg("""UPDATE :"app".case_src SET changed_at=changed_at + interval '1 microsecond';""")
    rows[-1][5] = "2025-02-01 12:05:00.000001"
    success(rows, 1, changed=((9, 1),))
    success(rows, 1)


GUARD = """
    CREATE FUNCTION :"dst".unexpected() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'Преждевременный DML'; END;
    $$;
    CREATE TRIGGER unexpected BEFORE INSERT OR DELETE OR UPDATE ON :"dst".keyed_dst
        FOR EACH STATEMENT EXECUTE FUNCTION :"dst".unexpected();
"""


def rejected(reason, setup="", *, before_dml=True, log_error=False):
    """Проверяет момент отказа, откат и отдельную запись вызывающей стороны."""
    last, saved, rows = last_run_id(), state(FLOW), target()
    started = pg("SELECT clock_timestamp();")
    output = pg(attempt(setup + GUARD if before_dml else setup), failure=True)
    assert reason in output, output
    assert last_run_id() == last and state(FLOW) == saved and target() == rows
    if log_error:
        error = output[output.index("ERROR:"):]
        message = error.replace("'", "''")
        pg(f"""
            SET ROLE :"runner";
            CALL etl.log_load_error('{FLOW}','{started}','error','{message}');
        """)
        log = check_log(last, FLOW, "State-full", "pg2oracle", ZERO, error)
        assert log["error"] == error and state(FLOW) == saved and target() == rows
        print(FLOW, log["run_id"], log["status"], ZERO, saved)
    print("rejected", reason)
    return output


def check_failures():
    """Вызывает ошибки чтения, валидации снимка и реальной вставки после DELETE."""
    seed()
    for case, kind, region in [
        ("nulls", "NULL в ключе", "null"),
        ("versions", "повтор ключа", "5"),
        ("first", "повтор ключа", "9"),
    ]:
        seed_case(case)
        if case == "first":
            seed_case(case, append=True)
        rejected(f'Поток {FLOW}: {kind} полного снимка, ключ {{"region_id":{region},"id":1}}')
    seed_case("composite")
    rejected("пустая строка в колонке label", """UPDATE :"app".case_src SET label='' WHERE id=2;""")
    rejected("row-level security", 'ALTER TABLE :"app".case_src ENABLE ROW LEVEL SECURITY;',
             log_error=True)
    for event, action, reason in [
        ("DELETE", "RETURN NULL;", "ожидалось прежних версий 1, удалено 0"),
        ("INSERT", "RETURN NULL;", "ожидалось замен 1, вставлено 0"),
        ("INSERT", "IF NEW.id=2 THEN RETURN NULL; END IF; RETURN NEW;", "ожидалось новых строк 1, вставлено 0"),
        ("INSERT", "NEW.note:='lost'; RETURN NEW;", "не соответствует набору изменений"),
    ]:
        rejected(reason, f"""
            CREATE FUNCTION :"dst".interfere() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN {action} END;
            $$;
            CREATE TRIGGER interfere BEFORE {event} ON :"dst".keyed_dst
                FOR EACH ROW EXECUTE FUNCTION :"dst".interfere();
        """, before_dml=False)
    output = rejected("ORA-12899", """
        DELETE FROM :"app".case_src;
        INSERT INTO :"app".case_src VALUES (3,1,repeat('x',61),NULL);
        CREATE FUNCTION :"dst".check_deleted() RETURNS trigger LANGUAGE plpgsql
        SET search_path = pg_catalog, :"dst", pg_temp AS $$
        BEGIN
            IF EXISTS (SELECT FROM keyed_dst WHERE region_id=3 AND id=1) THEN
                RAISE EXCEPTION 'Прежняя версия осталась';
            END IF;
            RAISE NOTICE 'old row deleted';
            RETURN NEW;
        END;
        $$;
        CREATE TRIGGER check_deleted BEFORE INSERT ON :"dst".keyed_dst
            FOR EACH ROW EXECUTE FUNCTION :"dst".check_deleted();
    """, before_dml=False, log_error=True)
    assert "NOTICE:  old row deleted" in output and "INSERT INTO" in output, output


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--xe", action="store_true")
    prepare(parser.parse_args().xe)
    config = f"SELECT to_jsonb(c) FROM etl.table_config c WHERE id='{FLOW}';"
    before = pg(config)
    try:
        check_snapshot()
        check_failures()
        assert pg(config) == before, "Изменилась конфигурация out_case_full"
    finally:
        seed_case("empty")
