"""Фикстуры Р5.2. Заменяет case_src и цели State и Event только на выделенном стенде."""

import argparse
from collections import Counter
from contextlib import contextmanager
import json
from uuid import uuid4

from lab import execute, initialize, oracle, pg, prepare


# Штатные state_src, versions_src и event_src остаются неизменными.
# Набор late добавляется отдельным коммитом после anchor. Время с точностью до мкс.
CASES = {
    "epoch": [
        (1, 1, "before", "1969-12-31 23:59:59.999999"),
        (1, 2, "equal", "1970-01-01 00:00:00.000000"),
        (1, 3, "after", "1970-01-01 00:00:00.000001"),
    ],
    "anchor": [(2, 1, "anchor", "2025-02-01 12:05:00.000000")],
    "late": [
        (2, 2, "outside", "2025-02-01 11:59:59.999999"),
        (2, 3, "cutoff", "2025-02-01 12:00:00.000000"),
        (2, 4, "inside", "2025-02-01 12:00:00.000001"),
    ],
    "composite": [
        (3, 1, None, "2025-02-01 12:01:00.000000"),
        (3, 2, "new", "2025-02-01 12:02:00.000000"),
        (4, 1, "filled", "2025-02-01 12:03:00.000000"),
    ],
    "versions": [
        (5, 1, "latest", "2025-02-01 12:05:00.000000"),
        (5, 1, "earlier", "2025-02-01 12:04:00.000000"),
    ],
    "ties": [
        (6, 1, "left", "2025-02-01 12:05:00.000000"),
        (6, 1, "right", "2025-02-01 12:05:00.000000"),
        (6, 2, "copy", "2025-02-01 12:05:00.000000"),
        (6, 2, "copy", "2025-02-01 12:05:00.000000"),
    ],
    "nulls": [(None, 1, "no key", "2025-02-01 12:05:00.000000"), (7, 2, None, None)],
    "error": [(8, -1, "invalid", "2025-02-01 12:05:00.000000")],
    "first": [(9, 1, "first", "2025-02-01 12:05:00.000000")],
    "peer": [(9, 1, "second", "2025-02-01 12:06:00.000000")],
    "empty": [],
}


def seed_case(name, *, append=False):
    """Записывает именованный набор в обе case_src. Каждая БД фиксирует его отдельно."""
    seed_rows(CASES[name], append=append)


def seed_rows(rows, *, append=False):
    """Готовит одинаковые версии и порядок вставки в обеих БД выделенного стенда."""
    statements = [] if append else ["DELETE FROM {table};"]
    for region, key, label, stamp in rows:
        text = "NULL" if label is None else "'" + label.replace("'", "''") + "'"
        time = "NULL" if stamp is None else f"timestamp '{stamp}'"
        statements.append(f"INSERT INTO {{table}} VALUES ({region if region is not None else 'NULL'},"
                          f"{key if key is not None else 'NULL'},{text},{time});")
    sql = "\n".join(statements)
    pg('BEGIN;\n' + sql.format(table=':"app".case_src') + '\nCOMMIT;')
    # Меняем источник от администратора стенда, не расширяя права read mapping.
    oracle_admin(sql.format(table="case_src") + "\ncommit;")


def oracle_admin(sql):
    """Выполняет SQL в схеме фикстур выделенной PDB. При ошибке прерывает тест."""
    return execute("oracle", "bash", "-ec", """
        { echo 'whenever sqlerror exit failure rollback'
          echo 'whenever oserror exit failure rollback'
          echo 'set pagesize 0 feedback off verify off'
          echo "alter session set container = $LAB_PDB;"
          echo "alter session set current_schema = $LAB_OWNER;"
          cat
        } | sqlplus -s -L / as sysdba
    """, sql=sql + "\nexit success\n")


@contextmanager
def oracle_audit(table):
    """Считает зафиксированные операции Oracle независимо от FDW. Удаляет свои объекты при выходе."""
    assert table in ("keyed_dst", "event_dst")
    name = "r59_" + uuid4().hex[:16]

    def check(*, inserted, deleted=0):
        # Чтение из другого соединения после COMMIT, затем новая точка отсчёта.
        data = oracle_admin(f"""
            select action_name from {name};
            delete from {name};
            commit;
        """)
        actual = Counter(data.split())
        assert actual == Counter(INSERT=inserted, DELETE=deleted), actual
        print("Oracle", table, dict(actual))

    oracle_admin(f"create table {name} (action_name varchar2(6));")
    try:
        oracle_admin(f"""
            create trigger {name}_trg after insert or update or delete on {table}
            for each row
            declare
                v_action varchar2(6);
            begin
                if inserting then v_action := 'INSERT';
                elsif deleting then v_action := 'DELETE';
                else v_action := 'UPDATE';
                end if;
                insert into {name} values (v_action);
            end;
            /
        """)
        try:
            yield check
        finally:
            oracle_admin(f"drop trigger {name}_trg;")
    finally:
        oracle_admin(f"drop table {name} purge;")


def check_cases():
    """Сверяет все поля, NULL и кратность повторов через SQL*Plus, FDW и локальное чтение."""
    for name, rows in CASES.items():
        append = name == "late"
        if append:
            seed_case("anchor")
        seed_case(name, append=append)
        expected = Counter(CASES["anchor"] + rows if append else rows)
        direct = oracle("""
            select json_array(region_id,id,label,to_char(changed_at,'YYYY-MM-DD HH24:MI:SS.FF6')
                              null on null) from case_src;
        """, reader=True)
        assert Counter(tuple(json.loads(r)) for r in direct.splitlines() if r.strip()) == expected, name
        for schema in ("app", "src"):
            actual = pg(f"""
                SET ROLE :"owner";
                SELECT json_build_array(region_id,id,label,to_char(changed_at,'YYYY-MM-DD HH24:MI:SS.US'))
                FROM :"{schema}".case_src;
            """)
            assert Counter(tuple(json.loads(r)) for r in actual.splitlines()) == expected, (name, schema)
    print("isolated source cases OK", len(CASES))


def check_config():
    """Сверяет заготовки без вызова etl.load и проверяет фильтр на пробном запросе."""
    configs = pg("""
        SET ROLE :"owner";
        SELECT c.id,c.direction,c.profile,c.load_mode,c.write_mode,c.watermark_col,c.key_cols,
               etl.load_columns(c),c.load_cols IS NULL,s.relname,t.relname,c.target::oid
        FROM etl.table_config c JOIN pg_class s ON s.oid=c.source JOIN pg_class t ON t.oid=c.target
        WHERE NOT c.enabled AND c.delete_check_mode='none' AND c.safety_lag=interval '5 minutes'
          AND s.relnamespace = format('%I', CASE WHEN c.direction='pg2oracle' THEN :'app'
                                                WHEN s.relname='active_state' THEN :'filt'
                                                ELSE :'src' END)::regnamespace
          AND t.relnamespace = format('%I', CASE WHEN c.direction='pg2oracle' THEN :'dst'
                                                ELSE :'app' END)::regnamespace;
    """)
    actual = {row[0]: row[1:] for row in (line.split("|") for line in configs.splitlines())}
    incremental = ["State-incremental", "incremental", "upsert", "changed_at"]
    full = ["State-full", "full", "upsert", ""]
    event = ["Event-append", "incremental", "append_only", "changed_at"]
    # key_cols, фактический список полей и признак автоматического пересечения.
    columns = {
        "state_dst": ["{id}", "id, label, changed_at", "t"],
        "keyed_dst": ["{region_id,id}", "label, region_id, id, changed_at", "f"],
        "event_dst": ["", "label, changed_at", "t"],
    }
    for prefix, direction in [("in", "oracle2pg"), ("out", "pg2oracle")]:
        state = "active_state" if prefix == "in" else "state_src"
        for suffix, profile, source, target in [
            ("state", incremental, state, "state_dst"),
            ("full", full, "state_src", "state_dst"),
            ("versions", incremental, "versions_src", "state_dst"),
            ("case", incremental, "case_src", "keyed_dst"),
            ("case_full", full, "case_src", "keyed_dst"),
            ("peer", incremental, "case_src", "keyed_dst"),
            ("event", event, "event_src", "event_dst"),
        ]:
            flow = f"{prefix}_{suffix}"
            assert flow in actual, flow
            expected = [direction, *profile, *columns[target], source, target]
            assert actual[flow][:-1] == expected, (flow, actual[flow], expected)
        assert actual[prefix + "_case"][-1] == actual[prefix + "_peer"][-1]
    assert pg("""
        SET ROLE :"owner";
        SELECT count(*),count(distinct changed_at) FROM :"src".state_src;
        SELECT count(*),count(distinct changed_at) FROM :"app".state_src;
        SELECT count(*),min(id) FROM :"filt".active_state;
    """).splitlines() == ["10000|10000", "10000|10000", "9950|51"]
    plan = pg("""
        SET ROLE :"owner";
        EXPLAIN (COSTS OFF) SELECT * FROM :"filt".active_state
        WHERE changed_at > timestamp '2025-01-01 00:01:00';
    """)
    query, = [line for line in plan.splitlines() if "Oracle query:" in line]
    assert '"ID" > 50' in query and '"CHANGED_AT" >' in query and '2025-01-01 00:01:00' in query, plan
    print("disabled profiles, standard sources OK", query.strip())


def check_permissions():
    """Без MAINTAIN прежняя блокировка запрещена. С ним достаточно одного права записи."""
    lock = """
        SET LOCAL ROLE :"owner";
        SELECT etl.lock_relation(format('%I.event_dst', :'app')::regclass, true);
    """
    error = pg('BEGIN; REVOKE MAINTAIN ON :"app".event_dst FROM :"owner";' + lock, failure=True)
    assert "permission denied" in error, error
    assert pg("BEGIN;" + lock + """
        SELECT mode FROM pg_locks WHERE pid=pg_backend_pid() AND granted
          AND relation=format('%I.event_dst', :'app')::regclass;
        INSERT INTO :"app".event_dst VALUES ('lock',now());
        ROLLBACK;
    """) == "ShareRowExclusiveLock"
    assert pg("""
        SELECT string_agg(p,',' ORDER BY p)
        FROM unnest(ARRAY['INSERT','SELECT','UPDATE','DELETE','TRUNCATE','REFERENCES','TRIGGER','MAINTAIN']) p
        WHERE has_table_privilege(:'owner',format('%I.event_dst', :'app'),p);
    """) == "INSERT,MAINTAIN"
    forbidden = """
        SELECT 'event_dst' WHERE has_any_column_privilege(
            :'owner',format('%I.event_dst', :'app'),'SELECT,UPDATE,REFERENCES');
        SELECT role_name, srvname FROM (VALUES (:'restricted'),(:'app_owner')) r(role_name)
        CROSS JOIN pg_foreign_server
        WHERE srvname IN (:'rs',:'ws') AND has_server_privilege(role_name,oid,'USAGE');
        SELECT role_name, relname FROM (VALUES (:'restricted'),(:'app_owner')) r(role_name)
        CROSS JOIN pg_class
        WHERE relnamespace IN (format('%I', :'src')::regnamespace,format('%I', :'dst')::regnamespace)
          AND (has_any_column_privilege(role_name,oid,'SELECT,INSERT,UPDATE,REFERENCES')
               OR has_table_privilege(role_name,oid,'DELETE,TRUNCATE,MAINTAIN,TRIGGER'));
        SELECT relname FROM pg_class WHERE relnamespace=format('%I', :'app')::regnamespace
          AND relkind='r' AND (has_any_column_privilege(:'restricted',oid,'SELECT,INSERT,UPDATE,REFERENCES')
               OR has_table_privilege(:'restricted',oid,'DELETE,TRUNCATE,MAINTAIN,TRIGGER'));
    """
    assert not pg(forbidden)
    assert pg('BEGIN; GRANT SELECT (label) ON :"app".event_dst TO :"owner";'
              + forbidden + 'ROLLBACK;') == "event_dst"
    print("event lock and privileges OK")


def check_events():
    """До первого снимка проверяет обе копии события независимо от FDW."""
    local = pg("""
        SELECT json_build_array(label,to_char(changed_at,'YYYY-MM-DD HH24:MI:SS.US'))
        FROM :"app".event_dst;
    """)
    remote = oracle("""
        select json_array(label,to_char(changed_at,'YYYY-MM-DD HH24:MI:SS.FF6') null on null)
        from event_dst;
    """)
    for db, rows in [("PostgreSQL", local), ("Oracle", remote)]:
        actual = [json.loads(row) for row in rows.splitlines() if row.strip()]
        assert actual == [["repeat", "2025-01-02 00:00:00.000000"]] * 2, (db, actual)


def check_targets():
    """Проверяет ключи, DEFAULT и явный перенос прежних полей через FDW без профиля."""
    assert pg("""
        SELECT c.relname, k.contype, string_agg(a.attname,',' ORDER BY i)
        FROM pg_constraint k JOIN pg_class c ON c.oid=k.conrelid
        CROSS JOIN unnest(k.conkey) WITH ORDINALITY AS cols(n,i)
        JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum=cols.n
        WHERE c.relnamespace=format('%I', :'app')::regnamespace AND k.contype IN ('p','u')
          AND c.relname IN ('state_dst','keyed_dst','event_dst')
        GROUP BY c.relname,k.contype ORDER BY c.relname;
    """).splitlines() == ["keyed_dst|u|region_id,id", "state_dst|p|id"]
    pg("""
        BEGIN;
        SET LOCAL ROLE :"owner";
        INSERT INTO :"app".state_dst VALUES (52,NULL,'2025-01-01');
        INSERT INTO :"dst".state_dst VALUES (52,'other','2025-01-01');
        INSERT INTO :"app".event_dst VALUES ('repeat','2025-01-02'),('repeat','2025-01-02');
        INSERT INTO :"dst".event_dst VALUES ('repeat','2025-01-02'),('repeat','2025-01-02');
        INSERT INTO :"app".keyed_dst VALUES (3,1,'old','2025-01-01','keep',42);
        INSERT INTO :"dst".keyed_dst VALUES (8,-52,3,1,'old','2025-01-01','keep',42);
        COMMIT;
    """)
    check_events()
    query = """
        select json_array(batch_no,record_no,region_id,id,label,to_char(changed_at,'YYYY-MM-DD'),
                          note,priority null on null) from keyed_dst order by region_id,id;
    """
    assert json.loads(oracle(query)) == [8, -52, 3, 1, "old", "2025-01-01", "keep", 42]
    pg("""
        BEGIN;
        SET LOCAL ROLE :"owner";
        CREATE TEMP TABLE previous ON COMMIT DROP AS SELECT * FROM :"dst".keyed_dst;
        DELETE FROM :"dst".keyed_dst WHERE region_id=3 AND id=1;
        INSERT INTO :"dst".keyed_dst
            SELECT batch_no,record_no,region_id,id,NULL,'2025-01-02',note,priority FROM previous;
        INSERT INTO :"dst".keyed_dst(label,region_id,id,changed_at) VALUES ('fresh',3,2,'2025-01-03');
        COMMIT;
    """)
    old, new = [json.loads(row) for row in oracle(query).splitlines() if row.strip()]
    assert old == [8, -52, 3, 1, None, "2025-01-02", "keep", 42], old
    assert new[1] > 0 and new == [7, new[1], 3, 2, "fresh", "2025-01-03", "auto", 17], new
    print("physical and logical keys, explicit values and defaults OK", old, new)


def snapshot(tables=None):
    """Возвращает полные наборы с повторами. По умолчанию сверяет объекты Р5.2."""
    if tables is None:
        tables = {
            ':"app"': ('state_src', 'versions_src', 'case_src', 'event_src',
                       'state_dst', 'keyed_dst', 'event_dst'),
            ':"src"': ('state_src', 'versions_src', 'case_src', 'event_src'),
            ':"dst"': ('state_dst', 'keyed_dst', 'event_dst'),
        }
    # Метаданные входят в каждую проверку повторного init.
    tables = {
        **tables,
        'etl': ('table_config', 'table_state', 'row_state', 'run_log'),
    }
    queries = []
    for schema, names in tables.items():
        # Локальные цели читает администратор. Для FDW нужен mapping владельца.
        queries.append('SET ROLE :"owner";' if schema in (':"src"', ':"dst"') else 'RESET ROLE;')
        for name in names:
            table = f"{schema}.{name}"
            queries.append(f"""SELECT '{table}', coalesce(jsonb_agg(to_jsonb(t) ORDER BY to_jsonb(t)),'[]')
                               FROM {table} t;""")
    return dict(line.split("|", 1) for line in pg("\n".join(queries)).splitlines())


def check_init(setup, *, filled):
    """Сравнивает снимки до и после обоих init, включая исходно пустые таблицы."""
    before = snapshot()
    for table, rows in before.items():
        if table.endswith("_dst"):
            assert (rows != "[]") == filled, table
        else:
            assert rows != "[]", table
    initialize(setup)
    after = snapshot()
    assert before.keys() == after.keys()
    for table, rows in before.items():
        assert after[table] == rows, f"init изменил {table}"
    print("repeat init OK", "filled" if filled else "empty", len(before))


def clear_targets():
    """Очищает только шесть демонстрационных целей State и Event."""
    pg('TRUNCATE :"app".state_dst, :"app".keyed_dst, :"app".event_dst;')
    oracle("""
        delete from state_dst;
        delete from keyed_dst;
        delete from event_dst;
        commit;
    """)


def main():
    """Повторяет init после изменений данных и метаданных, убирает тестовые маркеры."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--xe", action="store_true")
    setup = prepare(parser.parse_args().xe)
    check_config()
    check_permissions()
    check_cases()
    seed_case("composite")
    clear_targets()
    marker = f"r52_{uuid4().hex}"
    pg(f"""
        BEGIN;
        UPDATE etl.table_config SET safety_lag='7 minutes' WHERE id='out_case';
        INSERT INTO etl.table_state VALUES ('{marker}','2025-01-01',2,-1,now());
        INSERT INTO etl.row_state VALUES ('{marker}','preserve',2,3);
        CALL etl.log_load_error('{marker}',now(),'error','init marker');
        COMMIT;
    """)
    try:
        check_targets()
        check_init(setup, filled=True)
        clear_targets()
        check_init(setup, filled=False)
    finally:
        pg(f"""
            BEGIN;
            UPDATE etl.table_config SET safety_lag='5 minutes' WHERE id='out_case';
            DELETE FROM etl.table_state WHERE id='{marker}';
            DELETE FROM etl.row_state WHERE id='{marker}';
            DELETE FROM etl.run_log WHERE id='{marker}';
            COMMIT;
        """)
        seed_case("empty")


if __name__ == "__main__":
    main()
