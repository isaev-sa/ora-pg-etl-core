"""Запуск из docker/ на выделенном контуре. Перезаписывает оба тестовых catalog_dst."""

import argparse
import json
import re
from pathlib import Path

from access import check_contract as check_access_contract
from lab import check_log, execute, full_probe, initialize, last_run_id, oracle, pg, prepare, state
from load_trace import TRACE, nodes, source_scan, traced_pg


def target(flow):
    if flow.startswith("in"):
        rows = pg('SELECT json_build_array(id,label) FROM :"app".catalog_dst ORDER BY id;')
    else:
        rows = oracle("select json_array(id,label null on null) from catalog_dst order by id;")
    return [json.loads(row) for row in rows.splitlines() if row.strip()]


def check_run(flow, expected, message=None):
    before = target(flow)
    last = last_run_id()
    saved = state(flow)
    if message:
        # Тестовая задача не должна попадать в дерево, которое читает scheduler.
        task = Path(__file__).with_name("failure_dag.py").read_text(encoding="utf-8")
        output = execute("airflow", "python", "-c", """
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

with TemporaryDirectory() as folder:
    path = Path(folder) / "failure_dag.py"
    path.write_text(sys.stdin.read(), encoding="utf-8")
    result = subprocess.run(["airflow", "tasks", "test", "--subdir", str(path),
                             "lab_rollback", sys.argv[1], "2025-01-01"])
    sys.exit(result.returncode)
""", flow, sql=task, failure=True)
        assert message in output, output
        assert state(flow) == saved
        print("state unchanged", saved)
        counts = (0, 0, 0, 0)
    else:
        _, trace = traced_pg(f"""
            BEGIN;
            {TRACE}
            SET LOCAL ROLE :"runner";
            CALL etl.load('{flow}', 'full', 'none');
            COMMIT;
        """)
        counts = (len(expected), 0, len(before), 0)

    actual = target(flow)
    assert actual == expected, (flow, actual, expected)
    direction = "oracle2pg" if flow.startswith("in") else "pg2oracle"
    log = check_log(last, flow, "State-replace", direction, counts, message)
    print(flow, log["run_id"], log["status"], log["deleted"], log["inserted"], actual, log["error"] or "")
    if message:
        assert "INSERT INTO" in log["error"]
    else:
        if flow in (DAILY, CACHED):
            _view_plan(trace, log, len(expected))
        else:
            source = "catalog_src" if flow.startswith("in") else flow.replace("out", "catalog", 1)
            source_scan(trace, log["run_id"], source, len(expected))
        after = state(flow)
        assert after["updated_at"] != saved["updated_at"]
        assert after == {**saved, "last_run_id": log["run_id"], "updated_at": after["updated_at"]}


def check_contract():
    """Проверяет права и отказ до записи. Тестовые изменения конфига откатываются."""
    check_access_contract()
    for query in ('TABLE etl.table_config', 'TABLE :"app".retention_dst',
                  'TABLE :"src".catalog_src', 'TABLE :"dst".catalog_dst'):
        error = pg(f'SET ROLE :"restricted"; {query};', failure=True)
        assert "permission denied" in error, error

    for setup, call, reason in [
        ("", "load('missing')", "не найден"),
        ("enabled=false", "load('in')", "отключён"),
        ("", "load('in','incremental')", "неподдерживаемые параметры"),
        ("", "load('out',null,'by_hash')", "неподдерживаемые параметры"),
        ("", "load('in',null,null,'pg2oracle')", "локальный источник"),
        ("load_cols=ARRAY['id','id']", "load('in')", "load_cols"),
        ("load_cols=ARRAY['missing']", "load('in')", "load_cols"),
        ("", "log_load_error('in',now(),'ok','x')", "error/unknown"),
    ]:
        change = f"UPDATE etl.table_config SET {setup} WHERE id='in';" if setup else ""
        error = pg(f'BEGIN; {change} SET ROLE :"runner"; CALL etl.{call}; ROLLBACK;', failure=True)
        assert reason in error, error
    assert pg("""
        SET ROLE :"owner";
        SELECT count(*), count(distinct changed_at) FROM :"src".state_src;
        SELECT count(*), count(distinct changed_at) FROM :"app".state_src;
    """).splitlines() == ["10000|10000"] * 2
    print("permissions, validation and fixtures OK")


def seed(flow):
    """Готовит непустой приёмник и известное состояние каждого опыта."""
    incoming = flow.startswith("in")
    key = 80 if incoming else 90
    rows = [[key, "old"]]
    if "_" in flow:
        rows.append([key + 1, None])
    if incoming:
        pg(f"""
            BEGIN;
            DELETE FROM ONLY :"app".catalog_dst;
            INSERT INTO :"app".catalog_dst VALUES (80,'old');
            INSERT INTO :"app".catalog_dst SELECT 81,NULL WHERE {len(rows)}=2;
            COMMIT;
        """)
    else:
        oracle(f"""
            delete from catalog_dst;
            insert into catalog_dst values (90,'old');
            insert into catalog_dst select 91,null from dual where {len(rows)}=2;
            commit;
        """)
    assert target(flow) == rows
    load_id = 7 if incoming else 8
    pg(f"""
        INSERT INTO etl.table_state(id,last_watermark,last_load_id,last_run_id,updated_at)
        VALUES ('{flow}','2025-01-01',{load_id},-1,'2025-01-02 00:00:00+00')
        ON CONFLICT (id) DO UPDATE SET
            last_watermark=excluded.last_watermark, last_load_id=excluded.last_load_id,
            last_run_id=excluded.last_run_id, updated_at=excluded.updated_at;
    """)
    assert state(flow) == {
        "id": flow, "last_watermark": "2025-01-01T00:00:00", "last_load_id": load_id,
        "last_run_id": -1, "updated_at": "2025-01-02T00:00:00+00:00",
    }
    return rows


def exercise(flow):
    """Изолирует ошибку и пустой снимок. Только повтор использует прежний результат."""
    rows = seed(flow)
    if flow.endswith("_empty"):
        check_run(flow, [])
    elif flow.endswith("_bad"):
        check_run(flow, rows, "positive_id" if flow == "in_bad" else "ORA-02290")
    else:
        snapshot = [[11, "birch"], [12, None]] if flow == "in" else [[21, "pine"], [22, None]]
        check_run(flow, snapshot)
        check_run(flow, snapshot)


DAILY = "viewlab__daily"
CACHED = "viewlab__cached"
PROJECTION = """
    SELECT p.id + 1 AS id, p.label
    FROM ONLY viewlab.items p JOIN ONLY viewlab.sales s ON s.item_id = p.id
    WHERE p.active GROUP BY p.id, p.label HAVING sum(s.units * s.price) > 10
"""


def _view_plan(trace, log, count):
    # JOIN может читать каждую сторону многократно. Считаем исполнившиеся
    # операторы, а число строк сверяем на выходе плана всего снимка.
    reads = []
    for match in re.finditer(r"duration: [\d.]+ ms  plan:\n", trace):
        plan, _ = json.JSONDecoder().raw_decode(trace, match.end())
        root = plan["Plan"]
        scanned = {node.get("Relation Name") for node in nodes(root)
                   if node.get("Actual Loops") and "Scan" in node["Node Type"]}
        sources = scanned & {"items", "sales", "cached"}
        if sources:
            reads.append((plan["Query Text"], sources, root["Actual Rows"], root["Actual Loops"]))
    assert len(reads) == 1, reads
    query, sources, rows, loops = reads[0]
    assert query.startswith(f"CREATE TEMP TABLE etl_snapshot_{log['run_id']} ON COMMIT DROP AS SELECT "), query
    assert sources == ({"cached"} if log["id"] == CACHED else {"items", "sales"}), reads
    assert (rows, loops) == (count, 1), reads
    assert [step["code"] for step in log["steps"]] == [
        "validate", "target_lock", "relation_lock", "prepare", "read_source",
        "delete_target", "insert", "verify", "finish",
    ], log


def _view_error(flow, reason, setup="", *, after_delete=False):
    rows, saved, last = target(flow), state(flow), last_run_id()
    assert rows and saved
    # Триггеры откатываются вместе с попыткой, а их сообщения остаются у клиента.
    output, trace = traced_pg(rf"""
        SELECT clock_timestamp();
        BEGIN;
        {setup}
        CREATE FUNCTION pg_temp.observe() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE NOTICE 'viewlab DELETE %', TG_WHEN; RETURN NULL; END;
        $$;
        CREATE TRIGGER started BEFORE DELETE ON :"dst".catalog_dst
            FOR EACH STATEMENT EXECUTE FUNCTION pg_temp.observe();
        CREATE TRIGGER finished AFTER DELETE ON :"dst".catalog_dst
            FOR EACH STATEMENT EXECUTE FUNCTION pg_temp.observe();
        SET LOCAL ROLE :"runner";
        \set VERBOSITY verbose
        \set ON_ERROR_STOP off
        CALL etl.load('{flow}');
        \echo :ERROR
        \set ON_ERROR_STOP on
        ROLLBACK;
    """)
    started, failed = output.splitlines()
    assert failed == "true" and reason in trace, trace
    events = re.findall(r"viewlab DELETE (BEFORE|AFTER)", trace)
    assert events == (["BEFORE", "AFTER"] if after_delete else []), trace
    if reason == "ORA-02290":
        assert "INSERT INTO" in trace, trace
    assert last_run_id() == last and state(flow) == saved and target(flow) == rows

    # Новый сеанс пишет исходную ошибку только после подтверждённого ROLLBACK.
    error = trace[trace.index("ERROR:"):].strip()
    pg(f"""
        SET ROLE :"runner";
        CALL etl.log_load_error('{flow}','{started}','error','{error.replace("'", "''")}');
    """)
    log = check_log(last, flow, "State-replace", "pg2oracle", (0, 0, 0, 0), reason)
    assert log["error"] == error and log["steps"] is None, log
    assert state(flow) == saved and target(flow) == rows
    print(flow, log["run_id"], "error", reason, "DELETE", events, "preserved", rows, saved)


def _other_profiles(flow):
    for template in ("out_full", "out_state", "out_event"):
        error = pg(rf"""
            \set VERBOSITY verbose
            BEGIN;
            UPDATE etl.table_config c
            SET profile=t.profile, load_mode=t.load_mode, write_mode=t.write_mode,
                key_cols=t.key_cols, watermark_col=t.watermark_col
            FROM etl.table_config t WHERE c.id='{flow}' AND t.id='{template}';
            SET LOCAL ROLE :"runner";
            CALL etl.load('{flow}');
            ROLLBACK;
        """, failure=True)
        assert "etl_source_kind" in error, error
        print(flow, template, "etl_source_kind")


def check_views():
    """Сверяет два источника одной проекции и отказы CALL на выделенном стенде."""
    assert not pg(f"SELECT id FROM etl.table_state WHERE id IN ('{DAILY}','{CACHED}');")
    pg(f"""
        BEGIN;
        CREATE SCHEMA viewlab AUTHORIZATION :"app_owner";
        SET LOCAL ROLE :"app_owner";
        CREATE TABLE viewlab.items(id int, label text, active boolean);
        CREATE TABLE viewlab.sales(item_id int, units int, price int);
        INSERT INTO viewlab.items VALUES (10,'oak',true),(20,NULL,true),(30,'off',false),
                                         (40,'low',true),(50,'no sales',true);
        INSERT INTO viewlab.sales VALUES (10,2,3),(10,2,3),(20,3,5),(30,4,8),(40,1,10);
        CREATE VIEW viewlab.daily AS {PROJECTION};
        CREATE MATERIALIZED VIEW viewlab.cached AS {PROJECTION};
        CREATE VIEW viewlab.nested AS SELECT id, label FROM ONLY viewlab.items;
        GRANT USAGE ON SCHEMA viewlab TO :"owner";
        GRANT SELECT ON ALL TABLES IN SCHEMA viewlab TO :"owner";
        SET LOCAL ROLE :"owner";
        INSERT INTO etl.table_config(id, direction, source, target, profile, load_mode,
                                     write_mode, delete_check_mode, load_cols)
        SELECT f.id, c.direction, f.source::regclass, c.target, c.profile, c.load_mode,
               c.write_mode, c.delete_check_mode, c.load_cols
        FROM etl.table_config c CROSS JOIN (VALUES ('{DAILY}','viewlab.daily'),
                                                   ('{CACHED}','viewlab.cached')) f(id,source)
        WHERE c.id='out';
        SELECT etl.confirm_oracle_target(id, target, :'ws', :'ora', 'CATALOG_DST')
        FROM etl.table_config WHERE id IN ('{DAILY}','{CACHED}');
        COMMIT;
    """)
    try:
        initial, filtered = [[11, "oak"], [21, None]], [[11, "oak"]]
        seed(DAILY)
        check_run(DAILY, initial)
        pg('SET ROLE :"app_owner"; UPDATE viewlab.items SET active=false WHERE id=20;')
        check_run(DAILY, filtered)
        check_run(DAILY, filtered)
        seed(CACHED)
        check_run(CACHED, initial)
        refresh = 'SET ROLE :"app_owner"; REFRESH MATERIALIZED VIEW viewlab.cached'
        pg(refresh + ";")
        check_run(CACHED, filtered)
        for flow in (DAILY, CACHED):
            _other_profiles(flow)
            _view_error(flow, "etl_oracle_key", 'ALTER FOREIGN TABLE :"dst".catalog_dst ALTER id OPTIONS (DROP key);')
        pg(refresh + " WITH NO DATA;")
        _view_error(CACHED, "etl_view_unpopulated")
        pg(refresh + ";")
        check_run(CACHED, filtered)
        # Переполнение int возникает при чтении SELECT до начала очистки Oracle.
        _view_error(DAILY, "22003", "UPDATE viewlab.sales SET price=2147483647 WHERE item_id=10;")
        invalid_id = """
            UPDATE viewlab.items SET id=-2 WHERE id=10;
            UPDATE viewlab.sales SET item_id=-2 WHERE item_id=10;
        """
        _view_error(DAILY, "ORA-02290", invalid_id, after_delete=True)
        # Для MV неверный ключ должен оказаться в сохранённых строках до CALL.
        # Откат тестовой транзакции вернёт и прежний снимок PostgreSQL.
        _view_error(CACHED, "ORA-02290", invalid_id + refresh + "; RESET ROLE;", after_delete=True)
        # Число записей совпадает. Проверку EXCEPT ALL должна остановить подмена значения.
        _view_error(CACHED, "не соответствует снимку", """
            CREATE FUNCTION pg_temp.change_label() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN NEW.label:='changed'; RETURN NEW; END;
            $$;
            CREATE TRIGGER change_label BEFORE INSERT ON :"dst".catalog_dst
                FOR EACH ROW EXECUTE FUNCTION pg_temp.change_label();
        """, after_delete=True)

        oid_query = f"""SELECT source::oid FROM etl.table_config
                        WHERE id='{DAILY}' AND source='viewlab.daily'::regclass;"""
        oid = pg(oid_query)
        replace = 'SET ROLE :"app_owner"; CREATE OR REPLACE VIEW viewlab.daily AS '
        pg(replace + "SELECT id,label FROM ONLY viewlab.nested;")
        assert oid and pg(oid_query) == oid
        _view_error(DAILY, "etl_view_dependency")
        pg(replace + PROJECTION.replace("> 10", "> 100") + ";")
        assert pg(oid_query) == oid
        check_run(DAILY, [])
        print("same VIEW oid", oid, "nested rejected, empty snapshot committed")
        seed(CACHED)
        pg('SET ROLE :"app_owner"; UPDATE viewlab.items SET active=false; REFRESH MATERIALIZED VIEW viewlab.cached;')
        check_run(CACHED, [])
        print("empty populated MV committed")
    finally:
        pg(f"""
            BEGIN;
            DELETE FROM etl.table_state WHERE id IN ('{DAILY}','{CACHED}');
            DELETE FROM etl.table_config WHERE id IN ('{DAILY}','{CACHED}');
            DROP VIEW viewlab.daily, viewlab.nested;
            DROP MATERIALIZED VIEW viewlab.cached;
            DROP TABLE viewlab.items, viewlab.sales;
            DROP SCHEMA viewlab;
            COMMIT;
        """)


def check_columns():
    """Для одинаковых объектов различает явный список и пересечение без loaded_at."""
    for columns, label in [("ARRAY['id']", None), ("NULL", "birch")]:
        result = full_probe("in", "State-replace", "oracle2pg", (2, 0, 0, 0), setup=f"""
            CREATE TEMP TABLE fields(id int, label text, loaded_at text DEFAULT 'auto');
            GRANT SELECT,INSERT,DELETE ON fields TO :"owner";
            SET LOCAL ROLE :"owner";
            CREATE VIEW :"filt".fields AS
                SELECT id,label,'manual'::text AS loaded_at FROM :"src".catalog_src WHERE variant=1;
            UPDATE etl.table_config SET load_cols={columns},target='pg_temp.fields'::regclass,
                source=format('%I.fields', :'filt')::regclass WHERE id='in';
        """, readback="""
            SELECT json_build_array(id,label,loaded_at) FROM pg_temp.fields ORDER BY id;
        """)
        assert [json.loads(row) for row in result.splitlines()] == [
            [11, label, "auto"], [12, None, "auto"],
        ], result
    print("column selection OK")


def check_date_style():
    """Формирование границы дельты не должно менять формат дат в полном снимке."""
    result = full_probe("in", "State-replace", "oracle2pg", (1, 0, 0, 0), setup="""
        SET LOCAL DateStyle='SQL, DMY';
        SET LOCAL ROLE :"owner";
        CREATE VIEW :"filt".as_text AS
            SELECT id,changed_at::text AS label FROM :"src".state_src WHERE id=10;
        CREATE TEMP TABLE probe_style(id int, label text);
        UPDATE etl.table_config SET source=format('%I.as_text', :'filt')::regclass,
            target='pg_temp.probe_style' WHERE id='in';
    """, readback="""
        SET LOCAL ROLE :"owner";
        TABLE pg_temp.probe_style;
    """)
    assert result == "10|01/01/2025 00:00:10", result
    print("full snapshot DateStyle OK")


def check_init(setup):
    """Сравнивает обе цели, источники, все четыре таблицы метаданных и журнал."""
    metadata = """
        SELECT row_to_json(c) FROM etl.table_config c ORDER BY id;
        SELECT row_to_json(s) FROM etl.table_state s ORDER BY id;
        SELECT row_to_json(h) FROM etl.row_state h ORDER BY id,row_hash;
        SELECT row_to_json(r) FROM etl.run_log r ORDER BY run_id;
        SELECT row_to_json(a) FROM :"app".catalog a ORDER BY id;
        SET ROLE :"owner";
        SELECT row_to_json(a) FROM :"src".catalog_src a ORDER BY id;
    """
    before = pg(metadata)
    rows = {flow: target(flow) for flow in ("in", "out")}
    initialize(setup)
    assert before == pg(metadata), "init изменил метаданные или источник"
    for flow, expected in rows.items():
        assert target(flow) == expected, f"init изменил приёмник {flow}"
    print("repeat init OK", rows)


def main():
    """Проверяет снимки, счётчики и повторный init. Любая ошибка прерывает прогон."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--xe", action="store_true", help="дополнительный прогон на XE 21c")
    parser.add_argument("--views-only", action="store_true", help="только VIEW и MATERIALIZED VIEW без Airflow")
    args = parser.parse_args()
    setup = prepare(args.xe, airflow=not args.views_only)
    if args.views_only:
        check_views()
        return
    check_contract()
    check_columns()
    check_date_style()
    # После принудительной остановки предыдущий finally мог не выполниться.
    cleanup = """DELETE FROM :"app".catalog
                 WHERE id=23 AND label='marker' AND private_note='cr_init';"""
    pg(cleanup)
    for flow in ("in", "out"):
        exercise(flow)
    pg("""
        INSERT INTO etl.row_state VALUES ('cr_init','marker',5,7)
        ON CONFLICT (id,row_hash) DO UPDATE SET first_seen_load=5,last_seen_load=7;
    """)
    assert pg("SELECT * FROM etl.row_state WHERE id='cr_init' AND row_hash='marker';") == "cr_init|marker|5|7"
    # Отличаем сохранение источника от повторной загрузки исходной фикстуры.
    pg("""INSERT INTO :"app".catalog VALUES (23,'marker','cr_init');""")
    try:
        check_init(setup)
    finally:
        pg(cleanup)
    for flow in ("in_bad", "out_bad", "in_empty", "out_empty"):
        exercise(flow)
    check_init(setup)
    check_views()


if __name__ == "__main__":
    main()
