"""Регрессии State-replace. Запуск из docker/ только на выделенном контуре."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import subprocess
import time

from replace import PG_COMMAND, pg, prepare, state, target


@contextmanager
def session():
    """Держит транзакцию psql открытой на барьере до явного завершения."""
    with subprocess.Popen(
        ["docker", "compose", "exec", "-T", *PG_COMMAND],
        text=True, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
    ) as process:
        def send(sql):
            print(sql, "\n\\echo ready", file=process.stdin, flush=True)
            if process.stdout.readline().strip() != "ready":
                raise AssertionError(sql)

        try:
            send("SET statement_timeout='30s'; BEGIN;")
            yield send
        finally:
            process.stdin.close()
            process.wait(timeout=35)
            assert process.returncode == 0


def wait_for_lock(key):
    """Отличает реальное ожидание нужного ключа от медленного запуска клиента."""
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        if pg(f"""SELECT 1 FROM pg_locks WHERE locktype='advisory'
                  AND {key} AND NOT granted;""") == "1":
            return
        time.sleep(0.1)
    raise AssertionError(f"нет ожидания {key}")


def rejected(flow, setup, reason):
    """При отказе вся транзакция, включая тестовые изменения, должна откатиться."""
    rows = target(flow)
    history = pg("TABLE etl.table_state ORDER BY id; TABLE etl.run_log ORDER BY run_id;")
    error = pg(f"""BEGIN; {setup}
        SET LOCAL ROLE :"runner"; CALL etl.load('{flow}'); ROLLBACK;""", failure=True)
    assert reason in error, error
    assert target(flow) == rows
    assert history == pg("TABLE etl.table_state ORDER BY id; TABLE etl.run_log ORDER BY run_id;")


def boundaries():
    """Пустая локальная view и классическое наследование не задают полную замену."""
    rejected("in", """
        SET LOCAL ROLE :"owner";
        CREATE VIEW :"filt".local_only AS SELECT 1 AS id WHERE false;
        UPDATE etl.table_config SET source=format('%I.local_only', :'filt')::regclass WHERE id='in';
    """, "oracle_fdw")
    rejected("in", """
        UPDATE etl.table_config SET source=format('%I.catalog_dst', :'dst')::regclass
        WHERE id='in';
    """, "oracle_fdw")
    rejected("in", """
        CREATE EXTENSION IF NOT EXISTS file_fdw;
        CREATE SERVER unrelated FOREIGN DATA WRAPPER file_fdw;
        CREATE FOREIGN TABLE :"src".unrelated(id int) SERVER unrelated OPTIONS(filename '/dev/null');
        UPDATE etl.table_config SET source=format('%I.unrelated', :'src')::regclass WHERE id='in';
    """, "oracle_fdw")
    assert pg("""
        SET ROLE :"owner";
        SELECT EXISTS (SELECT FROM etl.oracle_sources
            WHERE oid=format('%I.catalog_src', :'src')::regclass);
    """) == "t"
    pg("""
        BEGIN;
        DELETE FROM ONLY :"app".catalog_dst;
        INSERT INTO :"app".catalog_dst VALUES (80,'old');
        CREATE TABLE :"app".child (extra text) INHERITS (:"app".catalog_dst);
        INSERT INTO :"app".child VALUES (999,'keep','child');
        COMMIT;
    """)
    try:
        for flow in ("in", "in_empty"):
            rejected(flow, "", "наследован")
            assert pg('TABLE ONLY :"app".catalog_dst;') == "80|old"
            assert pg('TABLE ONLY :"app".child;') == "999|keep|child"
    finally:
        pg('DROP TABLE :"app".child;')
    print("source and inheritance OK")


def concurrent_ddl():
    """Изменяет набор колонок при ожидании и проверяет блокировку во время чтения."""
    pg("""
        BEGIN;
        CREATE TABLE :"app".original (id int);
        INSERT INTO :"app".original VALUES (80);
        CREATE TABLE :"app".bystander (id int, label text);
        INSERT INTO :"app".bystander VALUES (999,'keep');
        GRANT SELECT,INSERT,DELETE ON :"app".original, :"app".bystander TO :"owner";
        SET LOCAL ROLE :"owner";
        CREATE VIEW :"filt".paused AS
            SELECT id,label FROM :"src".catalog_src, (SELECT pg_advisory_xact_lock(971)) barrier
            WHERE variant=1;
        INSERT INTO etl.table_config(id,source,target,profile,load_mode,write_mode,delete_check_mode)
        VALUES ('cr_ddl', format('%I.paused', :'filt')::regclass,
                format('%I.original', :'app')::regclass,'State-replace','full','replace','none');
        COMMIT;
    """)
    try:
        ids = """SELECT target::oid, format('%I.original', :'app')::regclass::oid,
                        format('%I.bystander', :'app')::regclass::oid
                 FROM etl.table_config WHERE id='cr_ddl';"""
        last = int(pg("SELECT coalesce(max(run_id),0) FROM etl.run_log;"))
        before = pg(ids)
        oid = before.split("|")[0]
        with ThreadPoolExecutor() as pool, session() as reading, session() as waiting:
            reading("DO $$BEGIN PERFORM pg_advisory_xact_lock(971); END$$;")
            waiting(f"DO $$BEGIN PERFORM pg_advisory_xact_lock(4543564,{oid}); END$$;")
            load = pool.submit(pg, """SET statement_timeout='30s'; SET ROLE :"runner";
                                      CALL etl.load('cr_ddl');""")
            wait_for_lock(f"classid=4543564 AND objid={oid}")
            pg('ALTER TABLE :"app".original ADD COLUMN label text;')
            waiting("COMMIT;")
            wait_for_lock("classid=0 AND objid=971")
            error = pg("""
                BEGIN; SET LOCAL lock_timeout='500ms';
                ALTER TABLE :"app".original RENAME TO moved;
                ALTER TABLE :"app".bystander RENAME TO original;
                ROLLBACK;
            """, failure=True)
            assert "lock timeout" in error, error
            reading("COMMIT;")
            load.result()
        assert pg(ids) == before
        assert pg('TABLE ONLY :"app".original ORDER BY id;') == "11|birch\n12|"
        assert pg('TABLE ONLY :"app".bystander;') == "999|keep"
        run = state("cr_ddl")["last_run_id"]
        assert pg(f"""SELECT run_id,id,status,deleted,inserted FROM etl.run_log
                      WHERE run_id>{last};""") == f"{run}|cr_ddl|ok|1|2"
        print("concurrent DDL OK", run)
    finally:
        pg("""
            BEGIN;
            DELETE FROM etl.table_config WHERE id='cr_ddl';
            DROP VIEW :"filt".paused;
            DROP TABLE :"app".original, :"app".bystander;
            COMMIT;
        """)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--xe", action="store_true")
    prepare(parser.parse_args().xe)
    boundaries()
    concurrent_ddl()
