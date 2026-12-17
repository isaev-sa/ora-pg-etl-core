"""Регрессии State-replace. Запуск из docker/ только на выделенном контуре."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import os
import select
import subprocess
import time

from lab import PG_COMMAND, last_run_id, pg, prepare, state
from replace import target


@contextmanager
def session(*, stderr=None, autocommit=False):
    """Открывает psql с BEGIN по умолчанию. Для CALL с COMMIT нужен autocommit."""
    with subprocess.Popen(
        ["docker", "compose", "exec", "-T", *PG_COMMAND],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=stderr,
    ) as process:
        def send(sql, *, fetch=False):
            process.stdin.write((sql + "\n\\echo ready\n").encode())
            process.stdin.flush()
            # statement_timeout не ограничивает ожидание самого клиента Compose.
            deadline = time.monotonic() + 35
            data = b""
            while data != b"ready\n" and not data.endswith(b"\nready\n"):
                remaining = deadline - time.monotonic()
                if remaining <= 0 or not select.select([process.stdout], [], [], remaining)[0]:
                    process.kill()
                    raise TimeoutError(sql)
                chunk = os.read(process.stdout.fileno(), 4096)
                if not chunk:
                    raise AssertionError(sql)
                data += chunk
            lines = data.decode().splitlines()[:-1]
            if fetch:
                result, = lines
                return result
            assert not lines, lines

        try:
            send("SET statement_timeout='30s';" + ("" if autocommit else " BEGIN;"))
            yield send
        finally:
            process.stdin.close()
            try:
                process.wait(timeout=35)
            except subprocess.TimeoutExpired:
                process.kill()
                raise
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
        -- При общем сервере приёмник с SELECT тоже может служить источником.
        -- Убираем допуск на чтение только на время отрицательной пробы.
        UPDATE etl.oracle_policy SET read_servers=array_remove(read_servers, :'ws');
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
        last = last_run_id()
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
