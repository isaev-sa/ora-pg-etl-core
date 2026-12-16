"""Р10.01. Изолированные привязки поверх тестового контура Р9. Запуск из docker/."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import json
import time

from access import check_contract
from fixtures import oracle_admin
from lab import check_log, execute, last_run_id, oracle, pg, prepare, state
from relations import session, wait_for_lock


LISTS = dict(read_servers=["r10_01_ra", "r10_01_rb"], write_servers=["r10_01_wa", "r10_01_wb"],
             filter_schemas=["r10_01_a", "r10_01_b"])
INSTALL = r"""
    \set etl_owner :owner
    \set etl_runner :runner
    \i /etl/01_schema.sql
    \i /etl/02_load_oracle2pg.sql
    \i /etl/03_load_pg2oracle.sql
    \i /etl/04_retention.sql
"""


def install(*, failure=False, prefix="", **changes):
    """Переустанавливает SQL транзакционно. None означает отсутствие переменной psql."""
    values = ", ".join("'" + json.dumps(names).replace("'", "''") + "' AS " + key
                       for key, names in (LISTS | changes).items() if names is not None)
    return pg(f"BEGIN; {prefix}\nSELECT {values} \\gset\n" + INSTALL + "COMMIT;", failure=failure)


def parameters():
    """Отклоняет неполные списки даже при наличии всех одиночных параметров."""
    saved = pg("TABLE etl.oracle_policy;")
    for reason, change in (
        ("вместе", dict(read_servers=None)), ("вместе", dict(write_servers=None)),
        ("вместе", dict(filter_schemas=None)), ("JSON-массив", dict(read_servers="r10_01_ra")),
        ("JSON-массив", dict(write_servers={})), ("JSON-массив", dict(filter_schemas=[None])),
        ("JSON-массив", dict(read_servers=[123])), ("Пустое", dict(write_servers=[""])),
        ("Пустое", dict(filter_schemas=["  "])), ("повторное", dict(read_servers=["r", "r"])),
        ("distinct_fdw_servers", dict(write_servers=["r10_01_rb"])),
        ("длинное", dict(read_servers=["s" * 64])), ("длинное", dict(filter_schemas=["я" * 32])),
    ):
        error = install(**change, failure=True)
        assert reason in error and pg("TABLE etl.oracle_policy;") == saved, change
    install(read_servers=["я" * 31 + "x", "test'quoted"])
    assert pg("SELECT read_servers[2] FROM etl.oracle_policy;") == "test'quoted"
    pg("BEGIN;\n\\unset ws\n" + INSTALL + "COMMIT;")
    assert pg('SET ROLE :"owner"; SELECT count(*) FROM etl.oracle_targets;') == "0"
    assert "oracle_fdw" in pg('SET ROLE :"runner"; CALL etl.load(\'out\');', failure=True)
    install(prefix="\\unset rs\n\\unset ws\n\\unset filt")
    assert pg('SET ROLE :"owner"; SELECT count(*) FROM etl.oracle_sources;') == "0"
    print("13 invalid sets rejected, no ws means no writes, project install before servers OK")


@contextmanager
def destination(name):
    """Создаёт отдельный тестовый приёмник с тем же получателем прав, что у CATALOG_DST."""
    oracle_admin(f"""create table {name} (id number(9) primary key, label varchar2(60));""")
    try:
        oracle_admin(f"""
            column writer new_value writer noprint
            select grantee writer from dba_tab_privs
            where owner=sys_context('USERENV','CURRENT_SCHEMA') and table_name='CATALOG_DST'
              and privilege='INSERT';
            grant select,insert,delete on {name} to &writer;
            insert into {name} values (1,'old');
            commit;
        """)
        yield
    finally:
        oracle_admin(f"drop table {name} purge;")


@contextmanager
def bindings():
    """Готовит две схемы и два независимых маршрута, затем снимает только свои объекты."""
    # Тестовые учётные данные доступны внутри контейнера. Не печатаем настройки mappings.
    sql = r"""
        BEGIN;
        \getenv ora LAB_OWNER
        \getenv reader LAB_READER
        \getenv writer LAB_WRITER
        \getenv rpass READ_PASS
        \getenv wpass WRITE_PASS
        \getenv pdb LAB_PDB
        SELECT '//oracle:1521/' || :'pdb' AS dbserver \gset
        CREATE ROLE r10_01_view NOLOGIN;
    """
    for letter in ("a", "b"):
        schema = "r10_01_" + letter
        read, write = "r10_01_r" + letter, "r10_01_w" + letter
        invoker = "true" if letter == "b" else "false"
        # Разные снимки позволяют заметить перестановку удалённых приёмников.
        minimum = 11 if letter == "b" else 10
        sql += f"""
            CREATE SERVER {read} FOREIGN DATA WRAPPER oracle_fdw OPTIONS (dbserver :'dbserver');
            CREATE SERVER {write} FOREIGN DATA WRAPPER oracle_fdw OPTIONS (dbserver :'dbserver');
            GRANT USAGE ON FOREIGN SERVER {read}, {write} TO :"owner";
            CREATE USER MAPPING FOR :"owner" SERVER {read} OPTIONS (user :'reader', password :'rpass');
            CREATE USER MAPPING FOR :"owner" SERVER {write} OPTIONS (user :'writer', password :'wpass');
            CREATE SCHEMA {schema} AUTHORIZATION :"owner";
            SET LOCAL ROLE :"owner";
            CREATE FOREIGN TABLE {schema}.src (id int, label text, variant int)
                SERVER {read} OPTIONS (schema :'ora', table 'CATALOG_SRC');
            CREATE FOREIGN TABLE {schema}.dst (id int OPTIONS (key 'true'), label text)
                SERVER {write} OPTIONS (schema :'ora', table '{schema.upper()}');
            CREATE VIEW {schema}.filtered WITH (security_invoker={invoker}) AS
                SELECT id, label FROM {schema}.src WHERE variant=1 AND id > {minimum};
            CREATE TABLE {schema}.local_rows (id int, label text);
            INSERT INTO etl.table_config
                (id, direction, source, target, profile, load_mode, write_mode, delete_check_mode)
            VALUES ('{schema}_in', 'oracle2pg', '{schema}.filtered', '{schema}.local_rows',
                    'State-replace', 'full', 'replace', 'none'),
                   ('{schema}_out', 'pg2oracle', '{schema}.local_rows', '{schema}.dst',
                    'State-replace', 'full', 'replace', 'none');
            RESET ROLE;
            ALTER VIEW {schema}.filtered OWNER TO r10_01_view;
            GRANT SELECT ON {schema}.filtered TO :"owner";
        """
    pg(sql + """
        GRANT USAGE ON FOREIGN SERVER r10_01_ra TO r10_01_view;
        CREATE USER MAPPING FOR r10_01_view SERVER r10_01_ra OPTIONS (user :'reader', password :'rpass');
        GRANT USAGE ON SCHEMA r10_01_a TO r10_01_view;
        GRANT SELECT ON r10_01_a.src TO r10_01_view;
        DROP USER MAPPING FOR :"owner" SERVER r10_01_ra;
        COMMIT;
    """)
    try:
        yield
    finally:
        pg("""
            BEGIN;
            DELETE FROM etl.table_config WHERE starts_with(id, 'r10_01_');
            DELETE FROM etl.table_state WHERE starts_with(id, 'r10_01_');
            DELETE FROM etl.run_log WHERE starts_with(id, 'r10_01_');
            DROP SCHEMA r10_01_a, r10_01_b CASCADE;
            DROP SERVER r10_01_ra, r10_01_rb, r10_01_wa, r10_01_wb CASCADE;
            DROP ROLE r10_01_view;
            COMMIT;
        """)


def snapshot():
    """Снимает данные и метаданные из новых сеансов, включая необратимый nextval журнала."""
    return pg("""
        TABLE etl.table_config ORDER BY id;
        TABLE etl.oracle_bindings ORDER BY id;
        TABLE etl.table_state ORDER BY id;
        TABLE etl.row_state ORDER BY id,row_hash;
        TABLE etl.run_log ORDER BY run_id;
        TABLE r10_01_a.local_rows ORDER BY id;
        TABLE r10_01_b.local_rows ORDER BY id;
        SELECT last_value, is_called FROM etl.run_log_run_id_seq;
    """), oracle("""
        select id||':'||label from r10_01_a order by id;
        select id||':'||label from r10_01_b order by id;
        select id||':'||label from catalog_dst order by id;
    """)


def rejected(flow, setup="", reason="oracle_fdw"):
    """Проверяет ранний отказ прямой загрузки с явным оверрайдом направления."""
    direction = "oracle2pg" if flow.endswith("_in") else "pg2oracle"
    error = pg(f"""
        BEGIN; {setup}
        SET LOCAL ROLE :"runner";
        CALL etl.load('r10_01_{flow}', p_direction => '{direction}');
        ROLLBACK;
    """, failure=True)
    assert reason in error, error


def confirmed_loads():
    """Сверяет видимость по ролям, назначение из политики, счётчики и данные после commit."""
    assert pg("""
        SET ROLE :"owner";
        SELECT oid::regclass FROM etl.oracle_sources ORDER BY oid::regclass::text;
    """).splitlines() == ["r10_01_a.filtered", "r10_01_b.filtered", "r10_01_b.src"]
    assert snapshot()[1].splitlines()[:2] == ["1:old", "1:old"]
    for schema, server in (("r10_01_a", "r10_01_wa"), ("r10_01_b", "r10_01_wb")):
        expected = ["11:birch", "12:"] if schema == "r10_01_a" else ["12:"]
        rejected(schema[-1] + "_out", reason="не подтверждено")
        confirm = f"""
            SET LOCAL ROLE :"owner";
            SELECT etl.confirm_oracle_target('{schema}_out','{schema}.dst'::regclass,
                                               '{server}', :'ora', '{schema.upper()}');
        """
        begin = "BEGIN;\n\\getenv ora LAB_OWNER\n"
        assert "не совпадает" in pg(begin + confirm.replace(server, "wrong"), failure=True)
        pg(begin + confirm + "COMMIT;")
        for suffix, direction, deleted in [("in", "oracle2pg", 0), ("out", "pg2oracle", 1)]:
            flow = f"{schema}_{suffix}"
            last = last_run_id()
            pg(f"""SET ROLE :"runner"; CALL etl.load('{flow}');""")
            log = check_log(last, flow, "State-replace", direction, (len(expected), 0, deleted, 0))
            assert state(flow)["last_run_id"] == log["run_id"]
            if suffix == "in":
                assert pg(f"SELECT concat(id,':',label) FROM {schema}.local_rows ORDER BY id;").split() == expected
            else:
                assert oracle(f"select id||':'||label from {schema} order by id;").split() == expected
            print(flow, log["run_id"], "ok", log["inserted"], log["deleted"])
    before = snapshot()
    for _ in range(2):
        install()
        assert snapshot() == before
    print("two repeated installs preserved all data, bindings, states and logs")


def refusals():
    """Ошибки каталога, ролей и политики не должны расходовать даже номер запуска."""
    before = snapshot()
    rejected("a_in", """UPDATE etl.table_config SET source=format('%I.catalog_src', :'src')::regclass
                         WHERE id='r10_01_a_in';""")
    rejected("a_out", """UPDATE etl.table_config SET target=format('%I.catalog_dst', :'dst')::regclass
                          WHERE id='r10_01_a_out';""")
    rejected("a_in", "UPDATE etl.table_config SET source='r10_01_b.dst' WHERE id='r10_01_a_in';")
    rejected("a_out", "UPDATE etl.table_config SET target='r10_01_b.src' WHERE id='r10_01_a_out';")
    rejected("b_in", """
        CREATE OR REPLACE VIEW r10_01_b.filtered AS SELECT id,label FROM r10_01_b.src
            UNION ALL SELECT id,label FROM :"src".catalog_src;
    """)
    rejected("b_in", "CREATE TABLE r10_01_b.child () INHERITS (r10_01_b.src);")
    rejected("a_in", "DROP USER MAPPING FOR r10_01_view SERVER r10_01_ra;", "mapping")
    rejected("a_in", "REVOKE SELECT ON r10_01_a.src FROM r10_01_view;", "SELECT")
    rejected("b_in", 'DROP USER MAPPING FOR :"owner" SERVER r10_01_rb;', "mapping")
    rejected("b_out", 'DROP USER MAPPING FOR :"owner" SERVER r10_01_wb;', "mapping")
    rejected("b_out", 'REVOKE USAGE ON FOREIGN SERVER r10_01_wb FROM :"owner";', "USAGE")
    rejected("a_out", "ALTER FOREIGN TABLE r10_01_a.dst OPTIONS (ADD readonly 'YeS');", "readonly")
    for flow, obj, catalog in (("b_in", "src", "sources"), ("a_out", "dst", "targets")):
        name = f"r10_01_{flow[0]}.{obj}"
        alter = f"ALTER FOREIGN TABLE {name} OPTIONS (ADD dblink 'OTHER');"
        assert pg(f"""
            BEGIN; {alter}
            SET LOCAL ROLE :"owner";
            SELECT count(*) FROM etl.oracle_{catalog} WHERE oid = '{name}'::regclass;
            ROLLBACK;
        """) == "0"
        rejected(flow, alter, "Поток r10_01_" + flow)
    rejected("a_out", "ALTER FOREIGN TABLE r10_01_a.dst ALTER id OPTIONS (DROP key);", "key=")
    rejected("a_out", "ALTER FOREIGN TABLE r10_01_a.dst OPTIONS (SET schema 'OTHER');", "не подтверждено")
    rejected("a_out", "ALTER FOREIGN TABLE r10_01_a.dst OPTIONS (SET table 'R10_01_B');", "не подтверждено")
    rejected("a_out", "UPDATE etl.table_config SET target='r10_01_b.dst' WHERE id='r10_01_a_out';",
             "не подтверждено")
    install(write_servers=["r10_01_wa"])
    rejected("b_out")
    assert pg('SET ROLE :"owner"; SELECT oid::regclass FROM etl.oracle_targets;') == "r10_01_a.dst"
    install(write_servers=[])
    rejected("a_out")
    install(filter_schemas=[])
    rejected("b_in")
    install(read_servers=[])
    rejected("a_in")
    install()
    assert snapshot() == before
    print("catalog, privilege and policy refusals before running OK")


def concurrent_child():
    """Присоединяет локальный источник к foreign table после второй проверки."""
    before = snapshot()
    try:
        with ThreadPoolExecutor() as pool, session() as blocker:
            blocker("LOCK TABLE etl.run_log IN SHARE MODE;")
            load = pool.submit(rejected, "b_in", "SET LOCAL statement_timeout='30s';", "источник oracle_fdw")
            deadline = time.monotonic() + 15
            while pg("""SELECT count(*) FROM pg_locks WHERE relation='etl.run_log'::regclass
                       AND mode='RowExclusiveLock' AND NOT granted;""") != "1":
                if time.monotonic() >= deadline:
                    raise AssertionError("нет ожидания INSERT running")
                time.sleep(0.1)
            blocker("""
                CREATE TABLE r10_01_b.child () INHERITS (r10_01_b.src);
                INSERT INTO r10_01_b.child VALUES (99,'unexpected',1);
                COMMIT;
            """)
            load.result()
        # nextval при создании running не откатывается.
        after = snapshot()
        assert before[0].splitlines()[:-1] == after[0].splitlines()[:-1] and before[1] == after[1]
        assert int(after[0].splitlines()[-1].split("|")[0]) == int(before[0].splitlines()[-1].split("|")[0]) + 1
        print("concurrent child rejected, data and journal unchanged")
    finally:
        pg("DROP TABLE IF EXISTS r10_01_b.child;")


def concurrent_change():
    """Меняет table после первой сверки, пока CALL ждёт advisory-блокировку."""
    before = snapshot()
    oid = pg("SELECT 'r10_01_a.dst'::regclass::oid;")
    try:
        with ThreadPoolExecutor() as pool, session() as blocker:
            blocker(f"DO $$BEGIN PERFORM pg_advisory_xact_lock(4543564,{oid}); END$$;")
            load = pool.submit(rejected, "a_out", "SET LOCAL statement_timeout='30s';", "не подтверждено")
            wait_for_lock(f"classid=4543564 AND objid={oid}")
            pg("ALTER FOREIGN TABLE r10_01_a.dst OPTIONS (SET table 'R10_01_B');")
            assert pg("SELECT 'r10_01_a.dst'::regclass::oid;") == oid
            blocker("COMMIT;")
            load.result()
        assert snapshot() == before
        print("changed table with unchanged OID rejected after advisory wait", oid)
    finally:
        pg("ALTER FOREIGN TABLE r10_01_a.dst OPTIONS (SET table 'R10_01_A');")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--xe", action="store_true")
    prepare(parser.parse_args().xe)
    try:
        parameters()
        with destination("r10_01_a"), destination("r10_01_b"), bindings():
            check_contract()
            confirmed_loads()
            refusals()
            concurrent_change()
            concurrent_child()
    finally:
        execute("postgres", "bash", "/docker-entrypoint-initdb.d/01_lab.sh")
