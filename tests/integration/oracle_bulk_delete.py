"""Матрица массовой замены на выделенном Oracle XE. Запуск из docker/ с --xe."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
import json
import os
from pathlib import Path
import shutil
import subprocess

import psycopg2
from time import monotonic, sleep

from fixtures import oracle_admin
from lab import check_log, execute, last_run_id, oracle, pg, prepare, state


BAG = "bulk05__bag"
SIMPLE = "bulk05__simple"
PAIR = "bulk05__pair"
STEPS = {"delete_target", "insert", "verify"}


@contextmanager
def fixture():
    """Подтверждения и права создаются только для временной матрицы."""
    writer = oracle("select sys_context('USERENV','SESSION_USER') from dual;")
    assert writer.isidentifier()
    dictionaries = ("DBA_CONSTRAINTS", "DBA_TRIGGERS", "DBA_POLICIES")
    missing = [view for view in dictionaries if not oracle_admin(f"""
        SELECT privilege FROM dba_tab_privs WHERE owner='SYS' AND table_name='{view}'
          AND grantee='{writer}' AND privilege='SELECT';
    """)]
    for view in missing:
        oracle_admin(f"GRANT SELECT ON SYS.{view} TO {writer};")
    direct_execute = """
        SELECT a.privilege_type
        FROM pg_depend d JOIN pg_extension e ON e.oid=d.refobjid
        JOIN pg_proc p ON p.oid=d.objid
        CROSS JOIN LATERAL aclexplode(coalesce(p.proacl, acldefault('f', p.proowner))) a
        WHERE d.classid='pg_proc'::regclass AND d.refclassid='pg_extension'::regclass
          AND d.deptype='e' AND e.extname='oracle_fdw' AND p.proname='oracle_execute'
          AND a.grantee=:'owner'::regrole AND a.privilege_type='EXECUTE';
    """
    ext_sql = """SELECT format('%I.oracle_execute(name,text)', n.nspname)
                 FROM pg_extension e JOIN pg_namespace n ON n.oid=e.extnamespace
                 WHERE e.extname='oracle_fdw'"""
    extension_granted = not pg(direct_execute)
    if extension_granted:
        pg(f"""SELECT format('GRANT EXECUTE ON FUNCTION %s TO %I', ({ext_sql}), :'owner') \\gexec""")
    oracle_admin(f"""
        CREATE TABLE bulk05_bag(id NUMBER(9), label VARCHAR2(100), CHECK (id >= 0));
        CREATE TABLE bulk05_simple(id NUMBER(9) PRIMARY KEY, label VARCHAR2(100));
        CREATE TABLE bulk05_other(id NUMBER(9) PRIMARY KEY, label VARCHAR2(100));
        CREATE TABLE "Bulk05Pair"(id NUMBER(9), part NUMBER(9), label VARCHAR2(100), PRIMARY KEY(id,part));
        GRANT SELECT, INSERT, DELETE ON bulk05_bag TO {writer};
        GRANT SELECT, INSERT, DELETE ON bulk05_simple TO {writer};
        -- Первая запись заранее создаёт сегменты таблицы и PK:
        -- иначе новая Oracle-таблица может вернуть ORA-08177 на первом SERIALIZABLE INSERT.
        INSERT INTO bulk05_other VALUES(701, 'fixture');
        DELETE FROM bulk05_other WHERE id=701;
        COMMIT;
        GRANT SELECT, INSERT, DELETE ON bulk05_other TO {writer};
        GRANT SELECT, INSERT, DELETE ON "Bulk05Pair" TO {writer};
    """)
    try:
        pg("""
            BEGIN;
            CREATE TABLE :"app".bulk05_src(id int, label text);
            CREATE VIEW :"app".bulk05_view AS SELECT id,label FROM :"app".bulk05_src WHERE id IS NULL OR id<>0;
            CREATE VIEW :"app".bulk05_error AS SELECT id, (1/(id-id))::text AS label FROM :"app".bulk05_src;
            CREATE MATERIALIZED VIEW :"app".bulk05_pending AS SELECT * FROM :"app".bulk05_src WITH NO DATA;
            CREATE MATERIALIZED VIEW :"app".bulk05_cache AS SELECT id,id+1 AS part,label FROM :"app".bulk05_src;
            GRANT SELECT ON :"app".bulk05_src, :"app".bulk05_view, :"app".bulk05_error,
                            :"app".bulk05_pending, :"app".bulk05_cache TO :"owner";
            SET LOCAL ROLE :"owner";
            CREATE FOREIGN TABLE :"dst".bulk05_bag(id int,label text) SERVER :"ws"
                OPTIONS (schema :'ora', table 'BULK05_BAG');
            CREATE FOREIGN TABLE :"dst".bulk05_simple(id int OPTIONS(key 'true'),label text) SERVER :"ws"
                OPTIONS (schema :'ora', table 'BULK05_SIMPLE');
            CREATE FOREIGN TABLE :"dst".bulk05_pair(id int OPTIONS(key 'true'),part int OPTIONS(key 'true'),label text)
                SERVER :"ws" OPTIONS (schema :'ora', table 'Bulk05Pair');
            INSERT INTO etl.table_config(id,direction,source,target,profile,load_mode,write_mode,delete_check_mode,oracle_bulk_delete)
            SELECT 'bulk05__'||id, 'pg2oracle', format('%I.bulk05_%s', :'app', src)::regclass,
                   format('%I.bulk05_%s', :'dst', id)::regclass,'State-replace','full','replace','none', bulk
            FROM (VALUES ('bag','view',true),('simple','src',false),('pair','cache',true)) v(id,src,bulk);
            SELECT etl.confirm_oracle_target(id,target, :'ws', :'ora', remote)
            FROM etl.table_config JOIN (VALUES ('bulk05__bag','BULK05_BAG'),('bulk05__simple','BULK05_SIMPLE'),
                 ('bulk05__pair','Bulk05Pair')) v(id,remote) USING(id);
            COMMIT;
        """)
        yield writer
    finally:
        pg("""
            BEGIN;
            DELETE FROM etl.oracle_bulk_targets WHERE target = (SELECT target FROM etl.table_config WHERE id='bulk05__bag');
            DELETE FROM etl.table_state WHERE id IN ('bulk05__bag','bulk05__simple','bulk05__pair');
            DELETE FROM etl.table_config WHERE id IN ('bulk05__bag','bulk05__simple','bulk05__pair');
            DROP FOREIGN TABLE IF EXISTS :"dst".bulk05_bag, :"dst".bulk05_simple, :"dst".bulk05_pair;
            DROP MATERIALIZED VIEW IF EXISTS :"app".bulk05_pending, :"app".bulk05_cache;
            DROP VIEW IF EXISTS :"app".bulk05_view, :"app".bulk05_error;
            DROP TABLE IF EXISTS :"app".bulk05_src;
            COMMIT;
        """)
        oracle_admin("""DROP TABLE bulk05_bag PURGE;
                        DROP TABLE bulk05_simple PURGE;
                        DROP TABLE bulk05_other PURGE;
                        DROP TABLE "Bulk05Pair" PURGE;""")
        if extension_granted:
            pg(f"""SELECT format('REVOKE EXECUTE ON FUNCTION %s FROM %I', ({ext_sql}), :'owner') \\gexec""")
        for view in missing:
            oracle_admin(f"REVOKE SELECT ON SYS.{view} FROM {writer};")


def rows(table):
    """Читает данные независимо от PostgreSQL и кэша oracle_fdw."""
    projection = "id,part,label" if table == '"Bulk05Pair"' else "id,label"
    result = oracle(f"SELECT JSON_ARRAY({projection} NULL ON NULL) FROM {table} ORDER BY {projection};")
    return [json.loads(row) for row in result.splitlines()]


def load(flow, table, expected, *, rollback=False):
    before, saved, boundary = rows(table), state(flow), last_run_id()
    if rollback:
        data = pg(f"""
            BEGIN;
            SET LOCAL ROLE :"owner";
            CALL etl.load('{flow}');
            SELECT row_to_json(r) FROM etl.run_log r WHERE id='{flow}' AND run_id>{boundary};
            ROLLBACK;
        """)
        log = json.loads(data)
        assert [log[key] for key in ("deleted", "inserted")] == [len(before), len(expected)], log
        assert rows(table) == before and state(flow) == saved and last_run_id() == boundary
    else:
        pg(f"""BEGIN; SET LOCAL ROLE :"owner"; CALL etl.load('{flow}'); COMMIT;""")
        assert rows(table) == expected, (rows(table), expected)
        log = check_log(boundary, flow, "State-replace", "pg2oracle", (len(expected), 0, len(before), 0))
        assert state(flow)["last_run_id"] == log["run_id"]
    assert log["status"] == "ok" and STEPS.issubset({step["code"] for step in log["steps"]}), log
    print(flow, "ROLLBACK" if rollback else "COMMIT", "run", log["run_id"],
          "deleted", log["deleted"], "inserted", log["inserted"], "oracle", rows(table), flush=True)


def rejected(reason, *, sql="", flow=BAG, table="bulk05_bag"):
    before, saved, boundary = rows(table), state(flow), last_run_id()
    error = pg(f"""
        \\set VERBOSITY verbose
        BEGIN;
        {sql}
        SET LOCAL ROLE :"owner";
        CALL etl.load('{flow}');
        COMMIT;
    """, failure=True)
    assert reason in error, error
    assert rows(table) == before and state(flow) == saved and last_run_id() == boundary
    print(flow, "rejected", reason, "oracle", before, "state", saved, flush=True)


def functional():
    oracle_admin("""
        INSERT INTO bulk05_bag VALUES(91,'old');
        INSERT INTO bulk05_simple VALUES(91,'old');
        INSERT INTO "Bulk05Pair" VALUES(91,92,'old');
        COMMIT;
    """)
    pg('INSERT INTO :"app".bulk05_src VALUES (1,\'one\'),(2,NULL); REFRESH MATERIALIZED VIEW :"app".bulk05_cache;')
    load(SIMPLE, "bulk05_simple", [[1, "one"], [2, None]])
    pg(f"UPDATE etl.table_config SET oracle_bulk_delete=true WHERE id='{SIMPLE}';")
    load(SIMPLE, "bulk05_simple", [[1, "one"], [2, None]])
    load(PAIR, '"Bulk05Pair"', [[1, 2, "one"], [2, 3, None]])
    pg('INSERT INTO :"app".bulk05_src VALUES (1,\'one\'),(NULL,NULL),(NULL,NULL),(0,\'filtered\');')
    expected = [[1, "one"], [1, "one"], [2, None], [None, None], [None, None]]
    load(BAG, "bulk05_bag", expected)
    # Имитируем обновление БД со старыми допусками на другой mapping и объект.
    pg("""
        INSERT INTO etl.oracle_bulk_targets
            (target, server_oid, endpoint_sha256, system_name, pdb_name, remote_schema, remote_table,
             mapping_oid, database_name, oracle_user, object_id)
        SELECT target, 0, 'old', 'old', 'old', 'old', 'old', 0, 'bulk05_old', 'old', 1
        FROM etl.table_config WHERE id='bulk05__bag';
        INSERT INTO etl.oracle_bulk_peers (bulk_target, peer_target, bulk_identity, peer_signature)
        SELECT b.target, peer.target, '[]', '[]' FROM etl.table_config b CROSS JOIN etl.table_config peer
        WHERE b.id='bulk05__bag' AND peer.id='bulk05__simple';
    """)
    load(BAG, "bulk05_bag", expected)
    pg('DELETE FROM :"app".bulk05_src;')
    load(BAG, "bulk05_bag", [], rollback=True)
    load(BAG, "bulk05_bag", [])
    load(BAG, "bulk05_bag", [])
    pg('INSERT INTO :"app".bulk05_src VALUES (8,\'new\');')
    load(BAG, "bulk05_bag", [[8, "new"]])


def effective_privileges(writer):
    """Проверяет наследуемый EXECUTE и права роли Oracle на чужую таблицу."""
    pg(r"""
        BEGIN;
        CREATE ROLE bulk05_executor;
        GRANT bulk05_executor TO :"owner";
        SELECT format('REVOKE EXECUTE ON FUNCTION %I.oracle_execute(name,text) FROM PUBLIC, %I',
                      n.nspname, :'owner') FROM pg_extension e JOIN pg_namespace n ON n.oid=e.extnamespace
                      WHERE e.extname='oracle_fdw' \gexec
        SELECT format('GRANT EXECUTE ON FUNCTION %I.oracle_execute(name,text) TO bulk05_executor',
                      n.nspname) FROM pg_extension e JOIN pg_namespace n ON n.oid=e.extnamespace
                      WHERE e.extname='oracle_fdw' \gexec
        SET LOCAL ROLE :"owner";
        CALL etl.load('bulk05__bag');
        ROLLBACK;
    """)
    oracle_admin("CREATE ROLE bulk05_writer_role;")
    try:
        oracle_admin(f"""GRANT SELECT, INSERT, DELETE ON bulk05_bag TO bulk05_writer_role;
                         GRANT bulk05_writer_role TO {writer};
                         REVOKE SELECT, INSERT, DELETE ON bulk05_bag FROM {writer};""")
        oracle_admin("INSERT INTO bulk05_bag VALUES(77,'before role load');\nCOMMIT;")
        load(BAG, "bulk05_bag", [[8, "new"]])
        oracle_admin("REVOKE INSERT ON bulk05_bag FROM bulk05_writer_role;")
        rejected("ORA-01031")
    finally:
        oracle_admin(f"""GRANT SELECT, INSERT, DELETE ON bulk05_bag TO {writer};
                         DROP ROLE bulk05_writer_role;""")


@contextmanager
def public_execute():
    """На одноразовом scheduler проверяет EXECUTE только через PUBLIC."""
    function = pg("""SELECT format('%I.oracle_execute(name,text)', n.nspname)
                     FROM pg_extension e JOIN pg_namespace n ON n.oid=e.extnamespace WHERE extname='oracle_fdw';""")
    had_public = pg(f"""SELECT EXISTS (SELECT FROM pg_proc p,
                     aclexplode(coalesce(p.proacl, acldefault('f',p.proowner))) acl
                     WHERE p.oid='{function}'::regprocedure AND acl.grantee=0
                       AND acl.privilege_type='EXECUTE');""") == "t"
    pg(f'BEGIN; REVOKE EXECUTE ON FUNCTION {function} FROM :"owner"; '
       f'GRANT EXECUTE ON FUNCTION {function} TO PUBLIC; COMMIT;')
    try:
        yield
    finally:
        restore = "" if had_public else f"REVOKE EXECUTE ON FUNCTION {function} FROM PUBLIC;"
        pg(f'BEGIN; GRANT EXECUTE ON FUNCTION {function} TO :"owner"; {restore} COMMIT;')


def rejects(writer):
    rejected("etl_oracle_key", sql=f"UPDATE etl.table_config SET oracle_bulk_delete=false WHERE id='{BAG}';")
    rejected("etl_bulk_mode", sql=f"""
        UPDATE etl.table_config SET profile='State-full', write_mode='upsert', key_cols='{{id}}' WHERE id='{BAG}';
    """)
    rejected("oracle_fdw не подтверждено", sql='ALTER FOREIGN TABLE :"dst".bulk05_bag OPTIONS (SET table \'BULK05_OTHER\');')
    rejected("etl_bulk_trigger", sql="""
        CREATE FUNCTION pg_temp.bulk_delete_trigger() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN RETURN OLD; END$$;
        CREATE TRIGGER bulk_delete_trigger BEFORE DELETE ON :"dst".bulk05_bag
            FOR EACH ROW EXECUTE FUNCTION pg_temp.bulk_delete_trigger();
    """)
    rejected("etl_bulk_privilege", sql="""
        REVOKE INSERT ON :"dst".bulk05_bag FROM :"owner";
        GRANT INSERT(label) ON :"dst".bulk05_bag TO :"owner";
    """)
    rejected("etl_bulk_execute", sql="""
        SELECT format('REVOKE EXECUTE ON FUNCTION %I.oracle_execute(name,text) FROM PUBLIC, %I', n.nspname, :'owner')
        FROM pg_extension e JOIN pg_namespace n ON n.oid=e.extnamespace WHERE e.extname='oracle_fdw' \\gexec
    """)
    pg(f"""
        BEGIN;
        CREATE SCHEMA bulk05_extension;
        GRANT USAGE ON SCHEMA bulk05_extension TO :"owner";
        ALTER EXTENSION oracle_fdw SET SCHEMA bulk05_extension;
        SET LOCAL ROLE :"owner";
        CALL etl.load('{BAG}');
        ROLLBACK;
    """)
    for item, reason in (("error", "division by zero"), ("pending", "etl_view_unpopulated")):
        rejected(reason, sql=f"""
            SET LOCAL ROLE :"owner";
            UPDATE etl.table_config SET source=format('%I.bulk05_{item}', :'app')::regclass WHERE id='{BAG}';
            SELECT etl.confirm_oracle_target(id,target, :'ws', :'ora', 'BULK05_BAG') FROM etl.table_config WHERE id='{BAG}';
        """)
    rejected("ORA-02290", sql='INSERT INTO :"app".bulk05_src VALUES (-1,\'rejected\');')
    for spec in ("BEFORE DELETE", "AFTER DELETE"):
        level = "FOR EACH ROW" if spec == "BEFORE DELETE" else ""
        schema = pg("SELECT :'ora';")
        oracle_admin(f"""
            CREATE TRIGGER {schema}.bulk05_trigger {spec} ON bulk05_bag {level}
            BEGIN NULL; END;
            /
        """)
        try:
            rejected("ORA-20904")
        finally:
            oracle_admin(f"DROP TRIGGER {schema}.bulk05_trigger;")
    oracle_admin(f"""
        GRANT REFERENCES ON bulk05_simple TO SYSTEM;
        CREATE TABLE system.bulk05_child(id NUMBER(9) REFERENCES {schema}.bulk05_simple(id) ON DELETE CASCADE);
        INSERT INTO system.bulk05_child VALUES(1);
        COMMIT;
    """)
    try:
        assert oracle(f"""SELECT COUNT(*) FROM ALL_CONSTRAINTS
                          WHERE owner='SYSTEM' AND table_name='BULK05_CHILD';""") == "0"
        rejected("ORA-20905", flow=SIMPLE, table="bulk05_simple")
        assert oracle_admin("SELECT id FROM system.bulk05_child;") == "1"
    finally:
        oracle_admin("DROP TABLE system.bulk05_child PURGE;")
    oracle_admin(f"REVOKE SELECT ON SYS.DBA_CONSTRAINTS FROM {writer};")
    try:
        rejected("PL/SQL: ORA-00942")
    finally:
        oracle_admin(f"GRANT SELECT ON SYS.DBA_CONSTRAINTS TO {writer};")
    oracle_admin(f"""
        CREATE TRIGGER {schema}.bulk05_trigger BEFORE INSERT ON bulk05_bag FOR EACH ROW
        BEGIN :NEW.label := 'changed'; END;
        /
    """)
    try:
        rejected("содержимое приёмника не соответствует снимку")
    finally:
        oracle_admin(f"DROP TRIGGER {schema}.bulk05_trigger;")
    # Ошибка возникает после непосредственного DELETE, даже когда INSERT
    # не получил ни одной строки. Оригинальный oracle_execute выполняет DML.
    rejected("ORA-20907", sql="""
        DELETE FROM :"app".bulk05_src;
        SET LOCAL ROLE :"owner";
        ALTER FUNCTION etl.oracle_bulk_execute(etl.oracle_bulk_targets,boolean,bigint) RENAME TO bulk05_execute;
        CREATE FUNCTION etl.oracle_bulk_execute(etl.oracle_bulk_targets,boolean,bigint DEFAULT NULL)
        RETURNS void LANGUAGE sql AS $$SELECT etl.bulk05_execute($1,$2,$3+1)$$;
    """)


def independent_writer_unavailable(writer):
    """Недоступность другого приёмника не срывает массовую замену."""
    saved = state(SIMPLE)
    oracle_admin(f"REVOKE SELECT, INSERT, DELETE ON bulk05_simple FROM {writer};")
    try:
        assert oracle("""
            SELECT COUNT(*) FROM ALL_OBJECTS
            WHERE owner='&lab_owner' AND object_name='BULK05_SIMPLE' AND object_type='TABLE';
        """) == "0"
        load(BAG, "bulk05_bag", [[8, "new"]])
        assert state(SIMPLE) == saved
    finally:
        oracle_admin(f"GRANT SELECT, INSERT, DELETE ON bulk05_simple TO {writer};")


def row_method_without_execute():
    """Обычный маршрут с PK работает после отзыва EXECUTE."""
    before, saved = rows("bulk05_simple"), state(SIMPLE)
    pg(f"""
        BEGIN;
        SELECT format('REVOKE EXECUTE ON FUNCTION %I.oracle_execute(name,text) FROM PUBLIC, %I', n.nspname, :'owner')
        FROM pg_extension e JOIN pg_namespace n ON n.oid=e.extnamespace WHERE e.extname='oracle_fdw' \\gexec
        SET LOCAL ROLE :"owner";
        UPDATE etl.table_config SET oracle_bulk_delete=false WHERE id='{SIMPLE}';
        CALL etl.load('{SIMPLE}');
        ROLLBACK;
    """)
    assert rows("bulk05_simple") == before and state(SIMPLE) == saved
    print("known independent row-method writer works without oracle_execute", flush=True)
    result = pg(fr"""
        BEGIN;
        SELECT format('REVOKE EXECUTE ON FUNCTION %I.oracle_execute(name,text) FROM PUBLIC, %I', n.nspname, :'owner')
        FROM pg_extension e JOIN pg_namespace n ON n.oid=e.extnamespace WHERE e.extname='oracle_fdw' \gexec
        SET LOCAL ROLE :"owner";
        CREATE FOREIGN TABLE :"dst".bulk05_new(id int OPTIONS (key 'true'),label text)
            SERVER :"ws" OPTIONS (schema :'ora', table 'BULK05_OTHER');
        INSERT INTO etl.table_config(id,direction,source,target,profile,load_mode,write_mode,delete_check_mode)
        SELECT 'bulk05__new',direction,source,format('%I.bulk05_new', :'dst')::regclass,
               profile,load_mode,write_mode,delete_check_mode FROM etl.table_config WHERE id='{SIMPLE}';
        SELECT etl.confirm_oracle_target(id,target, :'ws', :'ora','BULK05_OTHER')
        FROM etl.table_config WHERE id='bulk05__new';
        CALL etl.load('bulk05__new');
        SELECT 'ordinary registered' FROM etl.run_log
        WHERE id='bulk05__new' AND status='ok' AND deleted=0 AND inserted=1;
        ROLLBACK;
    """)
    assert "ordinary registered" in result, result
    assert rows("bulk05_other") == []
    print("new independent row-method writer works alongside an active bulk flow", flush=True)



def scheduler_registration(writer):
    """Два бесключевых приёмника одного сервера в обоих режимах политики."""
    from r11_airflow import ADMIN, CRM, DAGS, ROOT, parsed, probe, record, trigger, version, write

    if (ROOT / ".git").exists() or os.getenv("R11_DISPOSABLE") != str(ROOT):
        raise RuntimeError("Для проверки scheduler нужна одноразовая копия")
    policy = DAGS / "ora_pg_etl/policy.json"
    original = policy.read_text()
    rules = json.loads(original)
    template = next(r for r in rules if (r["project"], r["env"]) == ("crm", "DEV"))
    app, dst, server, schema = pg("SELECT :'app', :'dst', :'ws', :'ora';").split("|")
    project = "bulkprobe"
    root = DAGS / project
    assert not root.exists()
    assert pg("SELECT count(*) FROM etl.oracle_server_identity") == "0"
    oracle_admin(f"""CREATE TABLE bulk05_twin(id NUMBER(9), label VARCHAR2(100));
                     GRANT SELECT, INSERT, DELETE ON bulk05_twin TO {writer};""")
    try:
        pg("""SET ROLE :"owner";
              CREATE FOREIGN TABLE :"dst".bulk05_twin(id int,label text) SERVER :"ws"
                  OPTIONS (schema :'ora', table 'BULK05_TWIN');""")
        flows = root / "etl/config/flows"
        flows.mkdir(parents=True)
        shutil.copytree(CRM.parent / "envs", flows.parent / "envs")
        shutil.copy(CRM.parents[1] / "dag_crm_etl.py", root / "etl/dag_bulkprobe_etl.py")
        for mode in ("explicit", "current"):
            rule = dict(template, project=project, sources=[app], targets=[dst])
            if mode == "explicit":
                rule.update(reads=[], writes=[
                    dict(relation=f"{dst}.bulk05_{name}", server=server, schema=schema, table="BULK05_" + name.upper())
                    for name in ("bag", "twin")])
            else:
                del rule["reads"], rule["writes"]
            write(policy, json.dumps([*rules, rule]))
            execute("airflow", "bash", "/opt/airflow/lab.sh", "--policy-only")
            ids = {}
            for name in ("bag", "twin"):
                key = f"{project}__{mode}_{name}"
                ids[key] = name
                write(flows / (key + ".yaml"), dict(postgres="dwh", direction="pg2oracle",
                      source=app + ".bulk05_src", target=dst + ".bulk05_" + name, profile="State-replace",
                      oracle_bulk_delete=True, schedule="0 6 * * *", timezone="UTC", enabled=True))
            for key in ids:
                version(key)
                route = record(key)["route"]
                assert (route.get("mode") == "current_fdw" if mode == "current" else
                        (route["server"], route["system"], route["pdb"]) == (server, None, None))
            parsed(ADMIN, expected=probe("crm_labels")[ADMIN])
            for operation in ("check", "apply"):
                trigger(ADMIN, dict(project=project, operation=operation))
            for key, name in ids.items():
                oracle_admin(f"INSERT INTO bulk05_{name} VALUES(90,'before');\nCOMMIT;")
                load(key, "bulk05_" + name, [[8, "new"]])
                (flows / (key + ".yaml")).unlink()
            # Два режима регистрируют разные ID и выполняют независимую загрузку.
            print(mode, "sync, admin check/apply, два CALL и снимки Oracle OK", flush=True)
    finally:
        if root.exists():
            shutil.rmtree(root)
        write(policy, original)
        execute("airflow", "bash", "/opt/airflow/lab.sh", "--policy-only")
        pg("""DELETE FROM etl.table_state WHERE id LIKE 'bulkprobe!_!_%' ESCAPE '!';
              DELETE FROM etl.table_config WHERE id LIKE 'bulkprobe!_!_%' ESCAPE '!';
              DROP FOREIGN TABLE IF EXISTS :"dst".bulk05_twin;""")
        oracle_admin("DROP TABLE bulk05_twin PURGE;")


def writer_during_replace():
    """Останавливает настоящий CALL после подсчёта и перед COMMIT для наблюдения из Oracle."""
    command = """
        BEGIN;
        SET LOCAL ROLE :"owner";
        ALTER FUNCTION etl.oracle_bulk_execute(etl.oracle_bulk_targets,boolean,bigint) RENAME TO bulk05_execute;
        CREATE FUNCTION etl.oracle_bulk_execute(etl.oracle_bulk_targets,boolean,bigint DEFAULT NULL)
        RETURNS void LANGUAGE plpgsql AS $$BEGIN
            IF $2 THEN PERFORM pg_advisory_xact_lock(57005,0); END IF;
            IF $3 IS NOT NULL THEN PERFORM pg_advisory_xact_lock(57005,1); END IF;
            PERFORM etl.bulk05_execute($1,$2,$3);
        END;$$;
        CALL etl.load('bulk05__bag');
        SELECT pg_advisory_xact_lock(57005,2);
        DROP FUNCTION etl.oracle_bulk_execute(etl.oracle_bulk_targets,boolean,bigint);
        ALTER FUNCTION etl.bulk05_execute(etl.oracle_bulk_targets,boolean,bigint) RENAME TO oracle_bulk_execute;
        COMMIT;
    """
    pg("""UPDATE :"app".bulk05_src SET label='committed';""")
    with ThreadPoolExecutor(max_workers=1) as worker, closing(psycopg2.connect(
        host="127.0.0.1", port=os.environ["PG_PORT"], dbname="dwh", user="airflow_fdw",
        password=execute("postgres", "printenv", "SINGLE_PASS"),
    )) as gate, gate.cursor() as cur:
        gate.autocommit = True
        cur.execute("SELECT pg_advisory_lock(57005,i) FROM generate_series(0,2) i")
        call = worker.submit(pg, command)
        for step in (0, 1, 2):
            deadline = monotonic() + 25
            while True:
                cur.execute("SELECT EXISTS (SELECT FROM pg_locks WHERE locktype='advisory' AND "
                            "classid=57005 AND objid=%s AND NOT granted)", (step,))
                if cur.fetchone()[0]:
                    break
                if call.done():
                    call.result()
                assert monotonic() < deadline, step
                sleep(0.1)
            if step == 0:
                # Писатель завершился после материализации, до получения блокировки.
                oracle_admin("INSERT INTO bulk05_bag VALUES(9,'before lock');")
                cur.execute("SELECT pg_advisory_unlock(57005,0)")
                continue
            assert rows("bulk05_bag") == [[8, "new"], [9, "before lock"]]
            # Внешняя транзакция пытается зарезервировать таблицу для INSERT.
            oracle_admin("""
                BEGIN
                    LOCK TABLE bulk05_bag IN ROW EXCLUSIVE MODE NOWAIT;
                    RAISE_APPLICATION_ERROR(-20999, 'writer acquired lock');
                EXCEPTION WHEN OTHERS THEN IF SQLCODE <> -54 THEN RAISE; END IF;
                END;
                /
            """)
            cur.execute("SELECT pg_advisory_unlock(57005,%s)", (step,))
        call.result()
    assert rows("bulk05_bag") == [[8, "committed"]]
    assert pg("SELECT deleted,inserted FROM etl.run_log WHERE id='bulk05__bag' ORDER BY run_id DESC LIMIT 1") == "2|1"
    pg("""UPDATE :"app".bulk05_src SET label='new';""")
    load(BAG, "bulk05_bag", [[8, "new"]])
    print("После count и после INSERT до COMMIT: прежний снимок, другой писатель получил ORA-00054", flush=True)


def concurrent_writer():
    """Незавершённая запись из Oracle блокирует bulk ещё до первого DELETE."""
    with subprocess.Popen(
        ["docker", "compose", "exec", "-T", "oracle", "bash", "-ec",
         'sqlplus -s -L / as sysdba'], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT, text=True,
    ) as process:
        try:
            assert process.stdin is not None
            process.stdin.write("""whenever sqlerror exit failure rollback
                alter session set container=XEPDB1;
                exec DBMS_APPLICATION_INFO.SET_MODULE('bulk05_writer',NULL);
                update demo_data.bulk05_bag set label='not committed' where id=8;
                exec DBMS_SESSION.SLEEP(20);
                rollback;
                exit success;
            """)
            process.stdin.flush()
            deadline = monotonic() + 8
            while oracle_admin("SELECT COUNT(*) FROM v$session WHERE module='bulk05_writer' AND event='PL/SQL lock timer';") != "1":
                assert monotonic() < deadline, "Oracle writer did not obtain its lock"
                sleep(0.2)
            rejected("ORA-00054")
            assert rows("bulk05_bag") == [[8, "new"]]
        finally:
            output, _ = process.communicate(timeout=30)
        assert process.returncode == 0, output


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--xe", required=True, action="store_true")
    parser.add_argument("--reconcile", action="store_true", help="проверить ручную сверку в Airflow")
    parser.add_argument("--expect-isolation", choices=("default", "serializable", "read_committed"))
    args = parser.parse_args()
    prepare(args.xe, airflow=args.reconcile)
    isolation = pg("""SELECT coalesce((SELECT option_value FROM pg_options_to_table(srvoptions)
                      WHERE option_name='isolation_level'), 'default') FROM pg_foreign_server WHERE srvname=:'ws';""")
    print("Изоляция сервера записи:", isolation, flush=True)
    if args.expect_isolation:
        assert isolation == args.expect_isolation, (isolation, args.expect_isolation)
    with fixture() as writer:
        functional()
        effective_privileges(writer)
        rejects(writer)
        independent_writer_unavailable(writer)
        row_method_without_execute()
        concurrent_writer()
        writer_during_replace()
        if args.reconcile:
            with public_execute():
                scheduler_registration(writer)
            pg("""UPDATE :"app".bulk05_src SET id=9, label='after lost reply';""")
            print(execute("airflow", "python", "-", sql=Path(__file__).with_name(
                "oracle_bulk_reconcile.py").read_text(encoding="utf-8")))
            assert rows("bulk05_bag") == [[9, "after lost reply"]]
