"""Матрица массовой замены на выделенном Oracle XE. Запуск из docker/ с --xe."""

import argparse
from contextlib import contextmanager
from ipaddress import ip_address
import json
from pathlib import Path
import subprocess
from time import monotonic, sleep

from fixtures import oracle_admin
from lab import check_log, execute, last_run_id, oracle, pg, prepare, state


BAG = "bulk05__bag"
SIMPLE = "bulk05__simple"
PAIR = "bulk05__pair"
STEPS = {"delete_target", "insert", "verify"}


def mapping():
    return oracle("""
        select sys_context('USERENV','DB_UNIQUE_NAME') || '|' ||
               sys_context('USERENV','SESSION_USER') from dual;
    """).split("|")


@contextmanager
def fixture():
    """Подтверждения и права создаются только для временной матрицы."""
    database, writer = mapping()
    assert database.isidentifier() and writer.isidentifier()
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
    schema = pg("SELECT :'ora';")
    assert schema.isidentifier()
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
        for table, remote in (("bag", "BULK05_BAG"), ("simple", "BULK05_SIMPLE"), ("pair", "Bulk05Pair")):
            target_oid = oracle_admin(f"""
                SELECT object_id FROM dba_objects WHERE object_type='TABLE' AND owner='{schema}' AND object_name='{remote}';
            """)
            assert target_oid.isdigit()
            pg(f"""
                BEGIN;
                SET LOCAL ROLE :"owner";
                SELECT etl.confirm_oracle_bulk_target(format('%I.bulk05_{table}', :'dst')::regclass,
                    '{database}', '{writer}', {target_oid});
                COMMIT;
            """)
        yield writer
    finally:
        pg("""
            BEGIN;
            DELETE FROM etl.oracle_bulk_targets WHERE target IN (
                SELECT target FROM etl.table_config WHERE id IN ('bulk05__bag','bulk05__simple','bulk05__pair')
            );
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
    load(BAG, "bulk05_bag", expected)
    pg('DELETE FROM :"app".bulk05_src;')
    load(BAG, "bulk05_bag", [], rollback=True)
    load(BAG, "bulk05_bag", [])
    load(BAG, "bulk05_bag", [])
    pg('INSERT INTO :"app".bulk05_src VALUES (8,\'new\');')
    load(BAG, "bulk05_bag", [[8, "new"]])


def rejects(writer):
    rejected("etl_oracle_key", sql=f"UPDATE etl.table_config SET oracle_bulk_delete=false WHERE id='{BAG}';")
    rejected("etl_bulk_mode", sql=f"""
        UPDATE etl.table_config SET profile='State-full', write_mode='upsert', key_cols='{{id}}' WHERE id='{BAG}';
    """)
    rejected("etl_bulk_route", sql=f"""
        DELETE FROM etl.oracle_bulk_targets WHERE target=(SELECT target FROM etl.table_config WHERE id='{BAG}');
    """)
    rejected("oracle_fdw не подтверждено", sql='ALTER FOREIGN TABLE :"dst".bulk05_bag OPTIONS (SET table \'BULK05_OTHER\');')
    rejected("etl_bulk_route", sql=f"""
        UPDATE etl.oracle_bulk_targets SET mapping_oid=0 WHERE target=(SELECT target FROM etl.table_config WHERE id='{BAG}');
    """)
    rejected("ORA-20901", sql=f"""
        UPDATE etl.oracle_bulk_targets SET database_name='other' WHERE target=(SELECT target FROM etl.table_config WHERE id='{BAG}');
        UPDATE etl.oracle_bulk_peers p
        SET bulk_identity=jsonb_build_array(b.database_name, b.pdb_name, b.object_id)
        FROM etl.oracle_bulk_targets b JOIN etl.table_config c ON c.target=b.target
        WHERE c.id='{BAG}' AND p.bulk_target=b.target;
    """)
    rejected("ORA-20901", sql=f"""
        UPDATE etl.oracle_bulk_targets SET oracle_user='other' WHERE target=(SELECT target FROM etl.table_config WHERE id='{BAG}');
    """)
    rejected("ORA-20902", sql=f"""
        UPDATE etl.oracle_bulk_targets SET object_id=1 WHERE target=(SELECT target FROM etl.table_config WHERE id='{BAG}');
        UPDATE etl.oracle_bulk_peers p
        SET bulk_identity=jsonb_build_array(b.database_name, b.pdb_name, b.object_id)
        FROM etl.oracle_bulk_targets b JOIN etl.table_config c ON c.target=b.target
        WHERE c.id='{BAG}' AND p.bulk_target=b.target;
    """)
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
        SELECT format('REVOKE EXECUTE ON FUNCTION %I.oracle_execute(name,text) FROM %I', n.nspname, :'owner')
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
    rejected("etl_bulk_shared", sql="""
        INSERT INTO etl.table_config(id,direction,source,target,profile,load_mode,write_mode,delete_check_mode)
        SELECT 'bulk05__conflict',direction,source,target,profile,load_mode,write_mode,delete_check_mode
        FROM etl.table_config WHERE id='bulk05__bag';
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


def competing_routes():
    """Два адреса одной физической Oracle PDB и разные логические системы."""
    oracle_ip = ip_address(execute("oracle", "getent", "ahostsv4", "oracle").split()[0])
    alternate = r"""
        SELECT format('CREATE SERVER bulk05_alias FOREIGN DATA WRAPPER oracle_fdw OPTIONS (dbserver %L)',
                      replace(o.option_value, 'oracle:', '{oracle_ip}:'))
        FROM pg_foreign_server s CROSS JOIN LATERAL pg_options_to_table(s.srvoptions) o
        WHERE s.srvname=:'ws' AND o.option_name='dbserver' \gexec
        SELECT format('CREATE USER MAPPING FOR %I SERVER bulk05_alias OPTIONS (%s)', :'owner',
                      string_agg(format('%I %L', o.option_name, o.option_value), ', '))
        FROM pg_user_mappings m CROSS JOIN LATERAL pg_options_to_table(m.umoptions) o
        WHERE m.srvname=:'ws' AND m.umuser=:'owner'::regrole \gexec
        GRANT USAGE ON FOREIGN SERVER bulk05_alias TO :"owner";
        SET LOCAL ROLE :"owner";
        UPDATE etl.oracle_policy SET write_servers=array_append(write_servers,'bulk05_alias');
        SELECT etl.confirm_oracle_server('bulk05_alias', 'different_logical_system', i.pdb_name,
                                         replace(o.option_value, 'oracle:', '{oracle_ip}:'))
        FROM etl.oracle_server_identity i JOIN pg_foreign_server s ON s.srvname=i.server_name
        CROSS JOIN LATERAL pg_options_to_table(s.srvoptions) o
        WHERE i.server_name=:'ws' AND o.option_name='dbserver';
        SELECT 1 / (a.endpoint_sha256 <> b.endpoint_sha256)::int
        FROM etl.oracle_server_identity a CROSS JOIN etl.oracle_server_identity b
        WHERE a.server_name=:'ws' AND b.server_name='bulk05_alias';
        CREATE FOREIGN TABLE :"dst".bulk05_alias(id int OPTIONS (key 'true'),label text)
            SERVER bulk05_alias OPTIONS (schema :'ora', table 'BULK05_SIMPLE');
    """.format(oracle_ip=oracle_ip)
    register = """
        INSERT INTO etl.table_config(id,direction,source,target,profile,load_mode,write_mode,delete_check_mode)
        SELECT 'bulk05__alias',direction,source,format('%I.bulk05_alias', :'dst')::regclass,
               profile,load_mode,write_mode,delete_check_mode FROM etl.table_config WHERE id='bulk05__simple';
    """
    confirmation = """SELECT etl.confirm_oracle_target(id,target,'bulk05_alias', :'ora','BULK05_SIMPLE')
                      FROM etl.table_config WHERE id='bulk05__alias';"""
    # Старые метаданные подтверждения могли появиться до введения защиты.
    legacy = """INSERT INTO etl.oracle_bindings(id,target,server_name,remote_schema,remote_table)
                SELECT id,target,'bulk05_alias', :'ora','BULK05_SIMPLE'
                FROM etl.table_config WHERE id='bulk05__alias';"""
    for action, error_code in (
        ("""SELECT etl.confirm_oracle_bulk_target(format('%I.bulk05_alias', :'dst')::regclass,
                    database_name, oracle_user, object_id)
            FROM etl.oracle_bulk_targets WHERE target=format('%I.bulk05_simple', :'dst')::regclass;""",
         "etl_bulk_shared"),
        ("""SELECT etl.check_oracle_write_exclusivity(jsonb_populate_record(c, jsonb_build_object(
                    'id', 'bulk05__alias', 'target', format('%I.bulk05_alias', :'dst'),
                    'oracle_bulk_delete', false
                )))
            FROM etl.table_config c WHERE id='bulk05__simple';""", "ORA-20908"),
        (register + confirmation, "ORA-20908"),
        (register + legacy + "CALL etl.load('bulk05__alias');", "ORA-20908"),
        (register + legacy + "CALL etl.load('bulk05__simple');", "etl_bulk_peer"),
    ):
        error = pg("\\set VERBOSITY verbose\nBEGIN;\n" + alternate + action, failure=True)
        assert error_code in error, error
    assert rows("bulk05_simple") == [[1, "one"], [2, None]]
    print("different endpoints and competing writers rejected before DML", flush=True)


def synonym_writer():
    """Находим цепочку синонимов со стороны обычного потока и bulk."""
    schema = pg("SELECT :'ora';")
    oracle_admin(f"""
        CREATE SYNONYM {schema}.bulk05_next FOR {schema}.bulk05_simple;
        CREATE SYNONYM {schema}.bulk05_synonym FOR {schema}.bulk05_next;
    """)
    alternate = """
        SET LOCAL ROLE :"owner";
        CREATE FOREIGN TABLE :"dst".bulk05_syn(id int OPTIONS (key 'true'),label text)
            SERVER :"ws" OPTIONS (schema :'ora', table 'BULK05_SYNONYM');
    """
    register = """
        INSERT INTO etl.table_config(id,direction,source,target,profile,load_mode,write_mode,delete_check_mode)
        SELECT 'bulk05__synonym',direction,source,format('%I.bulk05_syn', :'dst')::regclass,
               profile,load_mode,write_mode,delete_check_mode FROM etl.table_config WHERE id='bulk05__simple';
    """
    confirmation = """SELECT etl.confirm_oracle_target(id,target, :'ws', :'ora','BULK05_SYNONYM')
                      FROM etl.table_config WHERE id='bulk05__synonym';"""
    legacy = """INSERT INTO etl.oracle_bindings(id,target,server_name,remote_schema,remote_table)
                SELECT id,target, :'ws', :'ora','BULK05_SYNONYM'
                FROM etl.table_config WHERE id='bulk05__synonym';"""
    try:
        for action, error_code in (
            ("""SELECT etl.check_oracle_write_exclusivity(jsonb_populate_record(c, jsonb_build_object(
                       'id', 'bulk05__synonym', 'target', format('%I.bulk05_syn', :'dst'),
                       'oracle_bulk_delete', false
                   )))
               FROM etl.table_config c WHERE id='bulk05__simple';""", "ORA-20908"),
            (register + confirmation, "ORA-20908"),
            (register + legacy + "CALL etl.load('bulk05__synonym');", "ORA-20908"),
            (register + legacy + "CALL etl.load('bulk05__simple');", "etl_bulk_peer"),
        ):
            error = pg("\\set VERBOSITY verbose\nBEGIN;\n" + alternate + action, failure=True)
            assert error_code in error, error
        assert rows("bulk05_simple") == [[1, "one"], [2, None]]
        print("synonym chain rejected both during registration and direct CALL", flush=True)
    finally:
        oracle_admin(f"DROP SYNONYM {schema}.bulk05_synonym;\nDROP SYNONYM {schema}.bulk05_next;")


def independent_writer_unavailable(writer):
    """Недоступность ранее доказанного соседа не срывает массовую замену."""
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
    """Доказанный независимый маршрут с PK работает после отзыва EXECUTE."""
    before, saved = rows("bulk05_simple"), state(SIMPLE)
    pg(f"""
        BEGIN;
        SELECT format('REVOKE EXECUTE ON FUNCTION %I.oracle_execute(name,text) FROM %I', n.nspname, :'owner')
        FROM pg_extension e JOIN pg_namespace n ON n.oid=e.extnamespace WHERE e.extname='oracle_fdw' \\gexec
        SET LOCAL ROLE :"owner";
        UPDATE etl.table_config SET oracle_bulk_delete=false WHERE id='{SIMPLE}';
        CALL etl.load('{SIMPLE}');
        ROLLBACK;
    """)
    assert rows("bulk05_simple") == before and state(SIMPLE) == saved
    print("known independent row-method writer works without oracle_execute", flush=True)
    # Без активного bulk прежний путь разрешён и для нового ID. Включение
    # старого bulk допуска требует доказательства для появившегося маршрута.
    error = pg(fr"""
        \set VERBOSITY verbose
        BEGIN;
        SELECT format('REVOKE EXECUTE ON FUNCTION %I.oracle_execute(name,text) FROM %I', n.nspname, :'owner')
        FROM pg_extension e JOIN pg_namespace n ON n.oid=e.extnamespace WHERE e.extname='oracle_fdw' \gexec
        SET LOCAL ROLE :"owner";
        UPDATE etl.table_config SET oracle_bulk_delete=false WHERE oracle_bulk_delete;
        CREATE FOREIGN TABLE :"dst".bulk05_new(id int OPTIONS (key 'true'),label text)
            SERVER :"ws" OPTIONS (schema :'ora', table 'BULK05_OTHER');
        INSERT INTO etl.table_config(id,direction,source,target,profile,load_mode,write_mode,delete_check_mode)
        SELECT 'bulk05__new',direction,source,format('%I.bulk05_new', :'dst')::regclass,
               profile,load_mode,write_mode,delete_check_mode FROM etl.table_config WHERE id='{SIMPLE}';
        SELECT etl.confirm_oracle_target(id,target, :'ws', :'ora','BULK05_OTHER')
        FROM etl.table_config WHERE id='bulk05__new';
        CALL etl.load('bulk05__new');
        SELECT 'ordinary without active bulk verified' FROM etl.run_log
        WHERE id='bulk05__new' AND status='ok' AND deleted=0 AND inserted=1;
        UPDATE etl.table_config SET oracle_bulk_delete=true WHERE id='{BAG}';
        SELECT etl.check_oracle_write_exclusivity(c) FROM etl.table_config c WHERE id='{BAG}';
    """, failure=True)
    assert "ordinary without active bulk verified" in error and "etl_bulk_peer" in error, error
    assert rows("bulk05_other") == []
    print("new independent row-method writer works without active bulk reservation", flush=True)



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
    args = parser.parse_args()
    prepare(args.xe, airflow=args.reconcile)
    with fixture() as writer:
        functional()
        rejects(writer)
        competing_routes()
        synonym_writer()
        independent_writer_unavailable(writer)
        row_method_without_execute()
        concurrent_writer()
        if args.reconcile:
            pg("""UPDATE :"app".bulk05_src SET id=9, label='after lost reply';""")
            print(execute("airflow", "python", "-", sql=Path(__file__).with_name(
                "oracle_bulk_reconcile.py").read_text(encoding="utf-8")))
            assert rows("bulk05_bag") == [[9, "after lost reply"]]
