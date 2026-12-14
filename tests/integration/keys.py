"""Р5.3. Проверки до DML на выделенном стенде Compose, запуск из docker/."""

import argparse
from concurrent.futures import ThreadPoolExecutor

from lab import full_probe, oracle, pg, prepare
from relations import session, wait_for_lock
from replace import target


def attempt(flow, setup=""):
    """Запускает общий вход от владельца без включения профиля, откатывает running и DDL."""
    return f"""
        BEGIN;
        SET LOCAL statement_timeout='30s';
        SET LOCAL ROLE :"owner";
        {setup}
        DO $$
        DECLARE
            v_config etl.table_config;
            v_columns text;
            v_state etl.table_state;
            v_run bigint;
        BEGIN
            SELECT * INTO STRICT v_config FROM etl.table_config WHERE id='{flow}';
            CALL etl.begin_load(v_config, clock_timestamp(), v_columns, v_state, v_run);
            PERFORM set_config('probe.columns', v_columns, true);
        END;
        $$;
        SELECT current_setting('probe.columns');
        ROLLBACK;
    """


def reject(flow, setup, reason):
    """Требует адресную ошибку валидации до выделения номера запуска."""
    sequence = "SELECT last_value,is_called FROM etl.run_log_run_id_seq;"
    before = pg(sequence)
    error = pg(attempt(flow, setup), failure=True)
    assert f"Поток {flow}:" in error and reason in error, error
    assert pg(sequence) == before, error


def check_projection():
    """Проверяет оба направления и точные имена в явном списке и пересечении."""
    invalid_keys = "непустой список key_cols из переносимых колонок"
    for prefix in ("in", "out"):
        flow = prefix + "_case"
        assert pg(attempt(flow)) == "label, region_id, id, changed_at"
        assert pg(attempt(prefix + "_full")) == "id, label, changed_at"
        assert pg(attempt(prefix + "_event")) == "label, changed_at"
        update = f"UPDATE etl.table_config SET {{}} WHERE id='{flow}';"
        for keys in ("NULL", "'{}'", "ARRAY['region_id',NULL]", "ARRAY['id','region_id','id']",
                     "ARRAY[['id','region_id']]", "ARRAY['region_id','ID']"):
            reject(flow, update.format("key_cols=" + keys), invalid_keys)
        reject(flow, update.format("load_cols=ARRAY['region_id','label']"), invalid_keys)
        for cols in ("'{}'", "ARRAY['id','id']", "ARRAY['region_id',NULL]", "ARRAY[['id']]"):
            reject(flow, update.format("load_cols=" + cols), "load_cols")

    same_name = """
        CREATE VIEW :"filt"."Same name" AS
            SELECT region_id AS "a,b", id AS "a""b", label AS "Order", changed_at AS src_only,
                   id AS load_id, changed_at AS loaded_at, label AS row_hash FROM :"src".case_src;
        CREATE TEMP TABLE "Same name" (
            "Order" text, "a""b" int, "a,b" int, dst_only int, load_id int, loaded_at timestamp,
            row_hash text, PRIMARY KEY ("a,b","a""b") INCLUDE ("Order")
        );
        UPDATE etl.table_config SET target='pg_temp."Same name"'::regclass,
            source=format('%I."Same name"', :'filt')::regclass,
            key_cols=ARRAY['a"b','a,b'], load_cols=NULL WHERE id='in_case_full';
    """
    flow = "in_case_full"
    assert pg(attempt(flow, same_name)) == '"Order", "a""b", "a,b"'
    explicit = """UPDATE etl.table_config SET load_cols=ARRAY['a,b','a"b'] WHERE id='in_case_full';"""
    assert pg(attempt(flow, same_name + explicit)) == '"a,b", "a""b"'
    for key in ("src_only", "dst_only", "load_id", "loaded_at", "row_hash"):
        reject(flow, same_name + f"""
            UPDATE etl.table_config SET key_cols=ARRAY['{key}'] WHERE id='in_case_full';
        """, invalid_keys)
    print("projection, quoted names and missing keys OK")


def check_constraints():
    """Одноимённая таблица в прикладной схеме имеет правильный UNIQUE."""
    setup = """
        CREATE TEMP TABLE keyed_dst (id int, region_id int, label text);
        UPDATE etl.table_config SET target='pg_temp.keyed_dst'::regclass, load_cols=NULL
            WHERE id='in_case_full';
    """
    constraint = "ALTER TABLE pg_temp.keyed_dst ADD UNIQUE (id,region_id) INCLUDE (label);"
    assert pg(attempt("in_case_full", setup + constraint)) == "id, region_id, label"
    deferred = "ALTER TABLE pg_temp.keyed_dst ADD UNIQUE (region_id,id) DEFERRABLE;"
    for ddl in (
        "",
        "ALTER TABLE pg_temp.keyed_dst ADD PRIMARY KEY (id);",
        "ALTER TABLE pg_temp.keyed_dst ADD UNIQUE (id,label);",
        "ALTER TABLE pg_temp.keyed_dst ADD UNIQUE (id,region_id,label);",
        "ALTER TABLE pg_temp.keyed_dst ADD UNIQUE (id) INCLUDE (region_id);",
        "CREATE UNIQUE INDEX ON pg_temp.keyed_dst (id,region_id);",
        "CREATE UNIQUE INDEX ON pg_temp.keyed_dst (region_id,id) WHERE id>0;",
        "CREATE UNIQUE INDEX ON pg_temp.keyed_dst (region_id,(id+1));",
        deferred,
        constraint + deferred,
    ):
        reject("in_case_full", setup + ddl, "пригодный для ON CONFLICT")
    print("exact immediate PK/UNIQUE and INCLUDE OK")


def check_options():
    """Сверяет положительные варианты также с реальным DELETE/INSERT через oracle_fdw."""
    before = target("out")
    if not before:
        oracle("insert into catalog_dst values (90,'old');\ncommit;")
    try:
        saved = target("out")
        assert saved
        check_option_values(saved)
    finally:
        if not before:
            oracle("delete from catalog_dst where id=90 and label='old';\ncommit;")
    assert target("out") == before
    print("oracle_fdw effective key options OK")


def check_option_values(saved):
    """В каждой транзакции меняет опцию только одной таблицы."""
    for value in ("TrUe", "YeS", "ON", "false", "No", "oFf", None):
        action = f"SET key '{value}'" if value else "DROP key"
        for flow, table in (("out", "catalog_dst"), ("out_full", "state_dst")):
            setup = f'ALTER FOREIGN TABLE :"dst".{table} ALTER id OPTIONS ({action});'
            if value in ("TrUe", "YeS", "ON"):
                if flow == "out":
                    rows = full_probe(flow, "State-replace", "pg2oracle", (2, 0, len(saved), 0), setup=f"""
                        SET LOCAL ROLE :"owner"; {setup}
                    """, readback="""
                        SET LOCAL ROLE :"owner";
                        SELECT id,label FROM :"dst".catalog_dst ORDER BY id;
                    """)
                    assert rows == "21|pine\n22|", rows
                    assert target("out") == saved
                else:
                    assert pg(attempt(flow, setup)) == "id, label, changed_at"
            else:
                reject(flow, setup, "не задан key=")


def check_wait():
    """Удаляет ограничение до снятия блокировки и требует повторной валидации."""
    oid = pg("""
        SET ROLE :"owner";
        CREATE TABLE etl.wait_key(id int PRIMARY KEY, label text);
        SELECT 'etl.wait_key'::regclass::oid;
    """)
    try:
        sql = attempt("in_full", """
            UPDATE etl.table_config SET target='etl.wait_key'::regclass WHERE id='in_full';
        """)
        with ThreadPoolExecutor() as pool, session() as holder:
            holder(f"DO $$BEGIN PERFORM pg_advisory_xact_lock(4543564,{oid}); END$$;")
            result = pool.submit(pg, sql, failure=True)
            wait_for_lock(f"classid=4543564 AND objid={oid}")
            holder("ALTER TABLE etl.wait_key DROP CONSTRAINT wait_key_pkey; COMMIT;")
            error = result.result()
            assert "Поток in_full:" in error and "пригодный для ON CONFLICT" in error, error
    finally:
        pg('SET ROLE :"owner"; DROP TABLE etl.wait_key;')
    print("key rechecked after waiting OK")


def check_access():
    """Проверяет эффективные права runner и отсутствие EXECUTE для PUBLIC."""
    assert pg("""
        SELECT proname FROM pg_proc p WHERE pronamespace='etl'::regnamespace AND (
            (proname NOT IN ('load','log_load_error') AND has_function_privilege(:'runner',oid,'EXECUTE'))
            OR EXISTS (SELECT FROM aclexplode(coalesce(p.proacl,acldefault('f',p.proowner)))
                       WHERE grantee=0 AND privilege_type='EXECUTE'));
    """) == ""
    error = pg('SET ROLE :"runner"; SELECT etl.load_columns(NULL);', failure=True)
    assert "permission denied for function load_columns" in error, error
    print("internal routines private OK")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--xe", action="store_true")
    prepare(parser.parse_args().xe)
    check_access()
    check_projection()
    check_constraints()
    check_options()
    check_wait()
