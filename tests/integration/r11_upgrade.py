"""Р11.12. Проверка обновления выделенных проектных томов Р10 без планировщика."""

import argparse
from collections import Counter
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess

from lab import execute, initialize, pg


BASE = "4be3acd45e77e6de9c4df9c3c70157c29de66daa"
ROOT = Path(__file__).resolve().parents[2]
DATABASES = ("dwh", "analytics")
FILES = ("01_schema.sql", "02_load_oracle2pg.sql", "03_load_pg2oracle.sql", "04_retention.sql")


def _verify_mounts(setup, old):
    """Проверяет монтирование именно старых файлов из Git либо текущей рабочей копии."""
    files = {
        "postgres": {f"/etl/{name}": f"etl/sql/{name}" for name in FILES},
        "oracle": {},
    }
    if not old:
        for migration in (ROOT / "etl/sql/migrations").glob("*.sql"):
            files["postgres"][f"/etl/migrations/{migration.name}"] = str(migration.relative_to(ROOT))
    for service, remote, names in (
        ("oracle", setup, ("01_r10.sh", "r10.sql.in") if old
         else ("01_lab.sh", "lab.sql.in", "projects.sql.in")),
        ("postgres", "/docker-entrypoint-initdb.d", ("01_r10.sh", "cluster.psql", "database.psql")
         if old else ("01_lab.sh", "sql/cluster.psql", "sql/database.psql", "sql/lab.sql")),
    ):
        local = f"docker/r10/{service}" if old else f"docker/{service}/init"
        for name in names:
            files[service][f"{remote}/{name}"] = f"{local}/{name}"
    for service, mapping in files.items():
        actual = execute(service, "sha256sum", *mapping)
        for line in actual.splitlines():
            digest, name = line.split()
            local = mapping.pop(name)
            data = (subprocess.check_output(["git", "show", f"{BASE}:{local}"], cwd=ROOT)
                    if old else (ROOT / local).read_bytes())
            assert sha256(data).hexdigest() == digest, name
        assert not mapping


def _oracle(sql):
    return execute("oracle", "sqlplus", "-s", "-L", "/", "as", "sysdba", sql="""
        whenever sqlerror exit failure rollback
        whenever oserror exit failure rollback
        set pagesize 0 feedback off linesize 4000 trimout on
        alter session set container = XEPDB1;
    """ + sql + "\nexit success\n")


def _seed():
    for db in DATABASES:
        assert pg("""
            SELECT project_mode FROM etl.oracle_policy;
            SELECT (SELECT count(*) FROM etl.table_config), (SELECT count(*) FROM etl.table_state),
                   (SELECT count(*) FROM etl.row_state), (SELECT count(*) FROM etl.run_log);
            SELECT last_value, is_called FROM etl.run_log_run_id_seq;
        """, database=db) == "t\n0|0|0|0\n1|f"
    pg("""
        CREATE ROLE upgrade_reader NOLOGIN;
        SET ROLE app_owner;
        CREATE TABLE billing.history (
            id int, label text, updated_at timestamp,
            load_id bigint NOT NULL, loaded_at timestamptz NOT NULL, row_hash text NOT NULL
        );
        GRANT INSERT, MAINTAIN ON billing.history TO etl_owner;
        RESET ROLE;
        SET ROLE r10_crm_admin;
        SET ROLE etl_owner;
        INSERT INTO etl.table_config
            (id, direction, source, target, profile, load_mode, write_mode, delete_check_mode,
             key_cols, watermark_col, safety_lag, row_hash)
        VALUES
            ('crm__clients', 'oracle2pg', 'oracle_crm.clients', 'crm.clients', 'State-incremental',
             'incremental', 'upsert', 'none', '{id}', 'updated_at', '9 minutes', false),
            ('billing__history', 'oracle2pg', 'oracle_billing.clients', 'billing.history',
             'History-diff', 'full', 'diff_append', 'by_hash', NULL, NULL, NULL, true),
            ('crm__export_results', 'pg2oracle', 'crm.results', 'oracle_crm.results', 'State-full',
             'full', 'upsert', 'none', '{id}', NULL, NULL, false),
            ('billing__export_balances', 'pg2oracle', 'billing.balances', 'oracle_billing.balances',
             'State-full', 'full', 'upsert', 'none', '{id}', NULL, NULL, false);
        SELECT etl.confirm_oracle_target('crm__export_results','oracle_crm.results'::regclass,
                                       'crm_write','R10_CRM','RESULTS');
        SELECT etl.confirm_oracle_target('billing__export_balances','oracle_billing.balances'::regclass,
                                       'billing_write','R10_BILLING','BALANCES');
        SET ROLE r10_crm;
        CALL etl.load('crm__clients');
        CALL etl.load('crm__export_results');
        SET ROLE r10_billing;
        CALL etl.load('billing__history');
        CALL etl.load('billing__history');
        CALL etl.load('billing__export_balances');
        CALL etl.log_load_error('billing__history', clock_timestamp(), 'error', 'upgrade test');
    """)
    pg("""
        SET ROLE etl_owner;
        INSERT INTO etl.table_config
            (id, source, target, profile, load_mode, write_mode, delete_check_mode, key_cols, watermark_col)
        VALUES ('billing__payments','oracle_billing.payments','billing.payments','State-incremental',
                'incremental','upsert','none','{payment_id}','updated_at');
        SET ROLE r10_analytics;
        CALL etl.load('billing__payments');
    """, database="analytics")
    for db in DATABASES:
        # Нештатные выдачи должны сохраниться наряду со штатными правами.
        checks = pg("""
            GRANT USAGE ON SCHEMA etl TO upgrade_reader;
            GRANT SELECT (id, status) ON etl.run_log TO upgrade_reader;
            GRANT SELECT ON etl.table_state, etl.run_log_run_id_seq TO upgrade_reader;
            SELECT count(*), count(last_watermark), count(last_load_id) FROM etl.table_state;
            SELECT count(*) FROM etl.row_state;
            SELECT count(*) FROM etl.oracle_bindings;
            SELECT count(*) FILTER (WHERE status='ok'), count(*) FILTER (WHERE status='error'),
                   sum(inserted), sum(new_versions) FROM etl.run_log;
        """, database=db)
        assert checks == ("4|1|1\n2\n2\n5|1|8|2" if db == "dwh" else "1|1|0\n0\n0\n1|0|2|0"), checks


# Группируем по видам объектов, чтобы локализовать расхождения. Текст изменяемых
# функций и view не сравниваем. Параметры mappings остаются внутри PostgreSQL.
VERSION_OBJECTS = """SELECT oid FROM pg_class WHERE relnamespace='etl'::regnamespace
    AND relname IN ('core_version', 'core_version_pkey', 'schema_migrations', 'schema_migrations_pkey')"""
MONITORING_OBJECTS = """SELECT oid FROM pg_class WHERE relnamespace='etl'::regnamespace
    AND relname IN ('load_activity', 'load_activity_pkey', 'active_loads', 'load_progress', 'load_step_history')"""
CATALOG = f"""
    SELECT 'cluster', system_identifier FROM pg_control_system();
    SELECT 'db', oid, datname, datdba, datacl, shobj_description(oid, 'pg_database')
    FROM pg_database WHERE datname IN ('dwh','analytics','airflow');
    SELECT 'membership', roleid, member, grantor, admin_option, inherit_option, set_option FROM pg_auth_members;
    SELECT 'schema', oid, nspname, nspowner, nspacl FROM pg_namespace
    WHERE nspname !~ '^pg_' AND nspname <> 'information_schema';
    SELECT CASE WHEN oid IN ({VERSION_OBJECTS}) THEN 'version_relation'
                WHEN oid IN ({MONITORING_OBJECTS}) THEN 'monitoring_relation' ELSE 'relation' END,
           oid, relname, relnamespace, relkind, relowner, relacl
    FROM pg_class WHERE relnamespace IN (SELECT oid FROM pg_namespace
        WHERE nspname !~ '^pg_' AND nspname <> 'information_schema');
    SELECT CASE WHEN attrelid IN ({VERSION_OBJECTS}) THEN 'version_column'
                WHEN attrelid IN ({MONITORING_OBJECTS}) THEN 'monitoring_column'
                WHEN attrelid='etl.run_log'::regclass AND attname='steps' THEN 'steps_column'
                WHEN attrelid='etl.oracle_bindings'::regclass AND attname IN ('view_source','view_schema','view_name')
                     THEN 'view_binding_column'
                WHEN attrelid='etl.table_config'::regclass AND attname LIKE 'delete_check_%'
                     AND attname<>'delete_check_mode' THEN 'check_column' ELSE 'column' END,
           attrelid, attnum, attname, atttypid, atttypmod, attnotnull, attidentity,
           attacl, attfdwoptions, pg_get_expr(adbin,adrelid)
    FROM pg_attribute LEFT JOIN pg_attrdef ON (adrelid,adnum)=(attrelid,attnum)
    WHERE attnum>0 AND attrelid IN (SELECT oid FROM pg_class WHERE relnamespace IN (
        SELECT oid FROM pg_namespace WHERE nspname !~ '^pg_' AND nspname <> 'information_schema'));
    SELECT CASE WHEN conrelid='etl.oracle_policy'::regclass AND conname='distinct_fdw_servers'
                THEN 'distinct_fdw_servers' WHEN conrelid IN ({VERSION_OBJECTS}) THEN 'version_constraint'
                WHEN conrelid IN ({MONITORING_OBJECTS}) THEN 'monitoring_constraint'
                ELSE 'constraint' END,
           oid, conrelid, conname, pg_get_constraintdef(oid)
    FROM pg_constraint WHERE connamespace='etl'::regnamespace;
    SELECT CASE WHEN proname IN ('sample_loads', 'load_step_codes', 'load_step')
                     OR (prokind='p' AND proargtypes[0]='jsonb'::regtype) THEN 'monitoring_routine'
                WHEN proname IN ('lock_local_view', 'validate_local_view')
                     THEN 'view_routine'
                WHEN proname IN ('validate_delete_check', 'stage_delete_candidates', 'oracle_key_batches',
                                 'check_oracle_key_plan',
                                 'stage_checked_delta', 'delete_missing') THEN 'check_routine' ELSE 'routine' END,
           oid, proname, prokind, proowner, proacl, prosecdef, proconfig,
           pg_get_function_arguments(oid), pg_get_function_result(oid)
    FROM pg_proc WHERE pronamespace='etl'::regnamespace;
    SELECT 'server', oid, srvname, srvowner, srvacl, srvoptions FROM pg_foreign_server;
    SELECT 'mapping', oid, umuser, umserver, md5(umoptions::text) FROM pg_user_mapping;
    SELECT 'foreign', ftserver, ftrelid, ftoptions FROM pg_foreign_table;
    SELECT 'sequence', * FROM pg_sequence WHERE seqrelid='etl.run_log_run_id_seq'::regclass;
    SELECT 'number', last_value, is_called FROM etl.run_log_run_id_seq;
    SELECT 'policy', xmin, * FROM etl.oracle_policy;
    SELECT 'binding', xmin, id, target, server_name, remote_schema, remote_table FROM etl.oracle_bindings;
    SELECT 'config', xmin, to_jsonb(c) - ARRAY['delete_check_col','delete_check_interval','delete_check_period_mode']
    FROM etl.table_config c;
    SELECT 'state', xmin, * FROM etl.table_state;
    SELECT 'rows', xmin, * FROM etl.row_state;
    SELECT 'log', xmin, to_jsonb(l) - 'steps' FROM etl.run_log l;
"""
PROJECT_DATA = {
    "dwh": ("crm.clients", "crm.results", "billing.clients", "billing.balances", "billing.history",
            "oracle_crm.clients", "oracle_billing.clients", "oracle_crm.results", "oracle_billing.balances"),
    "analytics": ("billing.payments", "oracle_billing.payments"),
}


def _snapshot(stage, *, versioned=True):
    records = {}
    for db in DATABASES:
        sql = CATALOG + "SET ROLE etl_owner;\n"
        if versioned:
            sql += """
                SELECT 'version', xmin, * FROM etl.core_version;
                SELECT 'migration', xmin, * FROM etl.schema_migrations;
                SELECT 'steps', run_id, steps FROM etl.run_log WHERE steps IS NOT NULL;
                SELECT 'check_config', id, delete_check_col, delete_check_interval, delete_check_period_mode
                FROM etl.table_config;
            """
        for table in PROJECT_DATA[db]:
            role = "etl_owner" if table.startswith("oracle_") else "app_owner"
            sql += f"SET ROLE {role}; SELECT '{table}', * FROM {table};\n"
        for line in pg(sql, database=db).splitlines():
            key, value = line.split("|", 1)
            records.setdefault(f"{db}.{key}", []).append(sha256(value.encode()).hexdigest())
    oracle = _oracle("""
        select 'identity|'||dbid from v$database;
        select 'object|'||owner||'.'||object_name||':'||object_id from dba_objects
        where owner in ('R10_CRM','R10_BILLING') and object_type='TABLE';
        select 'grant|'||owner||'.'||table_name||':'||grantee||':'||privilege from dba_tab_privs
        where owner in ('R10_CRM','R10_BILLING');
    """)
    for line in oracle.splitlines():
        key, value = line.split("|", 1)
        records.setdefault(f"oracle.{key}", []).append(sha256(value.encode()).hexdigest())
    for name, values in records.items():
        values.sort()
    digest = sha256(json.dumps(records, sort_keys=True).encode()).hexdigest()
    print(stage, digest)
    return records


def _compare(before, after, *, expanded=False):
    # Полный init стенда добавляет тестовые объекты и третью пару серверов в dwh.
    # Новые строки разрешены лишь в соответствующих категориях.
    additions = {"oracle.object", "oracle.grant", *(f"dwh.{name}" for name in (
        "schema", "relation", "column", "server", "mapping", "foreign", "binding", "config", "check_config"
    ))}
    differences = []
    for key in before.keys() | after.keys():
        if expanded and key == "dwh.policy":
            continue
        old, new = Counter(before.get(key, [])), Counter(after.get(key, []))
        if old - new or (new - old and not (expanded and key in additions)):
            differences.append(key)
    assert not differences, sorted(differences)


def _upgrade(before, setup):
    _compare(before, _snapshot("remounted", versioned=False))
    for db in DATABASES:
        # Сначала обновляем только ядро с исходными параметрами обеих БД.
        policy = pg("""
            SELECT to_json(read_servers), to_json(write_servers), to_json(filter_schemas)
            FROM etl.oracle_policy;
        """, database=db)
        args = []
        for name, value in zip(("read_servers", "write_servers", "filter_schemas"), policy.split("|"), strict=True):
            args.extend(["-v", f"{name}={value}"])
        for file in FILES:
            args.extend(["-f", "/etl/" + file])
        execute("postgres", "psql", "-Xq", "-1", "-v", "ON_ERROR_STOP=1", "-U", "postgres", "-d", db, *args)
    # Учитываем новые таблицы версий, процедуры и поля, сохраняя проверку всех старых значений.
    upgraded = _snapshot("SQL")
    for db in DATABASES:
        old_check = before.pop(f"{db}.distinct_fdw_servers")
        assert len(old_check) == 1
        assert pg("""
            SELECT release_version, schema_revision, role_mode, owner_role, runner_role FROM etl.core_version;
            SELECT revision, release_version, length(checksum) FROM etl.schema_migrations ORDER BY revision;
            SELECT count(*) FROM etl.table_config WHERE delete_check_col IS NOT NULL
                OR delete_check_interval IS NOT NULL OR delete_check_period_mode <> 'rolling';
            SELECT count(steps), (SELECT count(*) FROM etl.load_step_history),
                   (SELECT count(*) FROM etl.load_activity) FROM etl.run_log;
        """, database=db) == ("0.7.0|5|split|etl_owner|etl_runner\n1|0.7.0|64\n2|0.7.0|64\n"
                              "3|0.7.0|64\n4|0.7.0|64\n5|0.7.0|64\n0\n0|0|0")
        for name, count in (("version_relation", 4), ("version_column", 14), ("version_constraint", 8),
                            ("version", 1), ("migration", 5), ("view_binding_column", 3), ("check_column", 3), ("check_routine", 6),
                            ("monitoring_relation", 5), ("monitoring_column", 27), ("steps_column", 1),
                            ("monitoring_constraint", 1), ("monitoring_routine", 16), ("view_routine", 2),
                            ("check_config", len(before[f"{db}.config"]))):
            key = f"{db}.{name}"
            assert key not in before and len(upgraded[key]) == count, key
            before[key] = upgraded[key]
    _compare(before, upgraded)
    initialize(setup)
    expanded = _snapshot("lab")
    _compare(before, expanded, expanded=True)
    assert pg("""
        SELECT project_mode, read_servers, write_servers, filter_schemas FROM etl.oracle_policy;
        SELECT count(*) FROM etl.table_config;
        SELECT count(*) FROM etl.oracle_bindings;
    """) == ("t|{crm_read,billing_read,demo_read}|{crm_write,billing_write,demo_write}|"
             "{filter_crm,filter_billing,oracle_filt}\n28\n12")
    for n in (1, 2):
        initialize(setup)
        _compare(expanded, _snapshot(f"repeat {n}"))

    failure = pg("""
        BEGIN;
        ALTER FOREIGN TABLE oracle_crm.results OPTIONS (SET table 'OTHER');
        SET ROLE r10_crm;
        CALL etl.load('crm__export_results');
    """, failure=True)
    assert "не подтверждено" in failure, failure
    _compare(expanded, _snapshot("rejected"))
    result = pg("""
        UPDATE crm.results SET label='maple' WHERE id=31;
        SET ROLE r10_crm;
        CALL etl.load('crm__export_results');
        RESET ROLE;
        SELECT run_id, status, updated, jsonb_array_length(steps)>0 FROM etl.run_log WHERE run_id>6;
    """)
    assert result == "7|ok|1|t", result
    assert _oracle("select label from r10_crm.results where id=31;") == "maple"
    assert pg("""
        SET ROLE r10_analytics;
        CALL etl.load('billing__payments');
        RESET ROLE;
        SELECT run_id, status, inserted, updated, jsonb_array_length(steps)>0 FROM etl.run_log WHERE run_id>1;
    """, database="analytics") == "2|ok|0|0|t"
    print("After upgrade: dwh 7 ok updated 1, analytics 2 ok unchanged")


def main():
    """Заполняет чистый Р10 либо проверяет обновление тех же томов по сохранённому снимку."""
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--seed", type=Path)
    group.add_argument("--upgrade", type=Path)
    parser.add_argument("--xe", action="store_true")
    args = parser.parse_args()
    if not os.environ.get("COMPOSE_PROJECT_NAME", "").startswith("orar11upgrade"):
        raise SystemExit("Запускайте только на отдельном проекте orar11upgrade…")
    setup = "/container-entrypoint-initdb.d" if args.xe else "/opt/oracle/scripts/setup"
    _verify_mounts(setup, bool(args.seed))
    assert pg("SHOW server_version_num;") == "170005"
    version = _oracle("select version_full from product_component_version where product like 'Oracle Database%';")
    assert version.startswith("21." if args.xe else "19."), version
    print("Oracle", version, pg("SELECT public.oracle_diag();"))
    if args.seed:
        with args.seed.open("x", encoding="utf-8") as output:
            _seed()
            json.dump(_snapshot("R10", versioned=False), output, sort_keys=True)
    else:
        _upgrade(json.loads(args.upgrade.read_text(encoding="utf-8")), setup)


if __name__ == "__main__":
    main()
