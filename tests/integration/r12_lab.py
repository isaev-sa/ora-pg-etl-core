"""Р12.7а. Подготовка чистых БД или заполненной dwh 0.3.0 без работающего scheduler."""

import argparse
from contextlib import closing, contextmanager
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
from unittest.mock import patch

import psycopg2

from lab import execute, oracle, pg, verify_mounts
from r12_snapshot import compare, snapshot


# git show v0.3.0:etl/sql/install.sql, без подстановки тестовых параметров.
RELEASE_030 = "f0e0af225758da6ab3150065122791c8e1c7a07c3164de2b96093d92c94472c8"
DWH = {
    "read_servers": ["crm_read", "billing_read"],
    "write_servers": ["crm_write", "billing_write"],
    "filter_schemas": ["filter_crm", "filter_billing"],
}


def compose(*args):
    """Возвращает вывод Compose текущей копии, при ошибке или таймауте прерывает тест."""
    return subprocess.check_output(["docker", "compose", *args], text=True, timeout=90).strip()


@contextmanager
def login(user, db="dwh"):
    """Подключается по TCP к локальному порту тестового проекта и сверяет БД и логин."""
    port = int(os.environ["PG_PORT"])
    assert compose("port", "postgres", "5432") == f"127.0.0.1:{port}"
    # Не подхватываем PGSERVICE и PGHOSTADDR из окружения. Все пароли тестовые.
    key = "ADMIN_PASS" if user.endswith("_admin") else "RUN_PASS"
    password = execute("postgres", "printenv", "SINGLE_PASS" if user == "airflow_fdw" else key)
    environment = {key: val for key, val in os.environ.items() if not key.startswith("PG")}
    with patch.dict(os.environ, environment, clear=True):
        conn = psycopg2.connect(host="127.0.0.1", port=port, dbname=db, user=user,
                                password=password, connect_timeout=10)
    with closing(conn), conn.cursor() as cursor:
        conn.autocommit = True
        cursor.execute("""
            SELECT system_identifier::text, current_database(), session_user, current_user,
                   r.rolsuper, r.rolcreaterole, r.rolcreatedb
            FROM pg_catalog.pg_control_system() CROSS JOIN pg_catalog.pg_roles r
            WHERE r.rolname=current_user
        """)
        cluster = pg("SELECT system_identifier FROM pg_catalog.pg_control_system();")
        assert cursor.fetchall() == [(cluster, db, user, user, False, False, False)]
        yield cursor


def check_environment(xe, mode):
    """Отказывается от чужого проекта, неверных монтирований, версий и работающего scheduler."""
    project = os.environ.get("COMPOSE_PROJECT_NAME", "")
    if not project.startswith("r12") or mode not in ("split", "single", "upgrade"):
        raise SystemExit("Нужен отдельный проект r12… с docker/r12.yml и R12_MODE")
    assert not compose("ps", "-q", "airflow")
    setup = "/container-entrypoint-initdb.d" if xe else "/opt/oracle/scripts/setup"
    verify_mounts(setup, airflow=False)
    assert execute("postgres", "printenv", "R12_MODE") == mode
    assert pg("SHOW server_version_num;") == "170005"
    version = oracle("select version_full from product_component_version where product like 'Oracle Database%';")
    assert version.startswith("21." if xe else "19."), version
    print(project, mode, "Oracle", version, pg("SELECT public.oracle_diag();"))
    versions = compose("run", "--rm", "--no-deps", "-T", "--entrypoint", "python", "airflow", "-c",
                       "from importlib.metadata import version; import platform; "
                       "print(version('apache-airflow'), platform.python_version(), version('pglast'))")
    assert versions == "2.9.3 3.12.4 7.25", versions
    print("Airflow, Python, pglast", versions)


def _check_prerequisites(mode):
    # Схемы ещё нет в dwh. В analytics она уже принадлежит владельцу,
    # но ни логин администратора, ни сам владелец не могут её создать.
    assert pg("SELECT to_regnamespace('etl') IS NULL;") == "t"
    assert pg("""
        SELECT nspowner::regrole, to_regclass('etl.table_config') IS NULL
        FROM pg_namespace WHERE nspname='etl';
    """, database="analytics") == "etl_owner|t"
    users = [("r10_analytics_admin", "analytics")]
    if mode != "split":
        users.append(("airflow_fdw", "dwh"))
    if mode != "single":
        users.append(("r10_crm_admin", "dwh"))
    for user, db in users:
        with login(user, db) as cur:
            if user != "airflow_fdw":
                cur.execute("SELECT has_database_privilege(current_database(), 'CREATE')")
                assert cur.fetchone() == (False,)
                cur.execute("SET ROLE etl_owner")
            cur.execute("SELECT rolname, rolsuper, rolcreaterole FROM pg_roles WHERE rolname=current_user")
            owner = "airflow_fdw" if user == "airflow_fdw" else "etl_owner"
            assert cur.fetchone() == (owner, False, False)
            cur.execute("""
                SELECT has_database_privilege(current_database(), 'CREATE'),
                       has_database_privilege(current_database(), 'TEMPORARY'),
                       has_database_privilege('airflow','CONNECT'),
                       (SELECT count(*) FROM pg_user_mappings WHERE usename=current_user)
            """)
            grants = cur.fetchone()
            assert grants == (db == "dwh", True, False, 4 if db == "dwh" else 1), grants
            if db == "dwh":
                cur.execute("""
                    SELECT (SELECT count(*) FROM oracle_crm.clients),
                           (SELECT count(*) FROM oracle_billing.clients),
                           (SELECT count(*) FROM oracle_crm.results),
                           (SELECT count(*) FROM oracle_billing.balances)
                """)
                assert cur.fetchone() == (2, 2, 0, 0)
            else:
                cur.execute("SELECT count(*) FROM oracle_billing.payments")
                assert cur.fetchone() == (2,)
            print(db, user, "роль", owner, "CREATE, TEMP, доступ к airflow, mappings", grants)


def _seed(script):
    assert sha256(script).hexdigest() == RELEASE_030, "Нужен оригинальный install.sql из v0.3.0"
    sql = script.decode("utf-8")
    for key, value in DWH.items():
        sql = sql.replace(f"v_{key} jsonb := NULL;", f"v_{key} jsonb := '{json.dumps(value)}';", 1)
    with login("r10_crm_admin") as cur:
        cur.execute("SET ROLE etl_owner")
        cur.execute(sql)
        cur.execute("SELECT release_version, schema_revision FROM etl.core_version")
        assert cur.fetchall() == [("0.3.0", 2)]
    pg("""
        BEGIN;
        CREATE ROLE upgrade_reader NOLOGIN;
        SET LOCAL ROLE app_owner;
        CREATE TABLE billing.history (
            id int, label text, updated_at timestamp,
            load_id bigint NOT NULL, loaded_at timestamptz NOT NULL, row_hash text NOT NULL
        );
        CREATE TABLE billing.generation (
            id int, label text, updated_at timestamp, load_id bigint NOT NULL, loaded_at timestamptz NOT NULL
        );
        GRANT INSERT, MAINTAIN ON billing.history, billing.generation TO etl_owner, airflow_fdw;
        SET LOCAL ROLE etl_owner;
        CREATE SCHEMA unrelated;
        CREATE TABLE unrelated.sample (id int GENERATED ALWAYS AS IDENTITY PRIMARY KEY, label text);
        INSERT INTO unrelated.sample (label) VALUES ('side');
        CREATE FUNCTION unrelated.label() RETURNS text LANGUAGE sql AS 'SELECT ''side''';
        GRANT USAGE ON SCHEMA unrelated TO upgrade_reader;
        GRANT SELECT ON unrelated.sample TO upgrade_reader;
        GRANT USAGE ON SCHEMA etl TO upgrade_reader, r10_crm_admin, r10_billing_admin, "R10 odd@:#? admin";
        GRANT SELECT (id, status) ON etl.run_log TO upgrade_reader;
        GRANT SELECT ON etl.table_state, etl.run_log_run_id_seq TO upgrade_reader;
        GRANT EXECUTE ON FUNCTION etl.oracle_key(text[]) TO upgrade_reader;
        INSERT INTO etl.table_config
            (id, direction, source, target, profile, load_mode, write_mode, delete_check_mode,
             key_cols, watermark_col, safety_lag, row_hash)
        VALUES
            ('crm__clients', 'oracle2pg', 'oracle_crm.clients', 'crm.clients', 'State-incremental',
             'incremental', 'upsert', 'none', '{id}', 'updated_at', '5 minutes', false),
            ('billing__history', 'oracle2pg', 'oracle_billing.clients', 'billing.history',
             'History-diff', 'full', 'diff_append', 'by_hash', NULL, NULL, NULL, true),
            ('billing__generation', 'oracle2pg', 'oracle_billing.clients', 'billing.generation',
             'History-generation', 'full', 'generation', 'generation', NULL, NULL, NULL, false),
            ('crm__export_results', 'pg2oracle', 'crm.results', 'oracle_crm.results', 'State-full',
             'full', 'upsert', 'none', '{id}', NULL, NULL, false),
            ('billing__export_balances', 'pg2oracle', 'billing.balances', 'oracle_billing.balances',
             'State-full', 'full', 'upsert', 'none', '{id}', NULL, NULL, false);
        SELECT etl.confirm_oracle_target('crm__export_results','oracle_crm.results'::regclass,
                                       'crm_write','R10_CRM','RESULTS');
        SELECT etl.confirm_oracle_target('billing__export_balances','oracle_billing.balances'::regclass,
                                       'billing_write','R10_BILLING','BALANCES');
        COMMIT;
    """)
    with login("r10_crm") as cur:
        cur.execute("CALL etl.load('crm__clients')")
        cur.execute("CALL etl.load('crm__export_results')")
    with login("r10_billing") as cur:
        cur.execute("CALL etl.load('billing__history')")
        cur.execute("CALL etl.load('billing__history')")
        cur.execute("CALL etl.load('billing__generation')")
        cur.execute("CALL etl.load('billing__export_balances')")
        cur.execute("CALL etl.log_load_error('billing__history',clock_timestamp(),'error','upgrade test')")
    counts = pg("""
        SELECT count(*), count(last_watermark), count(last_load_id) FROM etl.table_state;
        SELECT count(*) FROM etl.row_state;
        SELECT count(*) FROM etl.oracle_bindings;
        SELECT count(*) FILTER (WHERE status='ok'), count(*) FILTER (WHERE status='error'),
               sum(inserted), sum(new_versions) FROM etl.run_log;
        SELECT last_value, is_called FROM etl.run_log_run_id_seq;
    """)
    assert counts == "5|1|2\n2\n2\n6|1|10|2\n7|t", counts
    print("0.3.0, ревизия 2, потоки и счётчики", counts.splitlines())
    print(pg("SELECT run_id,id,status,inserted,updated,deleted,new_versions FROM etl.run_log ORDER BY run_id;"))


def backup(path):
    """Сохраняет отдельную копию dwh и проверяет читаемость архива перед передачей объектов."""
    with path.open("xb") as output:
        subprocess.run(["docker", "compose", "exec", "-T", "postgres", "pg_dump", "-Fc",
                        "-U", "postgres", "dwh"], stdout=output, check=True, timeout=120)
    with path.open("rb") as source:
        entries = subprocess.check_output(["docker", "compose", "exec", "-T", "postgres",
                                           "pg_restore", "--list"], stdin=source, timeout=60)
    for table in (b"table_config", b"run_log", b"schema_migrations"):
        assert b"TABLE DATA etl " + table in entries
    print("pg_dump", path.name, sha256(path.read_bytes()).hexdigest())


def main():
    """Проверяет чистую подготовку дважды, в режиме upgrade наполняет 0.3.0 и сохраняет снимок."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--xe", action="store_true")
    parser.add_argument("--report", type=Path, required=True, help="новый каталог под test-results")
    parser.add_argument("--seed", type=Path, help="install.sql из v0.3.0 для режима upgrade")
    args = parser.parse_args()
    mode = os.environ.get("R12_MODE")
    if (mode == "upgrade") != bool(args.seed):
        parser.error("--seed обязателен только для R12_MODE=upgrade")
    check_environment(args.xe, mode)
    args.report.mkdir(parents=True, mode=0o700)
    _check_prerequisites(mode)
    prepared = snapshot("до установки", installed=False)
    execute("postgres", "bash", "/docker-entrypoint-initdb.d/01_lab.sh")
    _check_prerequisites(mode)
    compare(prepared, snapshot("повтор подготовки", installed=False))
    if args.seed:
        _seed(args.seed.read_bytes())
        prepared = snapshot("0.3.0")
        backup(args.report / "dwh.dump")
        execute("postgres", "bash", "/docker-entrypoint-initdb.d/01_lab.sh")
        compare(prepared, snapshot("после pg_dump и повтора подготовки"))
    (args.report / "snapshot.json").write_text(json.dumps(prepared, sort_keys=True, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
