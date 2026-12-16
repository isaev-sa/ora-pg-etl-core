"""Проверки Р10.05 на отдельном пустом тестовом контуре Р10.04."""

import argparse
from contextlib import closing, contextmanager
from dataclasses import asdict, replace
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from unittest.mock import patch

import psycopg2
import yaml

import r10_04_lab as lab

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from etl.scripts import check_db
from etl.scripts.access_policy import load_policy
from etl.scripts.project_config import load_project
from etl.scripts.project_db import read_session, run_groups

FIXTURES = ROOT / "tests/fixtures/r10"
POLICY = load_policy(FIXTURES / "03/policy.json")
FLOWS = tuple(flow for name in ("crm", "billing")
              for flow in load_project(name, "DEV", FIXTURES / "02/shared" / name / "etl/config"))
CRM, RESULTS, BILLING, PAYMENTS, BALANCES = FLOWS


class Lab:
    """Подключения по ID на выделенном стенде. Все пароли тестовые."""

    def __init__(self):
        self.port = int(os.environ["PG_PORT"])
        assert lab._compose("port", "postgres", "5432") == f"127.0.0.1:{self.port}"
        self.roles = {}
        for project in ("crm", "billing", "analytics"):
            for suffix, env in (("", "RUN_PASS"), ("_admin", "ADMIN_PASS")):
                self.roles[f"pg_{project}_dev{suffix}"] = dict(
                    host="127.0.0.1", port=self.port,
                    dbname="analytics" if project == "analytics" else "dwh",
                    user=f"r10_{project}{suffix}", password=lab.execute("postgres", "printenv", env))
        self.sessions = []

    def connect(self, conn_id, **options):
        """Открывает отдельный libpq-сеанс и запоминает его для проверки закрытия."""
        conn = psycopg2.connect(**self.roles[conn_id], **options)
        self.sessions.append(conn)
        return conn

    def run(self, operation, project, expected, *, flows=FLOWS, connect=None, **kwargs):
        """Проверяет статусы, закрытие соединений и неизменность окружения."""
        before = dict(os.environ)
        start = len(self.sessions)
        result = run_groups(operation, flows, POLICY, connect or self.connect, project=project, **kwargs)
        assert dict(os.environ) == before
        assert all(c.closed for c in self.sessions[start:])
        assert {r.postgres: r.status for r in result} == expected, result
        assert all(r.ok == (r.status in {"ok", "committed"}) for r in result)
        return result


def _changed(flow, **changes):
    return tuple(replace(f, table=replace(f.table, **changes)) if f is flow else f for f in FLOWS)


@contextmanager
def _temporary(db, setup, restore):
    lab.pg(db, "BEGIN; " + setup + " COMMIT;")
    try:
        yield
    finally:
        lab.pg(db, "BEGIN; " + restore + " COMMIT;")


def _different_owner():
    # В отдельной БД временно меняем владельца объектов ядра. Права на
    # прикладные объекты наследуются, mapping у новой роли свой.
    return _temporary("analytics", """
        CREATE ROLE r10_05_owner NOLOGIN IN ROLE etl_owner;
        GRANT r10_05_owner TO r10_analytics_admin WITH INHERIT FALSE, SET TRUE;
        CREATE USER MAPPING FOR r10_05_owner SERVER billing_read
            OPTIONS (user 'BILLING_READER', password 'TestBillRead'); -- тестовый пароль 04
        ALTER SCHEMA etl OWNER TO r10_05_owner;
        ALTER TABLE etl.table_config OWNER TO r10_05_owner;
        ALTER PROCEDURE etl.load(text,text,text,text) OWNER TO r10_05_owner;
    """, """
        ALTER PROCEDURE etl.load(text,text,text,text) OWNER TO etl_owner;
        ALTER TABLE etl.table_config OWNER TO etl_owner;
        ALTER SCHEMA etl OWNER TO etl_owner;
        DROP USER MAPPING FOR r10_05_owner SERVER billing_read;
        DROP ROLE r10_05_owner;
    """)


def _registered(db):
    return lab.pg(db, """
        SELECT id,enabled,xmin FROM etl.table_config ORDER BY id;
        SELECT id,xmin FROM etl.oracle_bindings ORDER BY id;
    """)


def _legacy(stand):
    params = stand.roles["pg_crm_dev_admin"]
    env = dict(os.environ, PGHOST=params["host"], PGPORT=str(params["port"]),
               PGUSER=params["user"], PGPASSWORD=params["password"], PGDATABASE="dwh")
    for name in ("WRITE_SERVER", "ETL_OWNER"):
        env.pop(name, None)
    with TemporaryDirectory() as tmp, _temporary("dwh", """
        UPDATE etl.oracle_policy SET project_mode=false, read_servers='{crm_read}',
            write_servers='{crm_write}', filter_schemas='{filter_crm}';
    """, """
        DELETE FROM etl.table_config WHERE id IN ('crm__clients','crm__export_results');
        UPDATE etl.oracle_policy SET project_mode=true, read_servers='{crm_read,billing_read}',
            write_servers='{crm_write,billing_write}', filter_schemas='{filter_crm,filter_billing}';
    """):
        path = Path(tmp)
        (path / "envs").mkdir()
        (path / "envs/dev.yaml").write_text("[]", encoding="utf-8")
        rows = [asdict(f.table) | asdict(f.planning) for f in (CRM, RESULTS)]
        (path / "integrations.base.yaml").write_text(yaml.safe_dump(rows), encoding="utf-8")

        def cli(name, *args, error=None, **overrides):
            proc = subprocess.run([sys.executable, ROOT / f"etl/scripts/{name}.py",
                                   "--env", "dev", "--config-dir", tmp, *args],
                                  env=env | overrides, text=True, capture_output=True, timeout=30)
            assert params["password"] not in proc.stderr + proc.stdout
            assert proc.returncode == int(bool(error)), (name, proc.stderr)
            assert not error or error in proc.stderr

        cli("apply_config", "--dry-run", error="WRITE_SERVER", WRITE_SERVER="wrong")
        cli("apply_config", "--dry-run", error="ETL_OWNER", ETL_OWNER="wrong")
        cli("apply_config", "--dry-run")
        cli("generate_ddl", "--id", CRM.table.id)
        cli("apply_config")
        cli("check", WRITE_SERVER="crm_write")
        stand.run("preview", "crm", {"dwh": "failed"})
    print("legacy CLI, libpq, WRITE_SERVER, ETL_OWNER, single/multi OK")


def _apply(stand):
    for flow, owner in ((CRM, "etl_owner"), (PAYMENTS, "r10_05_owner")):
        session = read_session(flow, POLICY, stand.connect)
        with session() as cur:
            cur.execute("""
                SELECT current_user, current_setting('transaction_read_only'),
                       current_setting('transaction_isolation'), current_setting('search_path'),
                       current_setting('row_security')
            """)
            assert cur.fetchone() == (owner, "on", "read committed", "pg_catalog, pg_temp", "off")
        assert stand.sessions[-1].closed
    stand.run("preview", "crm", {"dwh": "ok"})
    stand.run("preview", "billing", {"dwh": "ok", "analytics": "ok"})
    ddl, = stand.run("generate_ddl", "crm", {"dwh": "ok"}, flow_id=CRM.table.id)
    assert 'CREATE TABLE "crm"."clients"' in ddl.messages[0]
    assert not _registered("dwh") and not _registered("analytics")
    stand.run("apply", "crm", {"dwh": "committed"})
    # Вторая группа отказывает на INSERT после применения dwh.
    with _temporary("analytics", """
        ALTER TABLE etl.table_config ADD CONSTRAINT r10_05_stop CHECK (enabled);
    """, "ALTER TABLE etl.table_config DROP CONSTRAINT r10_05_stop;"):
        stand.run("apply", "billing", {"dwh": "committed", "analytics": "rolled_back"})
    first = _registered("dwh")
    assert len(first.splitlines()) == 6 and not _registered("analytics")
    stand.run("check", "billing", {"analytics": "failed"}, postgres="analytics")
    stand.run("preview", "billing", {"analytics": "ok"}, postgres="analytics")
    stand.run("apply", "billing", {"analytics": "committed"}, postgres="analytics")
    second = _registered("analytics")
    assert second.startswith("billing__payments|f|")
    for project, statuses in (("crm", {"dwh": "committed"}),
                              ("billing", {"dwh": "committed", "analytics": "committed"})):
        for group in stand.run("apply", project, statuses):
            assert all("без изменений" in line for line in group.messages)
    assert _registered("dwh") == first and _registered("analytics") == second
    assert lab.pg("dwh", """
        SELECT id,server_name,remote_schema,remote_table FROM etl.oracle_bindings ORDER BY id;
    """) == "billing__export_balances|billing_write|R10_BILLING|BALANCES\ncrm__export_results|crm_write|R10_CRM|RESULTS"
    print("two owners, READ ONLY, DDL, dwh 4+2, analytics 0 -> 1 disabled, repeat xmin OK")


def _airflow():
    data = {"policy": (FIXTURES / "03/policy.json").read_text(encoding="utf-8")}
    for project in ("crm", "billing"):
        path = FIXTURES / "02/shared" / project / "etl/config"
        data[project] = {file: (path / file).read_text(encoding="utf-8")
                         for file in ("integrations.base.yaml", "envs/dev.yaml")}
    for kind, python in (("admin", "/opt/airflow/admin/bin/python"), ("base", "python")):
        output = lab.execute("airflow", python, "/opt/airflow/tests/r10_05_admin.py", kind,
                             sql=json.dumps(data))
        assert output.endswith("r10_05_admin OK")
    print("PostgresHook 6 sessions, package without source imports, no pglast refused OK")


def _reject(stand):
    before = _registered("dwh")
    for wrong in ("pg_analytics_dev", "pg_analytics_dev_admin", "pg_billing_dev_admin"):
        def swap(conn_id):
            replaced = "pg_crm_dev_admin" if wrong.endswith("_admin") else "pg_crm_dev"
            return stand.connect(wrong if conn_id == replaced else conn_id)

        stand.run("preview", "crm", {"dwh": "failed"}, connect=swap)
    start = len(stand.sessions)
    stand.run("apply", "crm", {"dwh": "rejected"},
              flows=_changed(CRM, target="billing.clients"))
    stand.run("apply", "billing", {"dwh": "rejected", "analytics": "rejected"},
              flows=_changed(PAYMENTS, target="crm.clients"))
    assert len(stand.sessions) == start

    # Второй локальный путь к физической цели CRM на разрешённом сервере Billing.
    with _temporary("dwh", """
        ALTER FOREIGN TABLE oracle_billing.balances OPTIONS (SET schema 'R10_CRM', SET table 'RESULTS');
    """, """
        ALTER FOREIGN TABLE oracle_billing.balances OPTIONS (SET schema 'R10_BILLING', SET table 'BALANCES');
    """):
        stand.run("apply", "billing", {"dwh": "rolled_back"}, postgres="dwh")
    for setup, restore in (
        ("ALTER id OPTIONS (DROP key)", "ALTER id OPTIONS (ADD key 'true')"),
        ("OPTIONS (ADD readonly 'yes')", "OPTIONS (DROP readonly)"),
    ):
        alter = "ALTER FOREIGN TABLE oracle_crm.results "
        with _temporary("dwh", alter + setup + ";", alter + restore + ";"):
            stand.run("apply", "crm", {"dwh": "rolled_back"})
    view = _changed(CRM, source="filter_crm.clients")
    with _temporary("dwh", """
        SET ROLE etl_owner;
        CREATE OR REPLACE VIEW filter_crm.clients AS SELECT * FROM oracle_billing.clients;
    """, """
        SET ROLE etl_owner;
        CREATE OR REPLACE VIEW filter_crm.clients AS SELECT * FROM oracle_crm.clients WHERE id > 1;
    """):
        stand.run("apply", "crm", {"dwh": "rolled_back"}, flows=view)
        stand.run("generate_ddl", "crm", {"dwh": "failed"}, flows=view, flow_id=CRM.table.id)
    with _temporary("dwh", """
        ALTER VIEW filter_crm.clients OWNER TO app_owner;
        GRANT SELECT ON filter_crm.clients TO etl_owner;
        GRANT USAGE ON FOREIGN SERVER crm_read TO app_owner;
        GRANT SELECT ON oracle_crm.clients TO app_owner;
    """, """
        ALTER VIEW filter_crm.clients RESET (security_invoker);
        ALTER VIEW filter_crm.clients OWNER TO etl_owner;
        REVOKE USAGE ON FOREIGN SERVER crm_read FROM app_owner;
        REVOKE SELECT ON oracle_crm.clients FROM app_owner;
    """):
        stand.run("preview", "crm", {"dwh": "failed"}, flows=view)
        lab.pg("dwh", "ALTER VIEW filter_crm.clients SET (security_invoker=true);")
        stand.run("preview", "crm", {"dwh": "ok"}, flows=view)
    assert before == _registered("dwh")
    print("swapped connections, schema, Oracle route, key, readonly, dependencies, invoker OK")


def _plans(stand):
    explain = check_db.explain_source
    plans = {}

    def observe(cur, project):
        query, plan, delta = explain(cur, project)
        remote = plan[0]["Plan"]["Oracle query"]
        plans[project.row["id"]] = (" WHERE " in remote, bool(delta))
        return query, plan, delta

    view = _changed(CRM, source="filter_crm.clients")
    stand.run("apply", "crm", {"dwh": "committed"}, flows=view, flow_id=CRM.table.id)
    with _temporary("dwh", """
        INSERT INTO etl.table_state(id,last_watermark) VALUES ('crm__clients','2026-01-04 00:00');
    """, "DELETE FROM etl.table_state WHERE id='crm__clients';"):
        before = lab.snapshot()
        with patch.object(check_db, "explain_source", observe):
            stand.run("check", "crm", {"dwh": "ok"}, flows=view)
            stand.run("check", "billing", {"dwh": "ok", "analytics": "ok"})
        assert plans == {"crm__clients": (True, True), "billing__clients": (False, False),
                         "billing__payments": (True, True)}, plans
        stand.run("apply", "crm", {"dwh": "rolled_back"})
        assert lab.snapshot() == before
        print("EXPLAIN Oracle WHERE / watermark", plans, "state guard OK")
    stand.run("apply", "crm", {"dwh": "committed"}, flow_id=CRM.table.id)


def _protected_route(stand):
    # Имитируем прежнее назначение до изменения опций foreign table
    # и политики. Текущий объект и его OID соответствуют новой политике.
    with _temporary("dwh", """
        INSERT INTO etl.table_state(id,last_watermark)
            VALUES ('crm__export_results','2026-01-04');
        UPDATE etl.oracle_bindings SET remote_table='OLD_RESULTS' WHERE id='crm__export_results';
    """, """
        DELETE FROM etl.table_state WHERE id='crm__export_results';
        UPDATE etl.oracle_bindings SET remote_table='RESULTS' WHERE id='crm__export_results';
    """):
        before = lab.snapshot(), _registered("dwh")
        stand.run("preview", "crm", {"dwh": "failed"}, flow_id=RESULTS.table.id)
        stand.run("apply", "crm", {"dwh": "rolled_back"}, flow_id=RESULTS.table.id)
        assert before == (lab.snapshot(), _registered("dwh"))
        assert lab.pg("dwh", """
            SELECT remote_table FROM etl.oracle_bindings WHERE id='crm__export_results';
        """) == "OLD_RESULTS"
        print("changed remote target with state rejected before registration")


def _neighbors(stand):
    saved = _registered("dwh")
    with closing(stand.connect("pg_crm_dev")) as session, session.cursor() as cur:
        cur.execute("CALL etl.load('crm__clients')")
        stand.run("apply", "billing", {"dwh": "busy"}, postgres="dwh")
        session.rollback()
    assert saved == _registered("dwh")
    with _temporary("dwh", """
        INSERT INTO etl.table_config
        SELECT (jsonb_populate_record(NULL::etl.table_config,
                   to_jsonb(c) || '{"id":"r10_05_peer","enabled":false}'::jsonb)).*
        FROM etl.table_config c WHERE id = 'crm__clients';
    """, "DELETE FROM etl.table_config WHERE id='r10_05_peer';"):
        stand.run("apply", "crm", {"dwh": "rolled_back"})
    old = lab.pg("dwh", "SELECT xmin FROM etl.table_config WHERE id='crm__export_results';")
    stand.run("apply", "crm", {"dwh": "committed"}, flows=tuple(f for f in FLOWS if f is not RESULTS))
    assert saved == _registered("dwh")
    lab.pg("dwh", "DELETE FROM etl.oracle_bindings WHERE id='crm__export_results';")
    stand.run("check", "crm", {"dwh": "failed"}, flow_id=RESULTS.table.id)
    preview, = stand.run("preview", "crm", {"dwh": "ok"}, flow_id=RESULTS.table.id)
    assert any("подтверждения" in line for line in preview.messages)
    with _temporary("dwh", """
        CREATE FUNCTION etl.r10_05_tamper() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            NEW.remote_table := 'WRONG';
            RETURN NEW;
        END;
        $$;
        CREATE TRIGGER r10_05 BEFORE INSERT ON etl.oracle_bindings
            FOR EACH ROW EXECUTE FUNCTION etl.r10_05_tamper();
    """, """
        DROP TRIGGER r10_05 ON etl.oracle_bindings;
        DROP FUNCTION etl.r10_05_tamper();
    """):
        stand.run("apply", "crm", {"dwh": "rolled_back"}, flow_id=RESULTS.table.id,
                  flows=_changed(RESULTS, enabled=False))
    assert not lab.pg("dwh", "SELECT id FROM etl.oracle_bindings WHERE id='crm__export_results';")
    assert lab.pg("dwh", "SELECT xmin FROM etl.table_config WHERE id='crm__export_results';") == old
    stand.run("apply", "crm", {"dwh": "committed"}, flow_id=RESULTS.table.id)
    assert lab.pg("dwh", "SELECT xmin FROM etl.table_config WHERE id='crm__export_results';") == old
    stand.run("check", "crm", {"dwh": "ok"}, flow_id=RESULTS.table.id)
    switch = replace(CRM.table, id=RESULTS.table.id, retention_col=None, retention_interval=None)
    flows = tuple(replace(f, table=switch) if f is RESULTS else f for f in FLOWS)
    stand.run("apply", "crm", {"dwh": "committed"}, flow_id=RESULTS.table.id, flows=flows)
    assert not lab.pg("dwh", "SELECT id FROM etl.oracle_bindings WHERE id='crm__export_results';")
    stand.run("apply", "crm", {"dwh": "committed"}, flow_id=RESULTS.table.id)
    print("concurrent CALL busy, disabled peer, omission, tamper, repair binding, switch direction OK")


def _unknown(stand):
    class LostReply(psycopg2.extensions.connection):
        def commit(self):
            super().commit()
            raise psycopg2.OperationalError("test-only-hidden")

    def lose_reply(conn_id):
        return stand.connect(conn_id, connection_factory=LostReply)

    disabled = _changed(RESULTS, enabled=False)
    result, = stand.run("apply", "crm", {"dwh": "unknown"}, flows=disabled,
                        flow_id=RESULTS.table.id, connect=lose_reply)
    assert "test-only-hidden" not in str(result)
    assert lab.pg("dwh", "SELECT enabled FROM etl.table_config WHERE id='crm__export_results';") == "f"
    stand.run("check", "crm", {"dwh": "ok"}, flows=disabled, flow_id=RESULTS.table.id)
    stand.run("apply", "crm", {"dwh": "committed"}, flow_id=RESULTS.table.id)
    print("lost COMMIT reply, separate confirmation, restore OK")


def main():
    """Проверяет пустой стенд DEV с возвратом временных объектов и настроек."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--xe", action="store_true")
    args = parser.parse_args()
    assert os.environ["R10_ENV"] == "dev" and os.environ["R10_SQL"] == "multi"
    lab.prepare(args.xe)
    for db in ("dwh", "analytics"):
        assert not _registered(db)
        assert lab.pg(db, """
            SELECT (SELECT count(*) FROM etl.table_state) + (SELECT count(*) FROM etl.row_state)
                   + (SELECT count(*) FROM etl.run_log);
        """) == "0"
    stand = Lab()
    before = lab.snapshot()
    try:
        _legacy(stand)
        with _different_owner():
            _apply(stand)
            _airflow()
        _reject(stand)
        _plans(stand)
        _protected_route(stand)
        _neighbors(stand)
        _unknown(stand)
    finally:
        for db in ("dwh", "analytics"):
            lab.pg(db, """
                DELETE FROM etl.table_config WHERE id IN ('crm__clients','crm__export_results',
                    'billing__clients','billing__payments','billing__export_balances');
            """)
    assert before == lab.snapshot()
    print("snapshot restored", before)


if __name__ == "__main__":
    main()
