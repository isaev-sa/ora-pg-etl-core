"""Р10.09. Проверка реального оператора на выделенном стенде 04 со свежими томами."""

import argparse
import json
import os
from pathlib import Path
import sys

if not __debug__:
    raise SystemExit("Требуется Python без оптимизации")

_DAG = "ora_pg_etl_admin"
_FLOW = "billing__clients"
_ROOT = Path(__file__).resolve().parents[2]


def _build():
    sys.path.insert(0, str(_ROOT))
    from etl.scripts.catalog import compile_catalog

    dags = Path(os.environ["R10_DAGS"])
    fixtures = _ROOT / "tests/fixtures/r10"
    result = compile_catalog(fixtures / "02/shared", fixtures / "03/policy.json", dags)
    assert not result.errors and len(result.entries) == 5
    folder = dags / "ora_pg_etl"
    (folder / ".airflowignore").write_text("(^|/)core(/|$)\n", encoding="utf-8")
    entry = folder / "etl_admin/dag_ora_pg_etl_admin.py"
    entry.parent.mkdir()
    entry.write_text("""# Airflow DAG для проверки Р10.09
from pathlib import Path
from ora_pg_etl.core.admin import build_admin
dag = build_admin(Path(__file__).resolve().parents[2])
""", encoding="utf-8")
    print("R10.09", result.version)


def _inspect_log(run_id):
    # Читаем журнал внутри стенда. Наружу возвращаем только результаты операции.
    path = Path("logs") / f"dag_id={_DAG}/run_id={run_id}/task_id=admin/attempt=1.log"
    log = path.read_text(encoding="utf-8")
    assert "attempt=2.log" not in [f.name for f in path.parent.iterdir()]
    for key in ("RUN_PASS", "ADMIN_PASS", "AF_PASS", "WEB_PASS"):
        assert os.environ[key] not in log
    for value in ("postgresql://", "postgresql+psycopg2://", "r10_09_private"):
        assert value not in log
    assert "/opt/airflow/admin/bin/python" in log
    records = [json.JSONDecoder().raw_decode(line.split("ETL_ADMIN ", 1)[1])[0]
               for line in log.splitlines() if "ETL_ADMIN {" in line]
    print(json.dumps(records))


def _trigger(operation, statuses, **options):
    from time import monotonic, sleep
    from uuid import uuid4
    from r10_04_lab import execute, pg

    conf = dict(operation=operation, project="billing", **options)
    run_id = "manual__" + uuid4().hex
    execute("airflow", "airflow", "dags", "trigger", _DAG, "--run-id", run_id, "--conf", json.dumps(conf))
    where = f"dag_id='{_DAG}' AND run_id='{run_id}'"
    deadline = monotonic() + 100
    while monotonic() < deadline:
        state = pg("airflow", f"SELECT state FROM dag_run WHERE {where};")
        if state in ("success", "failed"):
            break
        sleep(1)
    expected = "success" if all(s in ("ok", "committed", "pending", "released", "absent")
                                for s in statuses) else "failed"
    assert state == expected, (operation, run_id, state)
    assert pg("airflow", f"""
        SELECT task_id,state,try_number,max_tries,task_display_name LIKE 'admin [DEV %]'
          FROM task_instance WHERE {where};
        SELECT count(*) FROM xcom WHERE {where};
    """) == f"admin|{state}|1|0|t\n0"
    results = json.loads(execute("airflow", "python", "/opt/airflow/tests/r10_09_admin.py", "--log", run_id))
    assert [r["status"] for r in results] == statuses, (operation, run_id)
    assert all(r["project"] == "billing" for r in results)
    print(operation, run_id, state, [(r.get("postgres"), r["status"]) for r in results])
    return results


def _negative():
    from airflow.models import DagBag
    from importlib.util import find_spec
    from unittest.mock import patch

    bag = DagBag("/opt/airflow/dags/release", include_examples=False)
    assert not bag.import_errors and set(bag.dags) == {_DAG}
    assert len(bag.file_last_changed) == 1
    dag = bag.dags[_DAG]
    assert not dag.auto_register
    assert dag.access_control == {"Admin": {"can_read", "can_edit"}}
    assert not dag.catchup and dag.max_active_runs == 1 and not dag.timetable.can_be_scheduled
    assert not dag.tasks[0].do_xcom_push and dag.tasks[0].retries == 0
    request = dict(operation="apply", project="billing")
    for options in ({"flow_id": "crm__clients"}, {"postgres": "pg_crm_dev_admin"},
                    {"operator": "Admin"}, {"environment": "PROD"}):
        assert dag.test(run_conf=request | options).state == "failed"
    with patch.dict(os.environ, AIRFLOW_VAR_ENVIRONMENT="PROD"):
        assert dag.test(run_conf=request).state == "failed"
    with patch.dict(os.environ, R10_SWAP="pg_billing_dev_admin"):
        assert dag.test(run_conf=request | {"postgres": "dwh"}).state == "failed"
    # В обычном Python нет pglast, и драйвер ниже минимума административного CLI.
    assert find_spec("pglast") is None
    dag.tasks[0].python = sys.executable
    assert dag.test(run_conf=dict(operation="check", project="billing")).state == "failed"
    assert dag.test(run_conf=dict(operation="validate", project="billing")).state == "success"
    print("R10_09 negative OK")


def _fixture(cleanup=None):
    from datetime import datetime, timezone
    from ora_pg_etl.core.etl_reconcile import Guard, marker

    assert os.environ["R10_ENV"] == "dev"
    if cleanup is not None:
        # При прерванном тесте снимаем только созданную этой пробой попытку.
        if marker("DEV", _FLOW) is not None:
            marker("DEV", _FLOW, release_attempt=cleanup)
        return
    guard = Guard("DEV", _FLOW, "manual__r10_09_private", 1)
    guard.hold(datetime(2026, 12, 16, 9, tzinfo=timezone.utc), "COMMIT")
    print(guard.attempt_id)


def _operations(initial):
    from contextlib import closing
    from r10_04_lab import execute, pg, snapshot
    from r10_05_database import Lab, _registered, _temporary

    validate, = _trigger("validate", ["ok"])
    assert validate["flows"] == 3
    ddl, = _trigger("generate_ddl", ["ok"], flow_id="billing__payments")
    sql, = ddl["messages"]
    assert sql.startswith('CREATE TABLE "billing"."payments" (') and 'PRIMARY KEY ("payment_id")' in sql
    print(sql)
    preview = _trigger("preview", ["ok", "ok"])
    assert [r["postgres"] for r in preview] == ["dwh", "analytics"]
    assert "billing__payments — новый" in preview[1]["messages"]
    assert snapshot() == initial
    with _temporary("analytics", """
        ALTER TABLE etl.table_config ADD CONSTRAINT r10_09_stop CHECK (enabled);
    """, "ALTER TABLE etl.table_config DROP CONSTRAINT r10_09_stop;"):
        _trigger("apply", ["committed", "rolled_back"])
    first = _registered("dwh")
    assert len(first.splitlines()) == 3 and not _registered("analytics")
    _trigger("check", ["failed"], postgres="analytics")
    _trigger("preview", ["ok"], postgres="analytics")
    _trigger("apply", ["committed"], postgres="analytics")
    assert _registered("analytics").startswith("billing__payments|f|") and _registered("dwh") == first
    checks = _trigger("check", ["ok", "ok"])
    for group in checks:
        assert any("pushdown подтверждён" in message for message in group["messages"])
    with closing(Lab().connect("pg_billing_dev_admin")) as conn, conn.cursor() as cursor:
        cursor.execute("SET LOCAL ROLE etl_owner; SELECT FROM etl.table_config LIMIT 0")
        _trigger("apply", ["busy"], postgres="dwh")
    assert first == _registered("dwh")

    pg("dwh", f"""
        INSERT INTO etl.table_state(id,last_watermark) VALUES ('{_FLOW}', '2026-12-16 08:59');
        INSERT INTO etl.run_log(run_id,id,profile,direction,started_at,finished_at,
                               inserted,updated,deleted,new_versions,status,error)
        OVERRIDING SYSTEM VALUE VALUES
            (-100901,'{_FLOW}','State-full','oracle2pg','2026-12-16 09:00+00',
             '2026-12-16 09:00:01+00',NULL,NULL,NULL,NULL,'unknown','r10_09_private');
    """)
    before = snapshot()
    attempt = execute("airflow", "python", "/opt/airflow/tests/r10_09_admin.py", "--fixture").splitlines()[-1]
    try:
        report, = _trigger("reconcile_status", ["pending"], flow_id=_FLOW)
        assert report["attempt_id"] == attempt and report["unknown_recorded"]
        assert report["state"]["last_watermark"] == "2026-12-16T08:59:00"
        assert report["journal"][0]["pg_run_id"] == -100901 and report["airflow_run_id"] is None
        assert pg("airflow", "SELECT count(*) FROM variable WHERE starts_with(key,'etl_reconcile_');") == "1"
        _trigger("reconcile_release", ["released"], flow_id=_FLOW, attempt_id=attempt, confirmed=True)
        assert pg("airflow", "SELECT count(*) FROM variable WHERE starts_with(key,'etl_reconcile_');") == "0"
        _trigger("reconcile_status", ["absent"], flow_id=_FLOW)
    finally:
        execute("airflow", "python", "/opt/airflow/tests/r10_09_admin.py", "--cleanup", attempt)
    assert before == snapshot()
    print("unchanged", before)


def _run(xe):
    from r10_04_lab import execute, pg, snapshot, verify_mounts

    verify_mounts("/container-entrypoint-initdb.d" if xe else "/opt/oracle/scripts/setup")
    assert execute("airflow", "printenv", "R10_ENV") == "dev"
    assert pg("airflow", f"""
        SELECT is_paused FROM dag WHERE dag_id='{_DAG}' AND is_active;
        SELECT count(*) FROM dag WHERE NOT is_paused;
        SELECT count(*) FROM dag_run WHERE state IN ('running','queued');
        SELECT count(*) FROM variable WHERE starts_with(key,'etl_reconcile_');
        SELECT count(*) FROM import_error;
    """) == "t\n0\n0\n0\n0"
    assert pg("airflow", f"""
        SELECT a.name,r.name FROM ab_permission_view_role pvr
        JOIN ab_permission_view pv ON pv.id=pvr.permission_view_id
        JOIN ab_view_menu v ON v.id=pv.view_menu_id
        JOIN ab_permission a ON a.id=pv.permission_id
        JOIN ab_role r ON r.id=pvr.role_id
        WHERE v.name='DAG:{_DAG}' ORDER BY 1
    """) == "can_edit|Admin\ncan_read|Admin"
    # Глобальные права DAGs у User и Op имеют приоритет над ACL конкретного DAG.
    assert pg("airflow", """
        SELECT r.name FROM ab_user_role ur JOIN ab_role r ON r.id=ur.role_id
    """) == "Admin"
    for database in ("dwh", "analytics"):
        assert pg(database, """
            SELECT count(*) FROM etl.table_config;
            SELECT count(*) FROM etl.table_state;
            SELECT count(*) FROM etl.run_log;
        """) == "0\n0\n0"
    initial = snapshot()
    output = execute("airflow", "python", "/opt/airflow/tests/r10_09_admin.py", "--negative")
    assert output.endswith("R10_09 negative OK") and "pglast>=7" in output
    assert snapshot() == initial
    print("negative OK", initial)
    try:
        execute("airflow", "airflow", "dags", "unpause", _DAG)
        _operations(initial)
    finally:
        execute("airflow", "airflow", "dags", "pause", _DAG)
        assert pg("airflow", "SELECT count(*) FROM dag_run WHERE state IN ('running','queued');") == "0"
        pg("dwh", f"""
            BEGIN;
            DELETE FROM etl.run_log WHERE id='{_FLOW}' AND run_id=-100901;
            DELETE FROM etl.table_state WHERE id='{_FLOW}';
            DELETE FROM etl.table_config WHERE id IN ('{_FLOW}','billing__export_balances');
            COMMIT;
        """)
        pg("analytics", "DELETE FROM etl.table_config WHERE id='billing__payments';")
        assert initial == snapshot()
        print("restored", initial)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for flag in ("build", "fixture", "negative", "xe"):
        parser.add_argument("--" + flag, action="store_true")
    parser.add_argument("--log")
    parser.add_argument("--cleanup")
    args = parser.parse_args()
    if args.build:
        _build()
    elif args.log:
        _inspect_log(args.log)
    elif args.negative:
        _negative()
    elif args.fixture or args.cleanup:
        _fixture(args.cleanup)
    else:
        _run(args.xe)
