"""Р10.08. Изолированный стенд 04 DEV, только с пустыми метаданными потоков."""

import argparse
from contextlib import closing, contextmanager
from datetime import datetime, timezone
from importlib.metadata import version
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from unittest.mock import patch

if not __debug__:
    raise SystemExit("Проверки требуют Python без оптимизации")

_FLOW = "crm__export_results"
_NEIGHBOR = "billing__export_results"
_START = datetime(2026, 12, 16, 8, tzinfo=timezone.utc)

# Временный пакет включает транзитивные зависимости проверки сеанса.
_MODULES = {
    "etl_reconcile.py": "etl/dags/etl_reconcile.py",
    "reconcile.py": "etl/airflow_dags/reconcile.py",
    "scripts/config_db.py": "etl/scripts/config_db.py",
    "scripts/access_policy.py": "etl/scripts/access_policy.py",
    "scripts/config.py": "etl/scripts/config.py",
}


@contextmanager
def _session(alias="crm", readonly=True):
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    from ora_pg_etl.core.scripts.config_db import assume_owner

    role = f"r10_{alias}_admin"
    hook = PostgresHook(postgres_conn_id=f"pg_{alias}_dev_admin")
    with closing(hook.get_conn()) as conn, conn.cursor() as cur:
        conn.set_session(readonly=readonly)
        cur.execute("""
            SELECT current_database(), session_user, current_user,
                   pg_catalog.shobj_description(oid, 'pg_database')
            FROM pg_catalog.pg_database WHERE datname = current_database()
        """)
        assert cur.fetchone() == ("dwh", role, role, "r10-dev-dwh")
        assume_owner(cur)
        cur.execute("SELECT session_user, current_user")
        assert cur.fetchone() == (role, "etl_owner")
        yield cur
        conn.rollback()


def _verify(guard, exists):
    # Независимый сеанс метаданных, без кэша Variable и без использования API 08.
    from airflow.models.variable import Variable
    from airflow.utils.session import create_session
    from ora_pg_etl.core.etl_reconcile import variable_key

    with create_session() as db:
        row = db.query(Variable).filter_by(key=variable_key(guard.env, guard.flow_id)).one_or_none()
        assert (row is not None) == exists
        if exists:
            assert json.loads(row.val)["attempt_id"] == guard.attempt_id


def _expect(code, action, *args, **kwargs):
    from ora_pg_etl.core.reconcile import ReconcileError

    try:
        action(*args, **kwargs)
    except ReconcileError as exc:
        assert str(exc) == exc.code == code
    else:
        raise AssertionError(code)


def _exercise():
    from airflow import settings
    from airflow.configuration import conf
    from airflow.models.variable import Variable
    from airflow.utils.session import create_session
    from sqlalchemy import text
    from ora_pg_etl.core.etl_reconcile import Guard, marker, variable_key
    from ora_pg_etl.core.reconcile import reconcile_status, reconcile_release

    def inspect():
        return reconcile_status("DEV", _FLOW, read_session=_session)

    def release(guard):
        return reconcile_release("DEV", _FLOW, attempt_id=guard.attempt_id, confirmed=True)

    with settings.engine.connect() as db:
        assert tuple(db.execute(text("SELECT current_database(), current_user")).one()) == ("airflow", "airflow")
    assert version("apache-airflow") == "2.9.3" and conf.get("core", "executor") == "LocalExecutor"
    print("admin", sys.version.split()[0], "Airflow", version("apache-airflow"), "LocalExecutor",
          "psycopg2", version("psycopg2-binary"))
    main, replacement, stage, billing = guards = [
        Guard(env, identifier, "scheduled__" + _START.isoformat(), 1)
        for env, identifier in (("DEV", _FLOW), ("DEV", _FLOW), ("STAGE", _FLOW), ("DEV", _NEIGHBOR))
    ]
    assert inspect()["status"] == "absent"
    _expect("absent", release, main)
    held = []
    try:
        for guard in (main, stage, billing):
            guard.hold(_START, "ROLLBACK" if guard == billing else "COMMIT")
            held.append(guard)
            _verify(guard, True)
        result = inspect()
        assert result["status"] == "pending" and result["attempt_id"] == main.attempt_id
        assert result["airflow_run_id"] == main.run_id and result["unknown_recorded"]
        assert result["state"]["last_run_id"] == -100802
        assert result["state"]["last_watermark"] == "2026-12-16T07:59:00"
        assert result["truncated"] and len(result["journal"]) == 20
        logs = {row["pg_run_id"]: row for row in result["journal"]}
        assert logs[-100802]["status"] == "ok" and not logs[-100802]["same_start"]
        assert logs[-100801]["status"] == "unknown" and logs[-100801]["same_start"]
        assert logs[-100780]["status"] == "error" and "private" not in json.dumps(result)
        for key in ("inserted", "updated", "deleted", "new_versions"):
            assert logs[-100801][key] is None and logs[-100780][key] == 0
        none = reconcile_status("DEV", _NEIGHBOR, read_session=lambda: _session("billing"))
        assert none["attempt_id"] == billing.attempt_id and none["reason"] == "ROLLBACK не подтверждён"
        assert none["journal"] == [] and not none["unknown_recorded"] and none["state"] is None
        _expect("read_only_required", reconcile_status, "DEV", _FLOW,
                read_session=lambda: _session(readonly=False))
        _expect("confirmation_required", reconcile_release, "DEV", _FLOW,
                attempt_id=main.attempt_id, confirmed=1)
        for other in (stage, billing):
            _expect("attempt_mismatch", release, other)
            _verify(other, True)
        _verify(main, True)
        print("pending, ok + unknown, error, truncated, no journal, DEV/STAGE and CRM/Billing OK")

        @contextmanager
        def unavailable():
            with create_session() as db:
                db.execute(text("SET LOCAL search_path = pg_catalog"))
                yield db

        with patch("airflow.utils.session.create_session", unavailable):
            _expect("metastore_unavailable", inspect)
            _expect("metastore_unavailable", release, main)
        _verify(main, True)

        def change(value):
            with create_session() as db:
                row = db.query(Variable).filter_by(key=variable_key("DEV", _FLOW)).with_for_update().one()
                old, row.val = row.val, value
                return old

        saved = change("{")
        try:
            _expect("invalid_marker", inspect)
            _expect("invalid_marker", release, main)
        finally:
            assert change(saved) == "{"
        _verify(main, True)

        def swap(env, flow_id, **params):
            if params:
                main.release()
                replacement.hold(_START, "COMMIT")
                held.append(replacement)
            return marker(env, flow_id, **params)

        with patch("ora_pg_etl.core.reconcile.marker", swap):
            _expect("marker_changed", release, main)
        _verify(replacement, True)
        _expect("attempt_mismatch", release, main)
        _verify(replacement, True)
        assert inspect()["attempt_id"] == replacement.attempt_id
        assert release(replacement)["status"] == "released"
        _verify(replacement, False)
        assert inspect()["status"] == "absent"
        _expect("absent", release, replacement)
        _verify(replacement, False)
        for other in (stage, billing):
            _verify(other, True)
        print("metastore failure, corruption, replacement, stale, release, repeat OK")
    finally:
        for guard in reversed(held):
            if guard.pending():
                guard.release()
        for guard in guards:
            _verify(guard, False)


def _worker():
    with TemporaryDirectory() as temp:
        core = Path(temp) / "ora_pg_etl/core"
        (core / "scripts").mkdir(parents=True)
        for file, source in zip(_MODULES, json.load(sys.stdin), strict=True):
            (core / file).write_text(source, encoding="utf-8")
        sys.path.insert(0, temp)
        _exercise()
        assert "etl.dags.etl_reconcile" not in sys.modules
        print("R10_08 OK")


def _run(xe):
    from r10_04_lab import execute, pg, snapshot, verify_mounts

    verify_mounts("/container-entrypoint-initdb.d" if xe else "/opt/oracle/scripts/setup")
    assert execute("airflow", "printenv", "R10_ENV") == "dev"
    empty = """
        SELECT FROM dag WHERE NOT is_paused
        UNION ALL SELECT FROM dag_run WHERE state IN ('running','queued')
        UNION ALL SELECT FROM variable WHERE starts_with(key,'etl_reconcile_')
    """
    assert pg("airflow", f"SELECT count(*) FROM ({empty}) AS active;") == "0"
    for table in ("table_state", "run_log", "table_config"):
        assert pg("dwh", f"SELECT count(*) FROM etl.{table};") == "0"
    initial = snapshot()
    root = Path(__file__).resolve().parents[2]
    sources = [(root / path).read_text(encoding="utf-8") for path in _MODULES.values()]
    # Отрицательные номера не расходуют последовательность журнала.
    pg("dwh", f"""
        BEGIN;
        INSERT INTO etl.table_state VALUES
            ('{_FLOW}', '2026-12-16 07:59', 3, -100802, '2026-12-16 08:00:02+00');
        INSERT INTO etl.run_log(run_id,id,profile,direction,started_at,finished_at,
                               inserted,updated,deleted,new_versions,status,error)
        OVERRIDING SYSTEM VALUE VALUES
            (-100802,'{_FLOW}','State-replace','pg2oracle','2026-12-16 08:00:01+00',
             '2026-12-16 08:00:02+00',2,0,1,0,'ok',NULL),
            (-100801,'{_FLOW}','State-replace','pg2oracle','2026-12-16 08:00+00',
             '2026-12-16 08:00:03+00',NULL,NULL,NULL,NULL,'unknown','private');
        INSERT INTO etl.run_log(run_id,id,profile,direction,started_at,finished_at,
                               inserted,updated,deleted,new_versions,status,error)
        OVERRIDING SYSTEM VALUE
        SELECT n,'{_FLOW}','private','private','2026-12-16 08:10+00',
               '2026-12-16 08:11+00',0,0,0,0,'error','private'
        FROM generate_series(-100800,-100780) n;
        COMMIT;
    """)
    try:
        before = snapshot()
        output = execute("airflow", "/opt/airflow/admin/bin/python",
                         "/opt/airflow/tests/r10_08_reconcile.py", "--worker", sql=json.dumps(sources))
        assert output.endswith("R10_08 OK")
        for line in output.splitlines():
            if line.startswith(("admin ", "pending,", "metastore ", "R10_08 ")):
                print(line)
        assert before == snapshot()
        assert pg("airflow", f"SELECT count(*) FROM ({empty}) AS active;") == "0"
        print("unchanged", before)
    finally:
        pg("dwh", f"""
            BEGIN;
            DELETE FROM etl.run_log WHERE id='{_FLOW}' AND run_id BETWEEN -100802 AND -100780;
            DELETE FROM etl.table_state WHERE id='{_FLOW}' AND last_run_id=-100802;
            COMMIT;
        """)
        assert initial == snapshot()
        print("restored", initial)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--xe", action="store_true")
    parser.add_argument("--worker", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.worker:
        _worker()
    else:
        _run(args.xe)
