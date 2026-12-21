"""Проверка исполнителя и его подключений из lab.py внутри контейнера Airflow."""

from contextlib import closing
from dataclasses import replace
from importlib.metadata import version
from pathlib import Path
import sys

from airflow import settings
from airflow.configuration import conf
from airflow.models import Variable
from airflow.providers.postgres.hooks.postgres import PostgresHook
from sqlalchemy import text

from lab_secrets import LabBackend

from ora_pg_etl.core.scripts import access_policy


def _check_session(rule, admin):
    # Адрес, реквизиты и исходные ошибки подключения не попадают в отчёт.
    name = rule.admin_conn_id if admin else rule.conn_id
    hook = PostgresHook(postgres_conn_id=name)
    with closing(hook.get_conn()) as connection, connection.cursor() as cursor:
        connection.set_session(readonly=True)
        cursor.execute(access_policy.SESSION_SQL)
        facts = cursor.fetchone()
        access_policy.verify_session(rule, facts, admin=admin)
        # При одинаковых имени БД и логине подмена одного кластера должна блокировать сеанс.
        other = replace(rule, installation=str(int(rule.installation) + 1))
        try:
            access_policy.verify_session(other, facts, admin=admin)
        except access_policy.PolicyError:
            pass
        else:
            raise AssertionError("Подмена кластера не обнаружена")
        cursor.execute("""
            SELECT has_database_privilege('airflow', 'CONNECT'),
                   has_database_privilege(current_database(), 'TEMPORARY'),
                   pg_has_role('etl_owner', 'USAGE'), pg_has_role('etl_owner', 'SET'),
                   EXISTS (SELECT FROM pg_foreign_server WHERE has_server_privilege(oid, 'USAGE'))
        """)
        if rule.role_mode == "single":
            assert rule.database == "dwh" and rule.conn_id == rule.admin_conn_id == "pg_dwh_dev"
            assert cursor.fetchone() == (False, True, False, False, True)
            cursor.execute("""
                SELECT role_mode, owner_role, runner_role, session_user, current_user
                FROM etl.core_version
            """)
            assert cursor.fetchall() == [("single", "airflow_fdw", "airflow_fdw", "airflow_fdw", "airflow_fdw")]
            cursor.execute("SELECT * FROM etl.table_config LIMIT 0")
            return
        assert cursor.fetchone() == (False, False, False, admin, False)
        cursor.execute("""
            SELECT proname FROM pg_proc WHERE pronamespace='etl'::regnamespace
                AND has_function_privilege(oid, 'EXECUTE') ORDER BY proname
        """)
        expected = [] if admin else ["load", "log_load_error", "retention", "retention_batch"]
        assert [row[0] for row in cursor] == expected
        if admin:
            cursor.execute("SET LOCAL ROLE etl_owner")
            cursor.execute("SELECT * FROM etl.table_config LIMIT 0")
        else:
            cursor.execute("""
                SELECT EXISTS (SELECT FROM pg_class c WHERE c.relkind IN ('r','v','f')
                    AND (c.relnamespace='etl'::regnamespace OR c.relkind='f')
                    AND has_any_column_privilege(c.oid,'SELECT,INSERT,UPDATE,REFERENCES'))
            """)
            assert not cursor.fetchone()[0]


def main():
    """Проверяет общий Python, metastore и три сеанса выбранной роли DEV. Ошибка прерывает проверку."""
    if not __debug__ or sys.argv[1:] not in (["admin"], ["runner"]):
        raise SystemExit("Запускайте через tests/integration/lab.py")
    admin = sys.argv[1] == "admin"
    assert sys.version_info[:3] == (3, 12, 4), sys.version
    assert conf.get("core", "executor") == "LocalExecutor"
    expected = {
        "apache-airflow": "2.9.3", "apache-airflow-providers-postgres": "5.11.2",
        "psycopg2-binary": "2.9.9", "pglast": "7.25", "PyYAML": "6.0.1",
        "croniter": "2.0.5", "SQLAlchemy": "1.4.52",
    }
    packages = {name: version(name) for name in expected}
    assert packages == expected, packages
    from pglast import parse_sql
    from ora_pg_etl.core import runtime
    from ora_pg_etl.core.admin import _database
    from ora_pg_etl.core.scripts import check_db

    assert runtime.admin_python() == sys.executable
    assert parse_sql("SELECT 1") and callable(check_db.check_registered)
    assert callable(_database("check").run_groups)
    env = Variable.get("environment")
    assert env == "DEV"
    rules = access_policy.load_policy(Path("/opt/airflow/dags/ora_pg_etl/policy.json"))
    active = [rule for rule in rules if rule.env == env]
    assert {(r.project, r.database) for r in active} == {
        ("crm", "dwh"), ("billing", "dwh"), ("billing", "analytics")
    }
    try:
        with settings.engine.connect() as metadata:
            row = metadata.execute(text("""
                SELECT current_database(), current_user, has_database_privilege('dwh', 'CONNECT'),
                       has_database_privilege('analytics', 'CONNECT')
            """)).one()
            assert tuple(row) == ("airflow", "airflow", False, False)
        # Проверяем также недоступность второй схемы подключений dwh.
        backend = LabBackend()
        modes = {r.role_mode for r in active if r.database == "dwh"}
        assert modes in ({"single"}, {"split"})
        assert all(r.role_mode == "split" for r in active if r.database == "analytics")
        inactive = (["pg_dwh_dev"] if modes == {"split"} else
                    [f"pg_{alias}_dev{suffix}" for alias in ("crm", "billing", "odd")
                     for suffix in ("", "_admin")])
        assert not any(backend.get_conn_value(name) for name in inactive)
        for rule in active:
            _check_session(rule, admin)
    except Exception:
        raise RuntimeError("Проверьте установку PostgreSQL и права подключений стенда") from None
    print(sys.argv[1], sys.executable, sys.version.split()[0], packages, env, "сеансов", len(active))


if __name__ == "__main__":
    main()
