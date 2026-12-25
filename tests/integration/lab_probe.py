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

from ora_pg_etl.core.scripts import routes


def _check_session(conn_id):
    # Адрес, реквизиты и исходные ошибки подключения не попадают в отчёт.
    hook = PostgresHook(postgres_conn_id=conn_id)
    with closing(hook.get_conn()) as connection, connection.cursor() as cursor:
        connection.set_session(readonly=True)
        cursor.execute(routes.SESSION_SQL)
        facts = cursor.fetchone()
        routes.verify_session(facts)
        routes.verify_owner(cursor, facts[0])
        cursor.execute("""
            SELECT has_database_privilege('airflow', 'CONNECT'),
                   has_database_privilege(current_database(), 'TEMPORARY'),
                   EXISTS (SELECT FROM pg_foreign_server WHERE has_server_privilege(oid, 'USAGE')),
                   has_function_privilege('public.oracle_execute(name,text)', 'EXECUTE')
        """)
        assert cursor.fetchone() == (False, True, True, False)
        cursor.execute("SELECT * FROM etl.table_config LIMIT 0")


def main():
    """Проверяет общий Python, metastore и три сеанса выбранной роли DEV. Ошибка прерывает проверку."""
    if not __debug__ or sys.argv[1:]:
        raise SystemExit("Запускайте через tests/integration/lab.py")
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
    active = {(flow.project, flow.postgres, flow.planning.postgres_conn_id)
              for flow in runtime.parse_projects(Path("/opt/airflow/dags")).flows}
    assert active == {("crm", "dwh", "pg_dwh_dev"), ("billing", "dwh", "pg_dwh_dev"),
                      ("billing", "analytics", "pg_analytics_dev")}
    try:
        with settings.engine.connect() as metadata:
            row = metadata.execute(text("""
                SELECT current_database(), current_user, has_database_privilege('dwh', 'CONNECT'),
                       has_database_privilege('analytics', 'CONNECT')
            """)).one()
            assert tuple(row) == ("airflow", "airflow", False, False)
        backend = LabBackend()
        assert not any(backend.get_conn_value(name) for name in
                       ("pg_crm_dev", "pg_billing_dev", "pg_analytics_dev_admin"))
        for _, _, conn_id in active:
            _check_session(conn_id)
    except Exception:
        raise RuntimeError("Проверьте установку PostgreSQL и права подключений стенда") from None
    print(sys.executable, sys.version.split()[0], packages, env, "сеансов", len(active))


if __name__ == "__main__":
    main()
