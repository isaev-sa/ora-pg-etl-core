"""Проверка исполнителя и его подключений из lab.py внутри контейнера Airflow."""

from contextlib import closing
from importlib.metadata import version
from importlib.util import find_spec
from pathlib import Path
import sys

from airflow import settings
from airflow.configuration import conf
from airflow.models import Variable
from airflow.providers.postgres.hooks.postgres import PostgresHook
from sqlalchemy import text

from ora_pg_etl.core.scripts import access_policy


def _check_session(rule, admin):
    # Адрес, реквизиты и исходные ошибки подключения не попадают в отчёт.
    name = rule.admin_conn_id if admin else rule.conn_id
    hook = PostgresHook(postgres_conn_id=name)
    with closing(hook.get_conn()) as connection, connection.cursor() as cursor:
        connection.set_session(readonly=True)
        cursor.execute(access_policy.SESSION_SQL)
        access_policy.verify_session(rule, cursor.fetchone(), admin=admin)
        cursor.execute("""
            SELECT has_database_privilege('airflow', 'CONNECT'),
                   has_database_privilege(current_database(), 'TEMPORARY'),
                   pg_has_role('etl_owner', 'USAGE'), pg_has_role('etl_owner', 'SET'),
                   EXISTS (SELECT FROM pg_foreign_server WHERE has_server_privilege(oid, 'USAGE'))
        """)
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
    """Проверяет версии, изоляцию Python, metastore и три сеанса DEV. При ошибке прерывает проверку."""
    if not __debug__ or sys.argv[1:] not in (["admin"], ["runner"]):
        raise SystemExit("Запускайте через tests/integration/lab.py")
    admin = sys.argv[1] == "admin"
    assert sys.version_info[:2] == (3, 11)
    assert version("apache-airflow") == "2.9.3" and conf.get("core", "executor") == "LocalExecutor"
    assert (find_spec("pglast") is not None) == admin
    if admin:
        from pglast import parse_sql
        from ora_pg_etl.core.scripts import check_db

        assert parse_sql("SELECT 1") and callable(check_db.check_registered)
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
        for rule in active:
            _check_session(rule, admin)
    except Exception:
        raise RuntimeError("Проверьте установку PostgreSQL и права подключений стенда") from None
    print(sys.argv[1], sys.version.split()[0], "Airflow", version("apache-airflow"),
          "psycopg2", version("psycopg2-binary"), "pglast", version("pglast") if admin else "нет",
          env, "сеансов", len(active))


if __name__ == "__main__":
    main()
