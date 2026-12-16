"""Диагностика Airflow внутри контейнера Р10. Вывод только из белого списка."""

from contextlib import closing
from importlib.metadata import version
from importlib.util import find_spec
import json
import os
import sys
from zoneinfo import ZoneInfo

from airflow.configuration import conf

_ROLES = {
    "crm": ("dwh", "r10_crm", "r10_crm_admin"),
    "billing": ("dwh", "r10_billing", "r10_billing_admin"),
    "analytics": ("analytics", "r10_analytics", "r10_analytics_admin"),
    "odd": ("dwh", "R10 odd@:#?", "R10 odd@:#? admin"),
}


def connection_ids(admin: bool) -> list[str]:
    """Даёт разрешённые идентификаторы для выбранного типа задачи тестовой среды."""
    env = os.environ["R10_ENV"]
    if env not in ("dev", "stage", "prod"):
        raise ValueError("Неизвестная среда стенда")
    suffix = "_admin" if admin else ""
    return [f"pg_{alias}_{env}{suffix}" for alias in _ROLES]


def inspect_environment(process: str) -> dict:
    """Возвращает безопасную сводку. При отсутствии нужных зависимостей прерывает пробу."""
    if not __debug__:
        raise RuntimeError("Проверки требуют Python без оптимизации")
    packages = [
        "apache-airflow", "apache-airflow-providers-postgres", "PyYAML",
        "croniter", "psycopg2-binary", "tzdata",
    ]
    if process == "admin":
        if find_spec("pglast") is None:
            raise RuntimeError("Недоступна полная проверка: отсутствует pglast")
        packages.append("pglast")
        from pglast import parse_sql
        from importlib import import_module

        assert parse_sql("SELECT 1")
        for module in ("apply_config", "check_db", "generate_ddl", "pushdown"):
            import_module("etl.scripts." + module)
        assert version("psycopg2-binary") == "2.9.13" and version("pglast") == "7.25"
    else:
        assert find_spec("pglast") is None
        assert version("psycopg2-binary") == "2.9.9"
    assert sys.version_info[:2] == (3, 11)
    assert version("apache-airflow") == "2.9.3"
    assert version("apache-airflow-providers-postgres") == "5.11.2"
    executor = conf.get("core", "executor")
    assert executor == "LocalExecutor"
    return {
        "process": process, "python": sys.version.split()[0], "executor": executor,
        "zones": [str(ZoneInfo(zone)) for zone in ("UTC", "Europe/Moscow")],
        "versions": {name: version(name) for name in packages},
    }


def _check_session(conn_id, role_spec, admin):
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    from psycopg2 import errors, sql

    database, runner_role, admin_role = role_spec
    role = admin_role if admin else runner_role
    installation = f"r10-{os.environ['R10_ENV']}-{database}"
    with closing(PostgresHook(postgres_conn_id=conn_id).get_conn()) as session, session.cursor() as cursor:
        cursor.execute("""
            SELECT current_database(), session_user, current_user,
                   pg_catalog.shobj_description(oid, 'pg_database')
            FROM pg_catalog.pg_database WHERE datname = current_database()
        """)
        if cursor.fetchone() != (database, role, role, installation):
            raise ValueError("Несовпадение установки, БД или роли")
        cursor.execute("""
            SELECT has_database_privilege('airflow', 'CONNECT'),
                   has_database_privilege(current_database(), 'TEMPORARY'),
                   pg_has_role('etl_owner', 'USAGE'),
                   pg_has_role('etl_owner', 'SET'),
                   EXISTS (SELECT FROM pg_foreign_server WHERE has_server_privilege(oid, 'USAGE'))
        """)
        assert cursor.fetchone() == (False, False, False, admin, False)
        if admin:
            from etl.scripts.config_db import assume_owner

            cursor.execute("""
                SELECT EXISTS (SELECT FROM pg_proc
                               WHERE pronamespace='etl'::regnamespace AND has_function_privilege(oid, 'EXECUTE'))
            """)
            assert cursor.fetchone() == (False,)
            assume_owner(cursor)
            cursor.execute("SELECT * FROM etl.table_config LIMIT 0")
            cursor.execute("SELECT current_user, session_user")
            assert cursor.fetchone() == ("etl_owner", role)
            session.rollback()
            cursor.execute("SELECT current_user")
            assert cursor.fetchone() == (role,)
        else:
            cursor.execute("""
                SELECT proname FROM pg_proc
                WHERE pronamespace='etl'::regnamespace AND has_function_privilege(oid, 'EXECUTE')
                ORDER BY proname
            """)
            assert [r[0] for r in cursor] == ["load", "log_load_error", "retention", "retention_batch"]
            denied = [("etl", name) for name in ("table_config", "table_state", "row_state", "run_log")]
            if database == "dwh":
                denied += [("oracle_crm", "clients"), ("oracle_crm", "results"),
                           ("oracle_billing", "clients"), ("oracle_billing", "balances")]
            else:
                denied.append(("oracle_billing", "payments"))
            for schema, name in denied:
                try:
                    cursor.execute(sql.SQL("SELECT * FROM {} LIMIT 0").format(sql.Identifier(schema, name)))
                except errors.InsufficientPrivilege:
                    session.rollback()
                else:
                    raise AssertionError("Прямой доступ runner")


def run_probe(connection_ids_to_check, admin=False):
    """Проверяет фактические сеансы через PostgresHook. Скрывает детали ошибок подключения."""
    from airflow import settings
    from sqlalchemy import text

    report = inspect_environment("admin" if admin else "runner")
    if connection_ids_to_check != connection_ids(admin):
        raise ValueError("Подмена идентификаторов")
    try:
        with settings.engine.connect() as metadata:
            row = metadata.execute(text("""
                SELECT current_database(), current_user, has_database_privilege('dwh', 'CONNECT'),
                       has_database_privilege('analytics', 'CONNECT')
            """)).one()
            assert tuple(row) == ("airflow", "airflow", False, False)
        for conn_id, roles in zip(connection_ids_to_check, _ROLES.values(), strict=True):
            _check_session(conn_id, roles, admin)
    except Exception:
        raise RuntimeError("Неверное подключение или права стенда") from None
    report["verified_sessions"] = len(connection_ids_to_check)
    print("R10_04", json.dumps(report, sort_keys=True))
