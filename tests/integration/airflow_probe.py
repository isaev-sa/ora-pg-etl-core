"""Проверка демонстрационного комплекта Р9.1 внутри контейнера Airflow без DML."""

from contextlib import closing
from importlib.metadata import version
import os
import sys
from zoneinfo import ZoneInfo

from airflow import settings
from airflow.configuration import conf
from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2 import errors, sql
from sqlalchemy import text

from etl.scripts.config import load_config


def check_config():
    """Проверяет штатные базу и dev, показывает расписания выбранного окружения."""
    base = load_config()
    dev = load_config("dev")
    assert len(base) == len(dev) == 12 and not any(f.table.enabled for f in base)
    assert {f.table.id: f.planning.postgres_conn_id for f in dev if f.table.enabled} == {
        "in": "lab", "out": "lab",
    }
    env = os.environ["ETL_ENV"]
    selected = load_config(env)
    print("base 0/12, dev 2/12, selected", env,
          [(f.table.id, f.planning.schedule, f.planning.timezone, f.planning.postgres_conn_id)
           for f in selected if f.table.enabled])


def check_connections():
    """Сверяет реальные сессии и требует SQLSTATE 42501 при прямом чтении через Hook."""
    runner = os.environ["ETL_RUNNER"]
    assert runner not in (os.environ["AF_USER"], os.environ["ETL_OWNER"])
    with settings.engine.connect() as metadata:
        identity = metadata.execute(text("SELECT current_database(), current_user")).one()
        assert tuple(identity) == ("airflow", os.environ["AF_USER"]), identity
        print("metadata", tuple(identity))

    hook = PostgresHook(postgres_conn_id="lab")
    with closing(hook.get_conn()) as connection, connection.cursor() as cursor:
        cursor.execute("SELECT current_database(), session_user, current_user, "
                       "current_setting('transaction_isolation')")
        identity = cursor.fetchone()
        assert identity == ("lab", runner, runner, "read committed"), identity
        print("lab", identity)
        for schema, table in [
            ("etl", "table_config"), ("etl", "table_state"), ("etl", "row_state"),
            ("etl", "run_log"), (os.environ["READ_SCHEMA"], "catalog_src"),
            (os.environ["WRITE_SCHEMA"], "catalog_dst"),
        ]:
            try:
                cursor.execute(sql.SQL("SELECT * FROM {} LIMIT 0").format(sql.Identifier(schema, table)))
            except errors.InsufficientPrivilege:
                connection.rollback()
                print("42501", schema, table)
            else:
                raise AssertionError(f"runner читает {schema}.{table}")


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Проверки требуют Python без оптимизации")
    assert sys.version_info[:2] == (3, 11) and version("apache-airflow") == "2.9.3"
    assert conf.get("core", "executor") == "LocalExecutor"
    print(sys.version.split()[0], "LocalExecutor", ZoneInfo("Europe/Moscow"), ZoneInfo("UTC"))
    for name in ("apache-airflow", "apache-airflow-providers-postgres", "psycopg2-binary",
                 "PyYAML", "croniter", "tzdata"):
        print(name, version(name))
    check_config()
    check_connections()
