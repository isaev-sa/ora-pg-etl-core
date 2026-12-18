"""Тестовая задача для §12.03 и §12.23. Загружается только через airflow tasks test."""

from contextlib import closing
from datetime import datetime, timezone
import os

import psycopg2
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook


def attempt(flow):
    """При ошибке CALL подтверждает откат и сохраняет исходное сообщение отдельно."""
    started = datetime.now(timezone.utc)
    conn_id = "pg_dwh_dev" if os.getenv("R12_MODE") == "single" else "pg_crm_dev"
    hook = PostgresHook(postgres_conn_id=conn_id)
    with closing(hook.get_conn()) as conn, conn.cursor() as cursor:
        try:
            cursor.execute("CALL etl.load(%s)", (flow,))
        except psycopg2.Error as exc:
            conn.rollback()
            hook.run(
                "CALL etl.log_load_error(%s, %s, 'error', %s)",
                parameters=(flow, started, str(exc)),
            )
            raise
        conn.commit()


with DAG("lab_rollback", start_date=datetime(2025, 1, 1, tzinfo=timezone.utc), schedule=None) as dag:
    for name in ("in_bad", "out_bad"):
        PythonOperator(task_id=name, python_callable=attempt, op_kwargs={"flow": name})
