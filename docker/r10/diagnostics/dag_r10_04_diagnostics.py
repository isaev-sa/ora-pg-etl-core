"""Airflow DAG только для тестового Compose Р10."""

import json
import os
from datetime import datetime, timezone

from airflow import DAG
from airflow.operators.python import ExternalPythonOperator, PythonOperator

from r10_04_probe import connection_ids, inspect_environment, run_probe


def probe_admin(connection_ids):
    """Проверяет CLI и доступ по ID в выделенном Python. Ошибка прерывает задачу."""
    # ExternalPythonOperator переносит исходный код функции без её globals.
    from r10_04_probe import run_probe

    run_probe(connection_ids, admin=True)


with DAG(
    "r10_04_diagnostics",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    doc_md=json.dumps(inspect_environment("parser"), sort_keys=True),
) as dag:
    PythonOperator(
        task_id="runner", python_callable=run_probe,
        op_args=[connection_ids(admin=False)], do_xcom_push=False,
    )
    ExternalPythonOperator(
        task_id="admin", python_callable=probe_admin,
        python=os.environ.get("R10_ADMIN_PYTHON", "/opt/airflow/admin/bin/python"),
        op_args=[connection_ids(admin=True)], do_xcom_push=False,
    )
