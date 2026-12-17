"""Посторонний проект для проверки общего Airflow на одноразовом стенде."""

from datetime import datetime, timezone

from airflow import DAG
from airflow.hooks.base import BaseHook
from airflow.models import Variable
from airflow.operators.python import PythonOperator


def check_reporting():
    """Прерывает задачу, если подключение или переменные проекта изменились."""
    if (Variable.get("environment") != "DEV" or Variable.get("reporting_sample") != "reports"
            or BaseHook.get_connection("reporting_sample").host != "reports.invalid"):
        raise RuntimeError("Нарушены настройки соседнего проекта")


with DAG("reporting_sample", schedule=None, catchup=False, is_paused_upon_creation=True,
         start_date=datetime(2025, 1, 1, tzinfo=timezone.utc)) as dag:
    PythonOperator(task_id="check", python_callable=check_reporting)
