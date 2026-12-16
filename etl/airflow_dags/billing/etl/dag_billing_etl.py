"""Airflow DAG для потоков проекта Billing."""

from pathlib import Path

from ora_pg_etl.core.factory import build_project_dags


globals().update(build_project_dags(Path(__file__)))
