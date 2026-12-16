"""Airflow DAG для ручного администрирования потоков."""

from pathlib import Path

from ora_pg_etl.core.admin import build_admin


dag = build_admin(Path(__file__).resolve().parents[2])
