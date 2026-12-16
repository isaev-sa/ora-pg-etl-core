"""Airflow DAG автоматической регистрации потоков."""

from pathlib import Path

from ora_pg_etl.core.sync import build_sync

dag = build_sync(Path(__file__).resolve().parents[2])
