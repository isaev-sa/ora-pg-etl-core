"""Airflow DAG для ночной очистки приёмников PostgreSQL."""

from pathlib import Path

from ora_pg_etl.core.retention import build_retention


dag = build_retention(Path(__file__).resolve().parents[2])
