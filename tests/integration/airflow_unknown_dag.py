"""DAG только для изолированного scheduler Р9.4. Точку обрыва задаёт стенд."""

from datetime import datetime, timedelta, timezone

from airflow import DAG

from airflow_fault import probe
from dags.etl_load import load_task
from etl.scripts.config import load_config


flows = {flow.table.id: flow for flow in load_config("dev")}
for name, flow in (("out", "out"), ("in", "in"), ("resume", "out")):
    with DAG(f"lab_r94_{name}", start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
             schedule=timedelta(seconds=20) if name == "out" else None,
             max_active_runs=1, catchup=False, is_paused_upon_creation=True):
        task = load_task(flows[flow])
        assert task.retries == 2 and not task.do_xcom_push and __debug__
        task.python_callable = probe
