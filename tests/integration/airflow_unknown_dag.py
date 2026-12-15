"""DAG только для изолированного scheduler Р9.4. Точку обрыва задаёт стенд."""

from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from unittest.mock import Mock, patch

from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.providers.postgres.hooks.postgres import PostgresHook

from dags.etl_load import UncertainLoad, execute_load, load_task
from dags.etl_reconcile import marker
from etl.scripts.config import load_config


def probe(*, dag_run, ti, flow_id, profile, base_direction, postgres_conn_id):
    """Вызывает общий исполнитель. Имитирует потерю связи только у первой сессии out."""
    case = Path("/tmp/r94.case").read_text().strip()
    get_conn = PostgresHook.get_conn
    events = []

    def connect(hook):
        if events:
            assert hook.conn.closed
            events.append("log")
            if case == "no_log":
                raise ConnectionError("test journal unavailable")
            return get_conn(hook)

        conn = get_conn(hook)
        events.append("connect")
        if dag_run.dag_id != "lab_r94_out":
            return conn

        def disconnect():
            current = marker("dev", flow_id)
            assert current["run_id"] == dag_run.run_id and current["try_number"] == ti.try_number
            events.append("commit")
            if case == "before":
                conn.close()
            else:
                conn.commit()
            raise ConnectionError("test lost COMMIT response")

        return Mock(wraps=conn, commit=disconnect)

    try:
        with patch.object(PostgresHook, "get_conn", connect):
            execute_load(flow_id=flow_id, profile=profile, base_direction=base_direction,
                         postgres_conn_id=postgres_conn_id, dag_run=dag_run, ti=ti)
        events.append("ok")
    except AirflowFailException as exc:
        if isinstance(exc.__cause__, UncertainLoad):
            error = exc.__cause__.__cause__
            assert str(error) == "test lost COMMIT response"
            if case == "no_log":
                assert "Запись unknown в etl.run_log не подтверждена" in error.__notes__[0]
            events.append("unknown")
        else:
            assert "требуется сверка предыдущей попытки" in str(exc)
            events.append("blocked")
        raise
    finally:
        with Path("/tmp/r94.trace").open("a") as trace:
            print(json.dumps([dag_run.dag_id, dag_run.run_id, ti.try_number, events]), file=trace)


flows = {flow.table.id: flow for flow in load_config("dev")}
for name, flow in (("out", "out"), ("in", "in"), ("resume", "out")):
    with DAG(f"lab_r94_{name}", start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
             schedule=timedelta(seconds=20) if name == "out" else None,
             max_active_runs=1, catchup=False, is_paused_upon_creation=True):
        task = load_task(flows[flow])
        assert task.retries == 2 and not task.do_xcom_push and __debug__
        task.python_callable = probe
