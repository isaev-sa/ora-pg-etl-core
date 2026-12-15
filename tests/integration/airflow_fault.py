"""Общая проба Р9.4 и Р9.7. Подключается только в тестовом контейнере."""

import json
from pathlib import Path
from unittest.mock import Mock, patch


# В Р9.7 файл монтируется как airflow_local_settings.
__all__ = ["task_policy"]


def task_policy(task):
    """Только во время опыта Д7 оборачивает рабочую задачу out при разборе DAG."""
    if task.dag_id == "etl_load_out" and Path("/tmp/r94.case").is_file():
        from dags.etl_load import execute_load

        assert task.task_id == "load" and task.python_callable is execute_load
        task.python_callable = probe


def probe(*, dag_run, ti, flow_id, profile, base_direction, postgres_conn_id):
    """Вызывает общий исполнитель. Имитирует потерю связи только у первой сессии out."""
    from airflow.exceptions import AirflowFailException
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    from dags.etl_load import UncertainLoad, execute_load
    from dags.etl_reconcile import marker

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
        if dag_run.dag_id not in ("lab_r94_out", "etl_load_out"):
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
