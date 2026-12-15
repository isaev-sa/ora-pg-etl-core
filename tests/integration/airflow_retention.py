"""Р9.6. Проверки внутри Airflow на отдельном стенде retention_dag.py."""

import os
import sys
import time
from unittest.mock import patch

from airflow.models import DagBag, DagModel
from airflow.models.serialized_dag import SerializedDagModel
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.serialization.serialized_objects import SerializedDAG
from airflow.timetables.trigger import CronTriggerTimetable
import pendulum

from dags.etl_retention import execute_retention
from lab_secrets import LabBackend


DAG = "etl_retention"
FLOWS = {"in_retention": ("lab", "0 * * * *"), "in_retention_full": ("r96_full", "0 7 * * *")}


def _inspect(dag, flows):
    assert dag.is_paused_upon_creation and dag.max_active_runs == 1 and not dag.catchup
    assert dag.timezone.name == "Europe/Moscow"
    assert dag.start_date == pendulum.datetime(2025, 1, 1, tz="Europe/Moscow")
    assert isinstance(dag.timetable, CronTriggerTimetable)
    assert dag.timetable.serialize() == dict(expression="0 3 * * *", timezone="Europe/Moscow", interval=0)
    assert dag.task_ids == ["clean_" + flow for flow in flows]
    for task, flow in zip(dag.tasks, flows, strict=True):
        assert not task.upstream_task_ids and not task.do_xcom_push and task.retries == 0
        assert task.op_kwargs == dict(flow_id=flow, postgres_conn_id=FLOWS[flow][0])


def _discover(stage):
    start = pendulum.now("UTC")
    bag = DagBag(include_examples=False)
    assert not bag.import_errors, bag.import_errors
    expected = {"etl_load_in", "etl_load_out"}
    if stage == "dev":
        assert set(bag.dag_ids) == expected
        print("dev without retention")
        return
    flows = list(FLOWS) if stage == "both" else ["in_retention"]
    expected.update((DAG, "etl_load_in_event", "etl_load_in_state"))
    for flow in flows:
        name = "etl_load_" + flow
        expected.add(name)
        load = bag.dags[name]
        conn, cron = FLOWS[flow]
        assert load.timetable.serialize() == dict(expression=cron, timezone="UTC", interval=0)
        assert load.get_task("load").op_kwargs["postgres_conn_id"] == conn
    assert set(bag.dag_ids) == expected
    dag = bag.dags[DAG]
    for task in dag.tasks:
        assert isinstance(task, PythonOperator) and task.python_callable is execute_retention
    _inspect(dag, flows)
    _inspect(SerializedDAG.from_json(SerializedDAG.to_json(dag)), flows)

    deadline = time.monotonic() + 85
    while time.monotonic() < deadline:
        row = DagModel.get_current(DAG)
        stored = SerializedDagModel.get_dag(DAG)
        if (row and row.is_active and row.last_parsed_time and row.last_parsed_time >= start
                and stored and stored.task_ids == dag.task_ids):
            assert row.is_paused
            _inspect(stored, flows)
            print("serialized", row.last_parsed_time, stored.task_ids, stored.timetable.serialize())
            return
        time.sleep(1)
    raise TimeoutError(f"Нет ожидаемой версии {DAG} в метаданных")


def _run(stage):
    dag = DagBag(include_examples=False).dags[DAG]
    opened = []
    connect = PostgresHook.get_conn

    def runner(hook):
        conn = connect(hook)
        opened.append((hook.postgres_conn_id, conn.info.user, conn))
        return conn

    # Алиас тестового lab существует только в этом процессе. Реквизиты не пишем в metastore.
    with patch.dict(os.environ, AIRFLOW_CONN_R96_FULL=LabBackend().get_conn_value("lab")), \
            patch.object(PostgresHook, "get_conn", runner):
        run = dag.test(run_conf={"flow_id": "ignored", "postgres_conn_id": "ignored"})
    expected = "failed" if stage == "failure" else "success"
    assert run.run_type == "manual" and run.state == expected, run
    tasks = {task.task_id: task.state for task in run.get_task_instances()}
    assert tasks == {name: expected for name in dag.task_ids}, tasks
    connections = sorted(name for name, _, _ in opened)
    assert connections == (["lab", "r96_full"] if stage == "shared" else ["lab"])
    assert all(user == os.environ["ETL_RUNNER"] and conn.closed for _, user, conn in opened)
    print("manual", run.run_id, run.state, tasks, connections)


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Проверки требуют Python без оптимизации")
    mode = sys.argv[1]
    if mode in ("dev", "one", "both"):
        _discover(mode)
    else:
        _run(mode)
