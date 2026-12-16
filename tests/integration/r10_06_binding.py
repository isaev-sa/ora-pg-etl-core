"""Р10.06. Только одноразовый контейнер с отдельной SQLite, без scheduler и ETL."""

import os
from pathlib import Path
import sys

from airflow import DAG, settings
from airflow.models import DagRun, TaskInstance
from airflow.operators.python import PythonOperator
from airflow.serialization.serialized_objects import SerializedDAG
from airflow.timetables.base import DataInterval
from airflow.utils.session import create_session
from airflow.utils.state import DagRunState
from airflow.utils.types import DagRunType
import pendulum
from sqlalchemy import inspect


ROOT = Path.cwd() / "dags"
CONFIG = ROOT / "crm/etl/config"
RUN_ID = "manual__r10_06"


def _task(dag_run):
    from ora_pg_etl.core.runtime import check_load

    route = check_load("crm", "crm__clients", CONFIG, run_id=dag_run.run_id)
    assert route.grant.rule.env == "DEV"
    print("R10.06 worker DEV accepted")


def _dag():
    from ora_pg_etl.core.runtime import parse_flow

    parsed = parse_flow("crm", "crm__clients", CONFIG)
    with DAG(parsed.flow.dag_id, schedule=None, start_date=pendulum.datetime(2025, 1, 1)) as dag:
        PythonOperator(task_id="load", python_callable=_task, do_xcom_push=False,
                       task_display_name=parsed.binding.task_display_name("load"))
    return dag


def _create():
    from etl.scripts.catalog import compile_catalog

    result = compile_catalog("tests/fixtures/r10/02/shared", "tests/fixtures/r10/03/policy.json", ROOT)
    assert not result.errors
    from ora_pg_etl.core.runtime import Binding

    # Максимум ID потока по ограничению на разрешение DAG в 02.
    task_id = "clean_" + "crm__" + "x" * 237
    display = Binding("STAGE", result.version).task_display_name(task_id)
    columns = inspect(settings.engine).get_columns("task_instance")
    limit = next(c["type"].length for c in columns if c["name"] == "task_display_name")
    assert len(display) <= limit
    print("R10.06 longest display", len(display), "column", limit)
    dag = SerializedDAG.from_json(SerializedDAG.to_json(_dag()))
    now = pendulum.now("UTC")
    with create_session() as session:
        dag.create_dagrun(run_id=RUN_ID, run_type=DagRunType.MANUAL, execution_date=now,
                          state=DagRunState.QUEUED, data_interval=DataInterval.exact(now), session=session)
        assert session.query(TaskInstance).one().task_display_name == dag.tasks[0].task_display_name
    print("R10.06 serialized DEV queued")


def _worker():
    from ora_pg_etl.core.runtime import ConfigError, check_load

    dag = _dag()
    with create_session() as session:
        run = session.query(DagRun).one()
        run.dag = SerializedDAG.from_json(SerializedDAG.to_json(dag))
        run.verify_integrity(session=session)
        ti = session.query(TaskInstance).one()
        ti.refresh_from_task(dag.tasks[0])
        assert " [DEV " in ti.task_display_name
    if os.environ["AIRFLOW_VAR_ENVIRONMENT"] == "PROD":
        assert " [PROD " in dag.tasks[0].task_display_name
        try:
            check_load("crm", "crm__clients", CONFIG, run_id=RUN_ID)
        except ConfigError as exc:
            assert "DagRun" in str(exc)
            print("R10.06 worker PROD rejected")
        else:
            raise AssertionError("Задача другой среды получила маршрут")
    else:
        ti.run(ignore_all_deps=True)


if __name__ == "__main__":
    if not __debug__ or settings.engine.url.get_backend_name() != "sqlite" or Path.cwd() != Path("/tmp/r10-06"):
        raise RuntimeError("Требуется тестовый контейнер из протокола 06")
    {"create": _create, "worker": _worker}[sys.argv[1]]()
