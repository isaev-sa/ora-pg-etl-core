"""Р9.7. Сверка свежего DagBag и метаданных scheduler внутри Airflow."""

import json
import sys
import time

from airflow import settings
from airflow.models import DagBag, DagModel
from airflow.models.serialized_dag import SerializedDagModel
from airflow.timetables.trigger import CronTriggerTimetable
import pendulum

from dags.etl_load import execute_load
from dags.etl_retention import execute_retention


def _inspect(dag, expected):
    assert dag.fileloc == "/opt/airflow/dags/factory.py"
    assert dag.is_paused_upon_creation and not dag.catchup and dag.max_active_runs == 1
    assert isinstance(dag.timetable, CronTriggerTimetable)
    cron, zone, kwargs = expected
    assert dag.timetable.serialize() == dict(expression=cron, timezone=zone, interval=0)
    assert dag.timezone.name == zone
    clean = dag.dag_id == "etl_retention"
    task, = dag.tasks
    assert task.task_id == ("clean_in_retention" if clean else "load")
    assert task.retries == (0 if clean else 2) and not task.do_xcom_push
    assert task.op_kwargs == kwargs, task.op_kwargs


def discover(expected):
    """Ждёт разбора после смены YAML. При таймауте показывает последние cron и паузы."""
    start = pendulum.now("UTC")
    bag = DagBag(include_examples=False)
    assert not bag.import_errors and set(bag.dag_ids) == expected.keys(), bag.import_errors
    for name, dag in bag.dags.items():
        _inspect(dag, expected[name])
        assert dag.tasks[0].python_callable is (execute_retention if name == "etl_retention" else execute_load)

    deadline = time.monotonic() + 100
    while time.monotonic() < deadline:
        with settings.Session() as session:
            rows = session.query(DagModel).filter(DagModel.is_active).all()
            assert all(row.is_paused for row in rows)
            fresh = {row.dag_id for row in rows if row.last_parsed_time and row.last_parsed_time >= start}
            diag = [(row.dag_id, str(row.last_parsed_time), str(row.next_dagrun)) for row in rows]
            if fresh == expected.keys():
                dags = {name: SerializedDagModel.get_dag(name, session=session) for name in fresh}
                try:
                    for name, dag in dags.items():
                        assert dag
                        _inspect(dag, expected[name])
                except AssertionError as exc:
                    diag.append(("serialized", name, str(exc), dag and dag.timetable.serialize()))
                else:
                    print("parsed", diag, "expected", expected)
                    return
        time.sleep(1)
    raise TimeoutError(f"Нет ожидаемой версии {expected}, получили {diag}")


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Проверки требуют Python без оптимизации")
    discover(json.loads(sys.argv[1]))
