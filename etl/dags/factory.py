"""Рабочие DAG загрузки из общего комплекта YAML в контейнере Airflow."""

import os

from airflow import DAG
from airflow.timetables.trigger import CronTriggerTimetable
import pendulum

from dags.etl_load import load_task
from etl.scripts.config import load_config


def _load_dags():
    flows = load_config(os.environ["ETL_ENV"])
    dags = {}
    for flow in sorted(flows, key=lambda item: item.table.id):
        if not flow.table.enabled:
            continue
        plan = flow.planning
        with DAG(
            dag_id="etl_load_" + flow.table.id,
            schedule=CronTriggerTimetable(plan.schedule, timezone=plan.timezone),
            start_date=pendulum.datetime(2025, 1, 1, tz=plan.timezone),
            max_active_runs=1,
            catchup=False,
            is_paused_upon_creation=True,
            auto_register=False,
        ) as dag:
            load_task(flow)
        dags[dag.dag_id] = dag
    return dags


# Публикуем в DagBag только готовый набор, без регистрации по выходу из каждого with.
globals().update(_load_dags())
