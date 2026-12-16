"""Независимые загрузки и общая ночная очистка по одному комплекту YAML."""

import os

from airflow import DAG
from airflow.timetables.trigger import CronTriggerTimetable
import pendulum

from dags.etl_load import load_task
from dags.etl_retention import retention_task
from etl.scripts.config import load_config


def _dag(name, cron, zone):
    return DAG(
        dag_id=name,
        schedule=CronTriggerTimetable(cron, timezone=zone),
        start_date=pendulum.datetime(2025, 1, 1, tz=zone),
        max_active_runs=1,
        catchup=False,
        is_paused_upon_creation=True,
        auto_register=False,
    )


def _build_dags():
    flows = load_config(os.environ["ETL_ENV"])
    dags = {}
    retention = []
    for flow in sorted(flows, key=lambda item: item.table.id):
        table = flow.table
        if not table.enabled:
            continue
        plan = flow.planning
        with _dag("etl_load_" + table.id, plan.schedule, plan.timezone) as dag:
            load_task(flow)
        dags[dag.dag_id] = dag
        if (table.direction == "oracle2pg" and table.profile in ("State-incremental", "State-full")
                and table.retention_col is not None and table.retention_interval is not None):
            retention.append(flow)

    if retention:
        with _dag("etl_retention", "0 3 * * *", "Europe/Moscow") as dag:
            for flow in retention:
                retention_task(flow)
        dags[dag.dag_id] = dag
    return dags


# Публикуем в DagBag только готовый набор, без регистрации по выходу из каждого with.
globals().update(_build_dags())
