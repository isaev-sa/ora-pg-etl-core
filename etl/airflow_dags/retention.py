"""Общий ночной DAG Р10. Регистрацию выполняет точка входа поставки."""

from functools import partial
from hashlib import sha256
import logging
from pathlib import Path
import re

from . import runtime

if __package__ == "etl.airflow_dags":
    from ..dags.etl_retention import execute_retention
    from ..scripts.access_policy import PolicyError
else:
    from .etl_retention import execute_retention
    from .scripts.access_policy import PolicyError


_DAG_ID = "ora_pg_etl_retention"
_ZONE = "Europe/Moscow"


def _clean(root, project, flow_id, *, run_id):
    route = runtime.check_retention(root, project, flow_id, run_id=run_id)
    try:
        execute_retention(
            flow_id=route.flow.table.id,
            postgres_conn_id=route.grant.rule.conn_id,
            check_session=partial(runtime.verify_runner, grant=route.grant),
        )
    except PolicyError:
        raise
    except Exception as exc:
        # Текст драйвера может содержать реквизиты подключения или данные строк.
        code = getattr(exc, "pgcode", None)
        reason = type(exc).__name__
        if isinstance(code, str) and re.fullmatch("[0-9A-Z]{5}", code):
            reason = f"SQLSTATE {code}"
        raise RuntimeError(f"Поток {flow_id}: очистка не подтверждена ({reason})") from None


def _report(root, task_id, errors, *, run_id):
    runtime.check_service(root, _DAG_ID, task_id, run_id)
    if errors:
        raise runtime.ConfigError("\n".join(errors))
    logging.getLogger(__name__).info("Нет включённых потоков с правилом хранения. Очистка не требуется.")


def _error_id(project):
    # Даже некорректное имя каталога проекта не должно ломать импорт всего DAG.
    if re.fullmatch(r"[A-Za-z0-9_.-]{1,244}", project):
        return "error_" + project
    return "invalid_project_" + sha256(project.encode()).hexdigest()


def build_retention(dags_root: str | Path):
    """Возвращает DAG очистки для среды Airflow, в том числе без целей.

    Ошибка среды или общего индекса вызывает ConfigError. Ошибки отдельных
    проектов дают независимые задачи, завершающие DagRun с ошибкой.
    """
    from airflow import DAG
    from airflow.operators.python import PythonOperator
    from airflow.timetables.trigger import CronTriggerTimetable
    import pendulum

    root = Path(dags_root).resolve()
    parsed = runtime.parse_projects(root)
    dag = DAG(
        dag_id=_DAG_ID,
        schedule=CronTriggerTimetable("0 3 * * *", timezone=_ZONE),
        start_date=pendulum.datetime(2025, 1, 1, tz=_ZONE),
        max_active_runs=1,
        catchup=False,
        is_paused_upon_creation=True,
        auto_register=False,
        tags=["etl"],
    )
    tasks = {}
    for project in parsed.projects:
        if project.errors:
            task_id = _error_id(project.project)
            tasks[task_id] = partial(_report, root, task_id, project.errors)
            continue
        # Каталог проверил профиль, направление, пару полей хранения и
        # единственного владельца по всем проектам, включая отключённых соседей.
        for flow in project.flows:
            if flow.table.enabled and flow.table.retention_col is not None:
                tasks[flow.retention_task_id] = partial(_clean, root, flow.project, flow.table.id)
    if not tasks:
        tasks["no_targets"] = partial(_report, root, "no_targets", ())

    # Путь и сообщения об ошибках не должны попасть в шаблоны Jinja op_kwargs.
    for task_id, action in sorted(tasks.items()):
        PythonOperator(
            dag=dag,
            task_id=task_id,
            task_display_name=parsed.binding.task_display_name(task_id),
            python_callable=action,
            retries=0,
            do_xcom_push=False,
        )
    return dag
