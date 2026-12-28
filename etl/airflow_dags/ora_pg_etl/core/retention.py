"""Общий ночной DAG с независимым допуском каждой задачи очистки."""

from functools import partial
from hashlib import sha256
import logging
from pathlib import Path
import re

from . import runtime
from .etl_reconcile import marker
from .etl_retention import execute_retention
from .scripts.routes import RouteError


_DAG_ID = "ora_pg_etl_retention"
_ZONE = "Europe/Moscow"
_TARGETS = "targets"


def _run(binding, task_id, run_id):
    try:
        run, names = runtime._metadata(_DAG_ID, run_id)
    except Exception:
        raise runtime.ConfigError("Не удалось подтвердить DagRun очистки") from None
    if run.conf != {}:
        raise runtime.ConfigError("Очистка не принимает dag_run.conf")

    if _TARGETS in names:
        # Исходный запуск прежней поставки: позднее добавленная задача
        # не может получить допуск только за счёт нового снимка.
        targets = names[_TARGETS]
        valid = (isinstance(targets, str)
                 and re.fullmatch(rf"targets \[{binding.env} [0-9a-f]{{64}}\]", targets)
                 and names.get(task_id) == f"{binding.task_display_name(task_id)} {targets}")
    else:
        # Старый targets мог быть очищен отдельно. Его отсутствие не делает
        # сохранившиеся старые метки доказательством запуска новой поставки.
        valid = (run.snapshots and task_id in names
                 and all(label == _display_name(key) for key, label in names.items()))
    if not valid or not runtime.verifies_task(run, binding, task_id):
        raise runtime.ConfigError("Состав задач, среда или версия очистки не совпадают с исходным DagRun")
    return run


def _route(root, project, flow_id, run_id):
    from airflow.exceptions import AirflowSkipException

    snapshot = runtime.parse_projects(root)
    flow = next((f for f in snapshot.flows if f.project == project and f.table.id == flow_id), None)
    if flow is None or not flow.table.enabled or flow.table.retention_col is None:
        raise runtime.ConfigError("Нет действующего правила очистки")
    # При первом старте ночной DAG может опередить sync. Для ещё не
    # включённого владельца очистку пропускаем даже до первого допуска.
    try:
        pending = marker(snapshot.env, flow_id)
        active = runtime.active(flow.dag_id)
    except Exception:
        raise runtime.ConfigError("Не удалось проверить сверку и паузу загрузки") from None
    if pending is not None:
        raise runtime.ConfigError("Очистка запрещена до сверки загрузки")
    if not active:
        raise AirflowSkipException(f"Поток {flow_id} на паузе или неактивен")
    record = runtime.records(snapshot.env, [flow_id]).get(flow_id)
    binding = runtime.binding(snapshot, flow, record, require=True)
    run = _run(binding, flow.retention_task_id, run_id)
    return runtime.Route(flow, runtime.config.grant_for(flow), run, record.route)


def _clean(root, project, flow_id, *, run_id):
    from airflow.exceptions import AirflowSkipException

    route = _route(root, project, flow_id, run_id)

    def before_call(cursor):
        runtime.verify_runner(cursor)
        runtime.lock_runner(cursor, flow_id)
        current = _route(root, project, flow_id, run_id)
        if current.flow != route.flow or current.confirmed != route.confirmed:
            raise runtime.ConfigError("Маршрут изменился перед очисткой")
        runtime.verify_registered_route(cursor, route)

    try:
        execute_retention(flow_id=flow_id, postgres_conn_id=route.grant.rule.conn_id,
                          check_session=before_call)
    except (RouteError, runtime.ConfigError, AirflowSkipException):
        raise
    except Exception as exc:
        # Текст драйвера может содержать реквизиты подключения или данные строк.
        code = getattr(exc, "pgcode", None)
        reason = type(exc).__name__
        if isinstance(code, str) and re.fullmatch("[0-9A-Z]{5}", code):
            reason = f"SQLSTATE {code}"
        raise RuntimeError(f"Поток {flow_id}: очистка не подтверждена ({reason})") from None


def _report(root, task_id, errors, *, run_id):
    snapshot = runtime.parse_projects(root)
    _run(runtime.Binding(snapshot.env, snapshot.code), task_id, run_id)
    if errors:
        raise runtime.ConfigError("\n".join(errors))
    logging.getLogger(__name__).info("Нет включённых потоков с правилом хранения. Очистка не требуется.")


def _error_id(project):
    # Даже некорректное имя каталога проекта не должно ломать импорт всего DAG.
    if re.fullmatch(r"[A-Za-z0-9_.-]{1,244}", project):
        return "error_" + project
    return "invalid_project_" + sha256(project.encode()).hexdigest()


def _display_name(task_id):
    for prefix in ("invalid_project_", "error_task_"):
        if re.fullmatch(prefix + "[0-9a-f]{64}", task_id):
            return prefix.rstrip("_")
    return task_id


def build_retention(dags_root: str | Path):
    """Возвращает DAG очистки для выбранной среды, в том числе без целей.

    Ошибка среды прерывает разбор. Ошибки отдельных проектов
    дают независимые задачи, завершающие DagRun с ошибкой.
    """
    from airflow import DAG
    from airflow.operators.python import PythonOperator
    from airflow.timetables.trigger import CronTriggerTimetable
    import pendulum

    root = Path(dags_root).resolve()
    snapshot = runtime.parse_projects(root)
    dag = DAG(
        dag_id=_DAG_ID,
        schedule=CronTriggerTimetable("0 3 * * *", timezone=_ZONE),
        start_date=pendulum.datetime(2025, 1, 1, tz=_ZONE),
        max_active_runs=1,
        catchup=False,
        is_paused_upon_creation=False,
        auto_register=False,
        tags=["etl"],
    )
    owners = [f for f in snapshot.flows if f.table.enabled and f.table.retention_col is not None]
    # Повреждённая Variable даёт задачу без допуска. Строгая проверка в
    # _route остановит её, сохранив независимые задачи других проектов.
    known = runtime.records(snapshot.env, [f.table.id for f in owners], corrupt=set()) if owners else {}
    tasks = {}
    for flow in owners:
        binding = runtime.binding(snapshot, flow, known.get(flow.table.id))
        tasks[flow.retention_task_id] = binding, partial(_clean, root, flow.project, flow.table.id)
    service = runtime.Binding(snapshot.env, snapshot.code)
    for project in snapshot.projects:
        if project.errors:
            task_id = _error_id(project.project)
            tasks[task_id] = service, partial(_report, root, task_id, project.errors)
    if not tasks:
        tasks["no_targets"] = service, partial(_report, root, "no_targets", ())

    versions = {}
    for task_id, (binding, action) in sorted(tasks.items()):
        try:
            PythonOperator(
                dag=dag, task_id=task_id,
                task_display_name=_display_name(task_id),
                python_callable=action, retries=0, do_xcom_push=False,
            )
            versions[task_id] = binding.version
        except Exception:
            # Остальные задачи не зависят от диагностической ветки.
            logging.getLogger(__name__).error("Не удалось создать задачу %s", task_id)
            failure = "error_task_" + sha256(task_id.encode()).hexdigest()
            PythonOperator(
                dag=dag, task_id=failure,
                task_display_name=_display_name(failure),
                python_callable=partial(_report, root, failure, (f"Ошибка задачи {task_id}",)),
                retries=0, do_xcom_push=False,
            )
            versions[failure] = service.version
    runtime.publish_snapshot(dag, snapshot.env, versions)
    return dag
