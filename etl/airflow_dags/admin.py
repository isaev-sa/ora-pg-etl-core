"""Ручные операции Р10. Доступ к запуску и журналам выдаёт администратор Airflow."""

from datetime import datetime, timezone
from importlib.metadata import version
import json
import os
from pathlib import Path
import re

from . import reconcile, runtime

_DAG = "ora_pg_etl_admin"
_TASK = "admin"
_GROUP = ("preview", "apply", "check")
_SINGLE = ("generate_ddl", "reconcile_status", "reconcile_release")
_FIELDS = ("operation", "project", "flow_id", "postgres", "attempt_id", "confirmed")


class _Rejected(RuntimeError):
    """Причина отказа без значений conf и сведений о подключениях."""


def _request(run):
    conf = run.conf
    if (run.run_type != "manual" or not isinstance(conf, dict)
            or not {"project", "operation"} <= conf.keys() <= set(_FIELDS)
            or any(not isinstance(value, str) or not value for key, value in conf.items()
                   if key != "confirmed")):
        raise _Rejected("Требуется ручной запуск с project и operation")
    operation = conf["operation"]
    options = set(conf) - {"project", "operation"}
    if operation == "reconcile_release":
        if (options != {"flow_id", "attempt_id", "confirmed"} or conf["confirmed"] is not True
                or not re.fullmatch("[0-9a-f]{32}", conf["attempt_id"])):
            raise _Rejected("Нужны flow_id, точный attempt_id и confirmed=true после сверки")
    elif operation in _SINGLE:
        if options != {"flow_id"}:
            raise _Rejected("Укажите только один полный flow_id")
    elif operation in _GROUP:
        if options not in (set(), {"flow_id"}, {"postgres"}):
            raise _Rejected("Допустим выбор одной группы postgres или одного flow_id")
    elif operation != "validate" or options:
        raise _Rejected("Некорректный запрос")
    return conf


def _report(**result):
    print("ETL_ADMIN", json.dumps(result, ensure_ascii=False), flush=True)


def _unavailable(project, env, error):
    # Не транслируем исходный текст ошибки YAML в журнал или Markdown DAG.
    # Ошибка сборки любой из сред исключает проект и в остальных средах.
    files = ["integrations.base.yaml", *(f"envs/{name.lower()}.yaml" for name in runtime.ENVIRONMENTS)]
    affected = [name for name in files if name in error] or [files[0], f"envs/{env.lower()}.yaml"]
    return f"{project}/etl/config — проверьте {', '.join(affected)}, каталог и политику"


def _flows(dags_root, service):
    parsed = runtime.parse_projects(dags_root)
    if (service.env, service.version) != (parsed.binding.env, parsed.binding.version):
        raise _Rejected("Среда или версия поставки изменилась")
    flows = []
    for project in parsed.projects:
        try:
            flows.extend(service.project(project.project).flows)
        except (runtime.ConfigError, runtime.access.PolicyError) as exc:
            _report(project=project.project, status="unavailable",
                    message=_unavailable(project.project, service.env, str(exc)))
    return flows


def _connect(conn_id):
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    return PostgresHook(postgres_conn_id=conn_id).get_conn()


def _database(operation):
    # Полная сверка требует парсера SQL. Для preview, apply и DDL он не нужен.
    if operation == "check" and version("pglast").split(".")[0] != "7":
        raise ImportError
    driver = tuple(map(int, version("psycopg2-binary").split(".")))
    if not (2, 9, 10) <= driver < (3,):
        raise ImportError
    if __package__ == "etl.airflow_dags":
        from ..scripts import project_db
    else:
        from .scripts import project_db
    return project_db


def _execute(dags_root, run_id):
    service = runtime.check_service(dags_root, _DAG, _TASK, run_id, allowed_conf=_FIELDS)
    conf = _request(service.dag_run)
    project, operation = conf["project"], conf["operation"]
    flow_id, postgres = conf.get("flow_id"), conf.get("postgres")
    flows = _flows(dags_root, service)
    selected = [f for f in flows if f.project == project and flow_id in (None, f.table.id)
                and postgres in (None, f.postgres)]
    if not selected:
        raise _Rejected("Проверьте доступность проекта, принадлежность полного ID и логической БД")
    flow = selected[0]
    if operation == "validate":
        _report(project=project, status="ok", flows=len(selected))
        return
    if operation == "generate_ddl" and flow.table.direction != "oracle2pg":
        raise _Rejected("DDL доступен только для локальной цели oracle2pg")
    if operation == "reconcile_release":
        result = reconcile.reconcile_release(
            service.env, flow_id, attempt_id=conf["attempt_id"], confirmed=conf["confirmed"],
        )
        _report(project=project, **result)
        return

    try:
        database = _database(operation)
    except (ImportError, ValueError):
        message = "Проверьте psycopg2-binary>=2.9.10,<3"
        if operation == "check":
            message += " и pglast>=7,<8"
        for name in dict.fromkeys(f.postgres for f in selected):
            _report(project=project, postgres=name, status="failed", messages=[message])
        raise _Rejected("Нет зависимостей административной операции") from None
    if operation == "reconcile_status":
        session = database.read_session(flow, service.policy, _connect)
        result = reconcile.reconcile_status(service.env, flow_id, read_session=session)
        _report(project=project, **result)
        return

    groups = database.run_groups(operation, flows, service.policy, _connect,
                                 project=project, flow_id=flow_id, postgres=postgres)
    for group in groups:
        _report(project=project, postgres=group.postgres, status=group.status, messages=group.messages)
    if not groups or not all(group.ok for group in groups):
        raise _Rejected("Проверьте статусы БД. Перед повтором сверьте конфигурацию")


def _run(dags_root, run_id):
    try:
        _execute(dags_root, run_id)
    except _Rejected:
        raise
    except reconcile.ReconcileError as exc:
        raise _Rejected(exc.code) from None
    except (runtime.ConfigError, runtime.access.PolicyError):
        raise _Rejected("Проверьте среду, версию DagRun, политику и параметры запуска") from None
    except Exception:
        raise _Rejected("Ошибка административной операции. Перед повтором проверьте результат") from None


def _external(dags_root, run_id):
    # ExternalPythonOperator переносит только текст функции. run_id поступает
    # из контекста задачи, а тип и conf запуска повторно читаются из metastore.
    from ora_pg_etl.core.admin import _run

    _run(dags_root, run_id)


def build_admin(dags_root):
    """Создаёт ручной DAG без обращения к ETL. Ошибка среды или индекса прерывает разбор.

    Ошибки отдельных проектов видны в описании DAG. Перед операцией внешний
    Python сверяет исходный DagRun и заново проверяет YAML и политику.
    """
    from airflow import DAG
    from airflow.operators.python import ExternalPythonOperator

    root = str(Path(dags_root).resolve())
    parsed = runtime.parse_projects(root)
    notes = [
        "Только для доверенной команды. Передайте project и operation в JSON.",
        "validate, generate_ddl, preview, apply, check, reconcile_status, reconcile_release.",
        "Для DDL и сверки попытки нужен полный flow_id. Снимать признак можно только "
        "после внешней сверки с точным attempt_id и confirmed=true.",
    ]
    for project in parsed.projects:
        if project.errors:
            notes.append("Недоступен проект " + _unavailable(
                project.project, parsed.binding.env, "\n".join(project.errors)))
    with DAG(
        _DAG, schedule=None, start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
        catchup=False, max_active_runs=1, auto_register=False, tags=["etl", "admin"], doc_md="\n\n".join(notes),
        access_control={"Admin": {"can_read", "can_edit"}},
    ) as dag:
        ExternalPythonOperator(
            task_id=_TASK, task_display_name=parsed.binding.task_display_name(_TASK),
            python=os.environ.get("R10_ADMIN_PYTHON", "/opt/airflow/admin/bin/python"),
            python_callable=_external, op_args=[root], retries=0, do_xcom_push=False,
            show_return_value_in_logs=False,
        )
    return dag
