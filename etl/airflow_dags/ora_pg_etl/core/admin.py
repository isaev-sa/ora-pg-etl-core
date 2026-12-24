"""Ручные операции ETL. Доступ к запуску и журналам выдаёт администратор Airflow."""

from datetime import datetime, timezone
from importlib.metadata import version
import json
import logging
from pathlib import Path
import re
import sys
import warnings

from . import reconcile, runtime
from .scripts.project_config import rejection_messages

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


def _unavailable(project, env):
    # Не транслируем исходный текст ошибки YAML в журнал или Markdown DAG.
    if not re.fullmatch(r"[A-Za-z0-9_.-]+", project.project):
        return "Недопустимое имя каталога проекта"
    files = ["flows/", f"envs/{env.lower()}.yaml"]
    affected = [name for name in files if any(name in error for error in project.errors)] or files
    if any("перенесите" in error for error in project.errors):
        return f"{project.project}/etl/config — перенесите общий список и integrations в отдельные файлы flows/"
    return f"{project.project}/etl/config — проверьте {', '.join(affected)} и политику"


def _connect(conn_id):
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    # В выделенном процессе ExternalPythonOperator соединения открываются
    # последовательно. Airflow пишет ID и traceback сбоя backend ещё до
    # возврата Connection, в том числе при успешном резервном подключении.
    previous = logging.root.manager.disable
    try:
        logging.disable(sys.maxsize)
        with warnings.catch_warnings(record=True):
            return PostgresHook(postgres_conn_id=conn_id).get_conn()
    finally:
        logging.disable(previous)


def _database(operation):
    # Полная сверка, включая проверку после применения, требует парсера SQL.
    if operation == "check" and version("pglast").split(".")[0] != "7":
        raise ImportError
    driver = tuple(map(int, version("psycopg2-binary").split(".")))
    if not (2, 9, 9) <= driver < (3,):
        raise ImportError
    from .scripts import project_db
    return project_db


def _dependency_message(*, managed):
    message = "Проверьте psycopg2-binary>=2.9.9,<3"
    if managed:
        message += " и pglast>=7,<8"
    return message


def _execute(dags_root, run_id):
    snapshot = runtime.parse_projects(dags_root)
    snapshot, run = runtime.queued(snapshot, _DAG, _TASK, run_id, _FIELDS)
    conf = _request(run)
    project, operation = conf["project"], conf["operation"]
    flow_id, postgres = conf.get("flow_id"), conf.get("postgres")
    for item in snapshot.projects:
        if item.errors:
            name = item.project if re.fullmatch(r"[A-Za-z0-9_.-]+", item.project) else "metadata"
            reason = _unavailable(item, snapshot.env)
            reports = rejection_messages(item, operation) or (
                ("metadata", (f"группа — {operation} / policy — {reason}",)),)
            for database_name, messages in reports:
                _report(project=name, postgres=database_name, status="unavailable",
                        message=reason, messages=messages)
    failed = any(item.project == project and (item.unavailable or any(
        (flow_id is None or r.flow_id in (None, flow_id))
        and (postgres in (None, r.postgres) or r.postgres == "metadata")
        for r in item.rejections)) for item in snapshot.projects)
    selected = [f for f in snapshot.flows if f.project == project and flow_id in (None, f.table.id)
                and postgres in (None, f.postgres)]
    if not selected:
        raise _Rejected("Проверьте доступность проекта, принадлежность полного ID и логической БД")
    flow = selected[0]
    if operation in ("reconcile_status", "reconcile_release"):
        # Признак привязан только к среде и ID. Свежий YAML может указывать
        # на другую БД, пока sync блокирует миграцию. Для сверки нужен
        # исходный владелец и его БД, в том числе при отозванном допуске.
        record = runtime.records(snapshot.env, [flow_id]).get(flow_id)
        if record is None:
            raise _Rejected("Нет сведений об исходной регистрации потока")
        if record.project != project:
            raise _Rejected("Поток зарегистрирован в другом проекте")
        if record.database != runtime.candidate(flow, snapshot.policy).database:
            raise _Rejected("Для сверки восстановите исходную БД потока")
    if operation == "validate":
        if failed:
            raise _Rejected("Проверьте конфигурацию выбранных потоков")
        _report(project=project, status="ok", flows=len(selected))
        return
    if operation == "generate_ddl" and flow.table.direction != "oracle2pg":
        raise _Rejected("DDL доступен только для локальной цели oracle2pg")
    if operation == "reconcile_release":
        result = reconcile.reconcile_release(
            snapshot.env, flow_id, attempt_id=conf["attempt_id"], confirmed=conf["confirmed"],
        )
        _report(project=project, **result)
        return

    managed = operation in ("check", "apply")
    try:
        database = _database("check" if managed else operation)
    except (ImportError, ValueError):
        message = _dependency_message(managed=managed)
        for name in dict.fromkeys(f.postgres for f in selected):
            _report(project=project, postgres=name, status="failed", messages=[f"группа — {operation} / dependencies — {message}"])
        raise _Rejected("Нет зависимостей административной операции") from None
    if operation == "reconcile_status":
        session = database.read_session(flow, snapshot.policy, _connect)
        result = reconcile.reconcile_status(snapshot.env, flow_id, read_session=session)
        _report(project=project, **result)
        return

    scope = dict(project=project, flow_id=flow_id, postgres=postgres)
    if managed:
        # Ручное применение использует те же паузы и подтверждения, что и sync.
        from .sync import manage

        try:
            groups = manage(snapshot, database, _connect, operation=operation, **scope)
        except Exception:
            raise _Rejected("Цикл регистрации прерван. Проверьте журнал задачи") from None
    else:
        groups = database.run_groups(operation, snapshot.flows, snapshot.policy, _connect, **scope)
    for group in groups:
        _report(project=project, postgres=group.postgres, status=group.status, messages=group.messages)
    if failed or not groups or not all(group.ok for group in groups):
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
    import sys

    # Новый процесс запускается из временного каталога без путей загрузчика DAG.
    sys.path.append(dags_root)
    from ora_pg_etl.core.admin import _run

    _run(dags_root, run_id)


def build_admin(dags_root):
    """Создаёт ручной DAG без обращения к ETL. Ошибка среды или политики прерывает разбор.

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
            notes.append("Недоступен проект " + _unavailable(project, parsed.env))
    with DAG(
        _DAG, schedule=None, start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
        catchup=False, max_active_runs=1, auto_register=False, tags=["etl", "admin"], doc_md="\n\n".join(notes),
        is_paused_upon_creation=False,
        access_control={"Admin": {"can_read", "can_edit"}},
    ) as dag:
        ExternalPythonOperator(
            task_id=_TASK, task_display_name=parsed.binding.publish(_TASK),
            python=runtime.admin_python(),
            python_callable=_external, op_args=[root], retries=0, do_xcom_push=False,
            show_return_value_in_logs=False,
        )
    return dag
