"""Р10.11. Чистый процесс Airflow 2.9.3 для одной среды и порядка обхода."""

import argparse
from contextlib import ExitStack
from importlib.util import find_spec
from pathlib import Path
import sys
from unittest.mock import call, patch

from airflow import __version__, settings
from airflow.models import DagBag, Variable, dagbag
from airflow.serialization.serialized_objects import SerializedDAG
from airflow.timetables.simple import NullTimetable
from airflow.timetables.trigger import CronTriggerTimetable


_ADMIN = "ora_pg_etl_admin"
_RETENTION = "ora_pg_etl_retention"


def _schedule(env, partial):
    times = {
        "billing_load_clients": "0 10 * * *" if env == "DEV" else "0 2 * * *",
        "billing_load_export_balances": "0 6 * * *",
        _RETENTION: "0 3 * * *",
        _ADMIN: None,
    }
    if env != "DEV":
        times["billing_load_payments"] = "*/5 * * * *" if env == "PROD" else "0 * * * *"
    if not partial:
        times["crm_load_export_results"] = "0 6 * * *"
        times["crm_load_clients"] = {
            "DEV": "0 9 * * *", "STAGE": "0 */3 * * *", "PROD": "*/15 * * * *",
        }[env]
    return times


def _inspect(dag, root, cron, env, partial):
    name = dag.dag_id
    assert Path(dag.fileloc).name == f"dag_{name}.py"
    assert dag.max_active_runs == 1 and not dag.catchup
    assert len(dag.tasks) == 1
    task = dag.tasks[0]
    assert not task.do_xcom_push and task.task_display_name.startswith(f"{task.task_id} [{env} ")
    if cron is None:
        assert isinstance(dag.timetable, NullTimetable)
    else:
        assert isinstance(dag.timetable, CronTriggerTimetable)
        assert dag.timetable.serialize() == dict(expression=cron, timezone="Europe/Moscow", interval=0)
        assert dag.is_paused_upon_creation
    if name == _ADMIN:
        assert task.task_id == "admin" and set(dag.tags) == {"etl", "admin"}
        if partial:
            assert "crm/etl/config" in dag.doc_md and "dev.yaml" in dag.doc_md
    elif name == _RETENTION:
        assert task.task_id == ("error_crm" if partial else "clean_crm__clients")
        assert set(dag.tags) == {"etl"}
    else:
        project, flow = name.split("_load_")
        assert task.task_id == "load" and task.retries == 2 and set(dag.tags) == {"etl", project}
        assert task.op_kwargs == dict(project=project, flow_id=f"{project}__{flow}",
                                      config_dir=str(root / project / "etl/config"))


def _probe(env, partial, reverse):
    root = Path(settings.DAGS_FOLDER)
    assert find_spec("etl") is None and "ora_pg_etl" not in sys.modules
    files = sorted(dagbag.list_py_file_paths(root, safe_mode=True, include_examples=False), reverse=reverse)
    expected_files = {f"dag_{name}.py" for name in _schedule("STAGE", partial)}
    assert {Path(file).name for file in files} == expected_files and len(files) == len(expected_files)
    unfiltered = dagbag.list_py_file_paths(root, safe_mode=False, include_examples=False)
    assert set(unfiltered) == set(files) | {str(root / "ora_pg_etl/__init__.py")}
    with ExitStack() as stack:
        for method in ("airflow.hooks.base.BaseHook.get_connection", "airflow.models.Connection.get_connection_from_secrets",
                       "airflow.providers.postgres.hooks.postgres.PostgresHook.get_conn",
                       "sqlalchemy.engine.Engine.connect", "psycopg2.connect", "socket.socket.connect"):
            probe = stack.enter_context(patch(method, side_effect=AssertionError(method)))
            stack.callback(probe.assert_not_called)
        # Подставляем ровно одну Variable в процессе пробы. Настройки
        # работающего планировщика и подключения стенда не меняются.
        variable = stack.enter_context(patch.object(Variable, "get", return_value=env))
        if env == "absent":
            variable.side_effect = KeyError
        stack.enter_context(patch.object(dagbag, "list_py_file_paths", return_value=files))
        bag = DagBag(str(root), include_examples=False, safe_mode=True)
        assert variable.call_args_list == [call("environment")] * len(files)
    assert "etl" not in sys.modules
    if env in {"absent", "dev"}:
        assert not bag.dags and set(bag.import_errors) == set(files)
        assert all("environment" in message for message in bag.import_errors.values())
        print("rejected", env, len(bag.import_errors))
        return
    times = _schedule(env, partial)
    assert not bag.import_errors, bag.import_errors
    assert set(bag.dags) == times.keys()
    assert len(bag.dagbag_stats) == len(files)
    assert sum(item.dag_num for item in bag.dagbag_stats) == len(times)
    for name, dag in bag.dags.items():
        copy = SerializedDAG.from_json(SerializedDAG.to_json(dag))
        for item in (dag, copy):
            _inspect(item, root, times[name], env, partial)
        assert copy.tasks[0].task_display_name == dag.tasks[0].task_display_name
    print(env, "reverse" if reverse else "forward", len(files), "entries", sorted(bag.dags))


if __name__ == "__main__":
    if not __debug__ or __version__ != "2.9.3":
        raise SystemExit("Требуется Airflow 2.9.3 без оптимизации")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("env", choices=["DEV", "STAGE", "PROD", "absent", "dev"])
    parser.add_argument("--partial", action="store_true")
    parser.add_argument("--reverse", action="store_true")
    args = parser.parse_args()
    _probe(args.env, args.partial, args.reverse)
