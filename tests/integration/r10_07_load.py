"""Р10.07. DagBag и TaskInstance в одноразовом Airflow с SQLite и имитацией PostgreSQL."""

from importlib.util import find_spec
from pathlib import Path
import sys
from unittest.mock import ANY, Mock, call, patch

from airflow import __version__, settings
from airflow.exceptions import AirflowFailException
from airflow.models import DagBag, TaskInstance, XCom
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.serialization.serialized_objects import SerializedDAG
from airflow.timetables.base import DataInterval
from airflow.timetables.trigger import CronTriggerTimetable
from airflow.utils.session import create_session
from airflow.utils.state import DagRunState, TaskInstanceState
from airflow.utils.types import DagRunType
import pendulum


ROOT = Path.cwd() / "dags"
LOAD = "CALL etl.load(%s, %s, %s, %s)"
LOG = "CALL etl.log_load_error(%s, %s, %s, %s, %s, %s)"


def _prepare():
    from etl.scripts.catalog import compile_catalog

    result = compile_catalog("tests/fixtures/r10/02/shared", "tests/fixtures/r10/03/policy.json", ROOT)
    assert not result.errors and len(result.entries) == 5
    # Временные точки входа нужны только для проверки safe mode до этапа 11.
    for flow in result.entries:
        path = ROOT / flow.project / "etl" / flow.dag_filename
        path.write_text(
            '"""Airflow DAG для пробы 07."""\n'
            'from pathlib import Path\n'
            'from ora_pg_etl.core.factory import build_load\n'
            f'dag = build_load({flow.project!r}, {flow.table.id!r}, Path(__file__).with_name("config"))\n'
        )
    (ROOT / "ora_pg_etl/.airflowignore").write_text("core\n")
    print("R10.07 catalog", result.version)


def _legacy():
    from airflow_factory import DEV, _inspect
    from dags.etl_load import execute_load

    with patch("airflow.models.Variable.get") as variable, patch.object(PostgresHook, "get_conn") as connect:
        bag = DagBag("etl/dags", include_examples=False, safe_mode=True)
        assert not bag.import_errors and set(bag.dag_ids) == DEV.keys(), bag.import_errors
        for dag in bag.dags.values():
            assert dag.tasks[0].python_callable is execute_load
            _inspect(dag, DEV)
            _inspect(SerializedDAG.from_json(SerializedDAG.to_json(dag)), DEV)
        variable.assert_not_called()
        connect.assert_not_called()
    print("R10.07 R9 DagBag", sorted(bag.dag_ids))


def _parse():
    assert find_spec("etl") is None
    with patch("airflow.hooks.base.BaseHook.get_connection") as connection, \
            patch.object(PostgresHook, "get_conn") as connect:
        bag = DagBag(str(ROOT), include_examples=False, safe_mode=True)
        connection.assert_not_called()
        connect.assert_not_called()
    assert not bag.import_errors, bag.import_errors
    assert set(bag.dag_ids) == {"crm_load_clients", "crm_load_export_results",
                                "billing_load_clients", "billing_load_export_balances"}
    for name, dag in bag.dags.items():
        assert Path(dag.fileloc).name == f"dag_{name}.py"
        for item in (dag, SerializedDAG.from_json(SerializedDAG.to_json(dag))):
            assert set(item.tags) == {"etl", name.split("_")[0]}
            assert item.is_paused_upon_creation and not item.catchup and item.max_active_runs == 1
            assert item.start_date == pendulum.datetime(2025, 1, 1, tz="Europe/Moscow")
            assert item.timezone.name == "Europe/Moscow" and isinstance(item.timetable, CronTriggerTimetable)
            hour = {"crm_load_clients": 9, "billing_load_clients": 10}.get(name, 6)
            assert item.timetable.serialize() == dict(expression=f"0 {hour} * * *",
                                                       timezone="Europe/Moscow", interval=0)
            assert item.task_ids == ["load"]
            task = item.tasks[0]
            assert task.do_xcom_push is False and task.retries == 2
            assert task.task_display_name.startswith("load [DEV ")
            assert task.task_display_name == dag.tasks[0].task_display_name
    assert "etl" not in sys.modules
    print("R10.07 DagBag DEV", sorted(bag.dag_ids))
    return bag.dags


def _instance(dag, name, conf=None):
    now = pendulum.now("UTC")
    run = SerializedDAG.from_json(SerializedDAG.to_json(dag))
    with create_session() as session:
        run.create_dagrun(run_id="manual__r10_07_" + name, run_type=DagRunType.MANUAL, execution_date=now,
                          state=DagRunState.RUNNING, conf=conf, data_interval=DataInterval.exact(now),
                          session=session)
        ti = session.query(TaskInstance).filter_by(dag_id=dag.dag_id, run_id="manual__r10_07_" + name).one()
        ti.refresh_from_task(dag.tasks[0])
    return ti


def _session():
    connection = Mock()
    connection.cursor.return_value.fetchone.return_value = ("r10-dev-dwh", "dwh", "r10_crm", "r10_crm")
    return connection


def _attempts(dags):
    from ora_pg_etl.core.etl_reconcile import marker
    from ora_pg_etl.core.scripts.access_policy import SESSION_SQL

    clients = dags["crm_load_clients"]
    export = dags["crm_load_export_results"]
    uid = "crm__export_results"
    assert marker("DEV", uid) is None
    good = _session()
    with patch.object(PostgresHook, "get_conn", return_value=good) as connect:
        ti = _instance(export, "ok", dict(load_mode="full", delete_check="none", direction="pg2oracle"))
        ti.run(ignore_all_deps=True)
        assert ti.current_state() == TaskInstanceState.SUCCESS and marker("DEV", uid) is None
        connect.assert_called_once_with()
        assert good.cursor.return_value.execute.call_args_list == [
            call(SESSION_SQL), call(LOAD, (uid, "full", "none", "pg2oracle"))]
        good.commit.assert_called_once_with()

    ti = _instance(clients, "error")
    for number, state in enumerate((TaskInstanceState.UP_FOR_RETRY, TaskInstanceState.UP_FOR_RETRY,
                                    TaskInstanceState.FAILED), 1):
        first, second = _session(), _session()
        first.cursor.return_value.execute.side_effect = [None, RuntimeError("test rollback")]
        with patch.object(PostgresHook, "get_conn", side_effect=[first, second]) as connect:
            try:
                ti.run(ignore_all_deps=True)
            except RuntimeError:
                assert ti.current_state() == state
            else:
                raise AssertionError("Ожидали откат")
            assert connect.call_count == 2
            first.rollback.assert_called_once_with()
            assert second.cursor.return_value.execute.call_args_list == [
                call(SESSION_SQL),
                call(LOG, ("crm__clients", ANY, "error", "test rollback", "oracle2pg", "State-incremental"))]
            second.commit.assert_called_once_with()
            print("R10.07 rollback", number, state)

    lost = _session()
    lost.commit.side_effect = ConnectionError("test unknown")
    with patch.object(PostgresHook, "get_conn", side_effect=[lost, ConnectionError("test journal")]) as connect:
        for name in ("unknown", "blocked"):
            ti = _instance(export, name)
            try:
                ti.run(ignore_all_deps=True)
            except AirflowFailException:
                assert ti.current_state() == TaskInstanceState.FAILED
            else:
                raise AssertionError("Ожидали остановку до сверки")
            assert connect.call_count == 2
            saved = marker("DEV", uid)
            assert saved["run_id"] == "manual__r10_07_unknown" and saved["try_number"] == 1
            print("R10.07", name, "failed", "connections", connect.call_count)
    with create_session() as session:
        assert not session.query(XCom).count()
    print("R10.07 XCom 0")


if __name__ == "__main__":
    if (not __debug__ or __version__ != "2.9.3" or settings.engine.url.get_backend_name() != "sqlite"
            or Path.cwd() != Path("/tmp/r10-07")):
        raise RuntimeError("Требуется отдельный контейнер из протокола 07")
    if sys.argv[1] == "prepare":
        _prepare()
        _legacy()
    else:
        _attempts(_parse())
