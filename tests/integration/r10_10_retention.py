"""Р10.10. Проверка Airflow в одноразовом контейнере SQLite без подключений к ETL."""

from importlib.util import find_spec
import os
from pathlib import Path
import shutil
import sys
from unittest.mock import Mock, call, patch


HERE = Path("/tmp/r10-10")
BILLING = "clean_billing__clients"
CRM = "clean_crm__clients"


def _prepare():
    import yaml

    from etl.scripts.catalog import compile_catalog

    fixtures = Path("tests/fixtures/r10")
    projects = shutil.copytree(fixtures / "02/shared", Path("projects"))
    policy = fixtures / "03/policy.json"
    # В пустой поставке есть активные загрузки, но нет активных правил.
    env = projects / "crm/etl/config/envs/dev.yaml"
    config = yaml.safe_load(env.read_bytes())
    config["integrations"][0]["enabled"] = False
    env.write_text(yaml.safe_dump(config))
    assert not compile_catalog(projects, policy, "empty/dags").errors
    config["integrations"][0]["enabled"] = True
    env.write_text(yaml.safe_dump(config))
    base = projects / "billing/etl/config/integrations.base.yaml"
    rows = yaml.safe_load(base.read_bytes())
    rows[0].update(retention_col="updated_at", retention_interval="30 days")
    base.write_text(yaml.safe_dump(rows))
    assert not compile_catalog(projects, policy, "ok/dags").errors
    other = shutil.copytree("ok/dags", Path("broken/dags"))
    path = other / "crm/etl/config/envs/dev.yaml"
    path.rename(path.with_suffix(".missing"))


def _run(case):
    assert find_spec("etl") is None
    from airflow import settings, __version__
    from airflow.models import XCom
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    from airflow.serialization.serialized_objects import SerializedDAG
    from airflow.timetables.trigger import CronTriggerTimetable
    from airflow.utils.session import create_session

    from ora_pg_etl.core.retention import build_retention
    from ora_pg_etl.core.runtime import ConfigError
    from ora_pg_etl.core.scripts.access_policy import SESSION_SQL

    assert __version__ == "2.9.3" and settings.engine.url.get_backend_name() == "sqlite"
    root = Path(case) / "dags"
    expected = {
        "ok": {BILLING: "success", CRM: "success"},
        "broken": {BILLING: "success", "error_crm": "failed"},
        "empty": {"no_targets": "success"},
    }[case]
    opened = {}

    def connect(hook):
        name = hook.postgres_conn_id
        role = {"pg_crm_dev": "r10_crm", "pg_billing_dev": "r10_billing"}[name]
        assert name not in opened
        conn = opened[name] = Mock()
        conn.cursor.return_value.fetchone.return_value = ("r10-dev-dwh", "dwh", role, role)
        return conn

    with patch.object(PostgresHook, "get_conn", connect):
        dag = build_retention(root)
        version = (root / "ora_pg_etl/catalog/version").read_text()
        for parsed in (dag, SerializedDAG.from_json(SerializedDAG.to_json(dag))):
            assert parsed.dag_id == "ora_pg_etl_retention" and parsed.task_ids == list(expected)
            assert parsed.is_paused_upon_creation and parsed.max_active_runs == 1 and not parsed.catchup
            assert parsed.timezone.name == "Europe/Moscow"
            assert isinstance(parsed.timetable, CronTriggerTimetable)
            assert parsed.timetable.serialize() == dict(
                expression="0 3 * * *", timezone="Europe/Moscow", interval=0)
            for task in parsed.tasks:
                assert not task.upstream_task_ids and not task.do_xcom_push and task.retries == 0
                assert task.task_display_name == f"{task.task_id} [DEV {version}]"
        assert not opened
        run = dag.test()
        states = {ti.task_id: ti.state for ti in run.get_task_instances()}
        assert states == expected, states
        assert run.state == ("failed" if case == "broken" else "success")
        with create_session() as session:
            assert not session.query(XCom).count()
        calls = {f"pg_{name}_dev": f"{name}__clients" for name in ("crm", "billing")
                 if f"clean_{name}__clients" in expected}
        assert opened.keys() == calls.keys()
        for name, conn in opened.items():
            assert conn.mock_calls == [
                call.set_session(isolation_level="READ COMMITTED", autocommit=True), call.cursor(),
                call.cursor().execute(SESSION_SQL), call.cursor().fetchone(),
                call.cursor().execute("CALL etl.retention(%s)", (calls[name],)),
                call.cursor().close(), call.close(),
            ]
        print("R10.10", case, run.state, states, "CALL", len(opened), "XCom 0")

    if case == "ok":
        with (patch.dict(os.environ, AIRFLOW_VAR_ENVIRONMENT="PROD"),
              patch.object(PostgresHook, "get_conn") as hook):
            worker = build_retention(root)
            assert " [PROD " in worker.get_task(CRM).task_display_name
            try:
                worker.get_task(CRM).python_callable(run_id=run.run_id)
            except ConfigError as exc:
                assert "DagRun" in str(exc)
            else:
                raise AssertionError("Задача другой среды допущена к очистке")
            hook.assert_not_called()
            print("R10.10 PROD rejected, connections 0")


if __name__ == "__main__":
    if not __debug__ or Path.cwd() != HERE:
        raise RuntimeError("Требуется одноразовый контейнер из протокола 10")
    if sys.argv[1] == "prepare":
        _prepare()
    else:
        _run(sys.argv[1])
