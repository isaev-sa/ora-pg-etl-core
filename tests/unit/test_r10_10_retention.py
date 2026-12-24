"""Р11.08. Общая очистка во временном пакете без Airflow и PostgreSQL."""

from route_fixture import demo_route

from dataclasses import replace
import importlib
import json
from pathlib import Path
import runpy
import shutil
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, call, patch

import yaml

DAGS = Path(__file__).resolve().parents[2] / "etl/airflow_dags"
CLIENTS = "clean_crm__clients"
BILLING = "clean_billing__clients"
PAYMENTS = "clean_billing__payments"
RULE = dict(retention_col="updated_at", retention_interval="30 days")
CLUSTERS = {"DEV": "7400000000000000001", "STAGE": "7400000000000000002", "PROD": "7400000000000000003"}


def _operator(*, dag, **kwargs):
    dag.tasks.append(SimpleNamespace(**kwargs))


class Skipped(Exception):
    pass


class RetentionTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        base = Path(tmp.name)
        self.root = shutil.copytree(DAGS, base / "dags")
        self.policy = self.root / "ora_pg_etl/policy.json"
        self.variable = Mock(return_value="DEV")
        self.hook = Mock()
        self.conn = self.hook.return_value.get_conn.return_value
        self.cursor = self.conn.cursor.return_value
        self.enterContext(patch.dict(sys.modules, {
            "airflow": SimpleNamespace(DAG=lambda **kw: SimpleNamespace(tasks=[], **kw)),
            "airflow.exceptions": SimpleNamespace(AirflowSkipException=Skipped),
            "airflow.operators.empty": SimpleNamespace(EmptyOperator=_operator),
            "airflow.operators.python": SimpleNamespace(PythonOperator=_operator),
            "airflow.models": SimpleNamespace(Variable=SimpleNamespace(get=self.variable)),
            "airflow.providers.postgres.hooks.postgres": SimpleNamespace(PostgresHook=self.hook),
            "airflow.timetables.trigger": SimpleNamespace(CronTriggerTimetable=Mock()),
            "pendulum": SimpleNamespace(datetime=Mock()),
        }))
        self.enterContext(patch.object(sys, "path", [str(self.root), *sys.path]))

        for name in list(sys.modules):
            if name == "ora_pg_etl" or name.startswith("ora_pg_etl."):
                del sys.modules[name]
        self.factory = importlib.import_module("ora_pg_etl.core.retention")
        self.runtime = self.factory.runtime
        self.enterContext(patch.object(self.runtime, "verify_registered_route"))
        self.metadata = self.enterContext(patch.object(self.runtime, "_metadata"))
        self.active = self.enterContext(patch.object(self.runtime, "active", return_value=True))
        self.marker = self.enterContext(patch.object(self.factory, "marker", return_value=None))
        self.records = self.enterContext(patch.object(self.runtime, "records"))
        self.variable.assert_not_called()
        self.hook.assert_not_called()

    def rows(self, project, change):
        folder = self.root / project / "etl/config/flows"
        files = sorted(folder.glob("*.yaml"), key=lambda p: ("export" in p.name, p.name))
        data = [dict(yaml.safe_load(path.read_bytes()), id=path.stem) for path in files]
        change(data)
        for row in data:
            key = row.pop("id")
            (folder / f"{key}.yaml").write_text(yaml.safe_dump(row))

    def shared(self, **options):
        # Разные логины CRM и Billing в одной БД. Имя общей цели с кавычками.
        rules = json.loads(self.policy.read_bytes())
        for rule in rules:
            if rule["project"] == "billing" and rule["postgres"] == "dwh":
                rule["targets"].append("crm")
        self.policy.write_text(json.dumps(rules))
        self.rows("billing", lambda rows: rows.append(dict(
            rows[0], id="billing__peer", target='CRM."clients"', **options)))

    def errors(self):
        return {p.project for p in self.runtime.parse_projects(self.root).projects if p.errors}

    def build(self, *expected, env="DEV"):
        self.variable.return_value = env
        snapshot = self.runtime.parse_projects(self.root)
        self.records.return_value = {
            f.table.id: replace(self.runtime.candidate(f, snapshot.policy, demo_route(f)), phase="ready")
            for f in snapshot.flows
        }
        self.variable.reset_mock()
        path = self.root / "ora_pg_etl/etl_retention/dag_ora_pg_etl_retention.py"
        dag = runpy.run_path(str(path))["dag"]
        self.variable.assert_called_once_with("environment")
        self.assertEqual(dag.dag_id, "ora_pg_etl_retention")
        self.assertFalse(dag.auto_register or dag.is_paused_upon_creation or dag.catchup)
        self.assertEqual(dag.max_active_runs, 1)
        self.assertEqual([task.task_id for task in dag.tasks], ["targets", *expected])
        labels = {task.task_id: task.task_display_name for task in dag.tasks}
        self.metadata.return_value = self.runtime.Run("run", "manual", {}), labels
        for task in dag.tasks:
            self.assertEqual(task.retries, 0)
            self.assertFalse(task.do_xcom_push)
        return [t.python_callable for t in dag.tasks[1:]]

    def runner(self, env="DEV", db="dwh", route="crm", locked=True):
        login = "airflow_fdw"
        facts = (CLUSTERS[env], db, login, login)
        self.cursor.fetchone.side_effect = [facts, (True, None), (locked,)]
        self.cursor.fetchall.return_value = [(login, True)]

    def test_routes_and_order_across_databases(self):
        def configure(rows):
            rows[0].update(RULE)
            rows[1].update(RULE, target="billing.clients")
            rows.reverse()

        self.rows("billing", configure)
        self.assertFalse(self.errors())
        self.build(BILLING, PAYMENTS, CLIENTS)
        self.hook.assert_not_called()
        for env in ("STAGE", "PROD"):
            tasks = self.build(BILLING, PAYMENTS, CLIENTS, env=env)
            for action, route, db, flow in zip(
                tasks, ("billing", "analytics", "crm"), ("dwh", "analytics", "dwh"),
                ("billing__clients", "billing__payments", "crm__clients"), strict=True,
            ):
                self.hook.reset_mock()
                if (env, route) == ("STAGE", "analytics"):
                    self.cursor.fetchone.side_effect = [(CLUSTERS[env], db, "r10_analytics", "r10_analytics")]
                    with self.assertRaises(self.factory.PolicyError):
                        action(run_id="run")
                    self.cursor.execute.assert_called_once_with(self.runtime.access.SESSION_SQL)
                    self.hook.reset_mock()
                    self.runner(env, db, route)
                    self.cursor.fetchall.return_value = [("split", "airflow_fdw", "runner", True)]
                    with self.assertRaises(self.factory.PolicyError):
                        action(run_id="run")
                    self.cursor.execute.assert_called_with(self.runtime.access.VERSION_SQL)
                    self.hook.reset_mock()
                self.runner(env, db, route)
                action(run_id="run")
                self.hook.assert_called_once_with(postgres_conn_id=f"pg_{db}_{env.lower()}")
                self.cursor.execute.assert_any_call(self.runtime.access.OWNER_SQL)
                self.cursor.execute.assert_any_call(self.runtime.access.VERSION_SQL)
                self.conn.set_session.assert_called_once_with(isolation_level="READ COMMITTED", autocommit=True)
                self.cursor.execute.assert_called_with("CALL etl.retention(%s)", (flow,))

    def test_no_rules(self):
        self.rows("crm", lambda rows: rows[0].update(retention_col=None, retention_interval=None))
        self.rows("crm", lambda rows: [env.pop("retention_interval") for env in rows[0]["envs"].values()])
        self.assertFalse(self.errors())
        empty, = self.build("no_targets")
        with self.assertLogs(self.factory.__name__, level="INFO") as log:
            empty(run_id="run")
        self.assertIn("Очистка не требуется", log.output[0])
        self.variable.return_value = "PROD"
        with self.assertRaisesRegex(self.runtime.ConfigError, "DagRun"):
            empty(run_id="run")
        self.hook.assert_not_called()

    def test_failed_project_and_healthy_billing(self):
        self.rows("crm", lambda rows: rows[0].update(profile="State-replace"))
        self.rows("billing", lambda rows: rows[0].update(RULE))
        self.assertEqual(set(self.errors()), {"crm"})
        clean, error = self.build(BILLING, "error_crm")
        with self.assertRaisesRegex(self.runtime.ConfigError, "crm.*flows/.*retention"):
            error(run_id="run")
        self.hook.assert_not_called()
        self.runner(route="billing")
        clean(run_id="run")
        self.cursor.execute.assert_called_with("CALL etl.retention(%s)", ("billing__clients",))

    def test_invalid_project_name_still_has_a_task(self):
        invalid = "wrong name"
        (self.root / invalid / "etl/config").mkdir(parents=True)
        self.assertEqual(set(self.errors()), {invalid})
        task_id = self.factory._error_id(invalid)
        self.assertRegex(task_id, r"^invalid_project_[a-f0-9]{64}$")
        _, error = self.build(CLIENTS, task_id)
        with self.assertRaisesRegex(self.runtime.ConfigError, "wrong name"):
            error(run_id="run")
        self.hook.assert_not_called()

    def test_shared_target_one_owner(self):
        self.shared(enabled=True)
        self.assertFalse(self.errors())
        self.build(CLIENTS)

    def test_disabled_second_owner_rejected(self):
        self.shared(**RULE)
        self.assertEqual(set(self.errors()), {"crm", "billing"})
        for error in self.build("error_billing", "error_crm"):
            with self.assertRaisesRegex(self.runtime.ConfigError, "несколько владельцев retention"):
                error(run_id="run")
        self.hook.assert_not_called()

    def test_disabled_neighbor_without_rule_still_needs_state_upsert(self):
        self.shared(profile="State-replace")
        self.assertEqual(set(self.errors()), {"crm", "billing"})
        for error in self.build("error_billing", "error_crm"):
            with self.assertRaisesRegex(self.runtime.ConfigError, "несовместимая цель retention"):
                error(run_id="run")
        self.hook.assert_not_called()

    def test_reject_changes_before_hook(self):
        self.assertFalse(self.errors())
        clean, = self.build(CLIENTS)
        run, labels = self.metadata.return_value
        for key in ("flow_id", "cutoff", "postgres_conn_id", "environment"):
            self.metadata.return_value = self.runtime.Run("run", "manual", {key: "other"}), labels
            with self.assertRaisesRegex(self.runtime.ConfigError, "conf"):
                clean(run_id="run")
        self.metadata.return_value = run, labels
        for value in ("PROD", None):
            self.variable.return_value = value
            with self.assertRaises(self.runtime.ConfigError):
                clean(run_id="run")
        self.variable.return_value = "DEV"
        for name in ("crm/etl/config/envs/dev.yaml", "ora_pg_etl/core/factory.py"):
            path = self.root / name
            content = path.read_bytes()
            path.write_bytes(content + (b"  - id: crm__products\n    enabled: invalid\n"
                                        if name.endswith(".yaml") else b"# update\n"))
            with self.assertRaises(self.runtime.ConfigError):
                clean(run_id="run")
            path.write_bytes(content)
        self.hook.assert_not_called()

    def test_pause_pending_and_generation(self):
        clean, = self.build(CLIENTS)
        self.active.return_value = False
        confirmed = self.records.return_value.pop("crm__clients")
        with self.assertRaises(Skipped):
            clean(run_id="run")
        self.active.assert_called_once_with("crm_load_clients")
        self.records.return_value["crm__clients"] = confirmed
        self.active.return_value = True
        self.marker.return_value = {"attempt_id": "a" * 32}
        with self.assertRaisesRegex(self.runtime.ConfigError, "сверки"):
            clean(run_id="run")
        self.marker.return_value = None
        self.marker.side_effect = ValueError("private")
        with self.assertRaisesRegex(self.runtime.ConfigError, "сверку"):
            clean(run_id="run")
        self.marker.side_effect = None
        known = self.records.return_value
        old = known["crm__clients"]
        for values in (dict(phase="pending"), dict(generation="a" * 32), dict(registration="bad")):
            known["crm__clients"] = replace(old, **values)
            with self.assertRaises(self.runtime.ConfigError):
                clean(run_id="run")
        known.clear()
        with self.assertRaises(self.runtime.ConfigError):
            clean(run_id="run")
        self.hook.assert_not_called()

    def test_new_task_cannot_join_old_run(self):
        clean, = self.build(CLIENTS)
        original = self.metadata.return_value
        old = self.records.return_value["crm__clients"]
        self.rows("billing", lambda rows: rows[0].update(RULE))
        added, _ = self.build(BILLING, CLIENTS)
        self.records.return_value["crm__clients"] = old
        original[1][BILLING] = self.metadata.return_value[1][BILLING]
        self.metadata.return_value = original
        with self.assertRaisesRegex(self.runtime.ConfigError, "DagRun"):
            added(run_id="run")
        self.hook.assert_not_called()
        # Сбой Billing после постановки в очередь не отменяет старую задачу CRM.
        (self.root / "billing/etl/config/envs/dev.yaml").unlink()
        self.runner()
        clean(run_id="run")
        self.cursor.execute.assert_called_with("CALL etl.retention(%s)", ("crm__clients",))

    def test_pause_or_busy_under_lock(self):
        clean, = self.build(CLIENTS)
        self.runner(locked=False)
        with self.assertRaisesRegex(self.runtime.ConfigError, "занята"):
            clean(run_id="run")
        self.runner()
        self.active.side_effect = [True, False]
        with self.assertRaises(Skipped):
            clean(run_id="run")
        self.assertEqual(self.conn.close.call_count, 2)
        self.assertFalse(any(c.args[0].startswith("CALL") for c in self.cursor.execute.call_args_list))

    def test_session_rejected_before_call(self):
        self.assertFalse(self.errors())
        clean, = self.build(CLIENTS)
        for facts in (None, (CLUSTERS["STAGE"], "dwh", "airflow_fdw", "airflow_fdw"),
                      (CLUSTERS["DEV"], "analytics", "airflow_fdw", "airflow_fdw"),
                      (CLUSTERS["DEV"], "dwh", "r10_billing", "r10_billing"),
                      (CLUSTERS["DEV"], "dwh", "airflow_fdw", "other")):
            self.hook.reset_mock()
            self.cursor.fetchone.return_value = facts
            with self.assertRaises(self.factory.PolicyError):
                clean(run_id="run")
            self.cursor.execute.assert_called_once_with(self.runtime.access.SESSION_SQL)
            self.cursor.close.assert_called_once_with()
            self.conn.close.assert_called_once_with()

    def test_call_and_failed_batch(self):
        self.assertFalse(self.errors())
        clean, = self.build(CLIENTS)
        failure = RuntimeError("test-marker")
        failure.pgcode = "23503"
        for error in (None, failure):
            self.hook.reset_mock()
            self.runner()
            self.cursor.execute.side_effect = [None, None, None, None, error]
            if error:
                with self.assertRaisesRegex(RuntimeError, "23503") as raised:
                    clean(run_id="run")
                self.assertNotIn("test-marker", str(raised.exception))
            else:
                self.assertIsNone(clean(run_id="run"))
            self.assertEqual(self.hook.mock_calls, [
                call(postgres_conn_id="pg_dwh_dev"), call().get_conn(),
                call().get_conn().set_session(isolation_level="READ COMMITTED", autocommit=True),
                call().get_conn().cursor(),
                call().get_conn().cursor().execute(self.runtime.access.SESSION_SQL),
                call().get_conn().cursor().fetchone(),
                call().get_conn().cursor().execute(self.runtime.access.OWNER_SQL),
                call().get_conn().cursor().fetchone(),
                call().get_conn().cursor().execute(self.runtime.access.VERSION_SQL),
                call().get_conn().cursor().fetchall(),
                call().get_conn().cursor().execute(
                    "SELECT pg_catalog.pg_try_advisory_lock_shared(pg_catalog.hashtextextended(%s, 0))",
                    ("crm__clients",)),
                call().get_conn().cursor().fetchone(),
                call().get_conn().cursor().execute("CALL etl.retention(%s)", ("crm__clients",)),
                call().get_conn().cursor().close(), call().get_conn().close(),
            ])
