"""Разбор настоящих точек входа без подключения к Airflow и ETL."""

from contextlib import nullcontext
from importlib import import_module
from pathlib import Path
import runpy
import shutil
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch


DAGS = Path(__file__).resolve().parents[2] / "etl/airflow_dags"


class Factory(unittest.TestCase):
    def setUp(self):
        directory = self.enterContext(TemporaryDirectory())
        self.root = shutil.copytree(DAGS, Path(directory) / "dags")
        self.dev = self.root / "crm/etl/config/envs/dev.yaml"
        self.base = self.root / "crm/etl/config/integrations.base.yaml"
        self.variable = Mock(return_value="DEV")
        self.hook, self.operator = Mock(), Mock()
        self.dag = Mock(side_effect=lambda **kw: nullcontext(SimpleNamespace(**kw)))
        self.enterContext(patch.dict(sys.modules, {
            "airflow": SimpleNamespace(DAG=self.dag),
            "airflow.models": SimpleNamespace(Variable=SimpleNamespace(get=self.variable)),
            "airflow.providers.postgres.hooks.postgres": SimpleNamespace(PostgresHook=self.hook),
            "airflow.operators.python": SimpleNamespace(PythonOperator=self.operator),
            "airflow.timetables.trigger": SimpleNamespace(
                CronTriggerTimetable=lambda cron, timezone: (cron, timezone)),
            "pendulum": SimpleNamespace(datetime=Mock()),
        }))
        self.enterContext(patch.object(sys, "path", [str(self.root), *sys.path]))
        self.factory = import_module("ora_pg_etl.core.factory")
        self.enterContext(patch.object(self.factory.runtime, "records", return_value={}))
        self.addCleanup(self.hook.assert_not_called)

    def parse(self, project="crm"):
        path = self.root / project / "etl" / f"dag_{project}_etl.py"
        namespace = runpy.run_path(str(path))
        return {key: dag for key, dag in namespace.items() if isinstance(dag, SimpleNamespace)}

    def test_single_read_and_independent_dags(self):
        with patch.object(Path, "read_text", autospec=True, side_effect=Path.read_text) as read:
            dags = self.parse()
        self.variable.assert_called_once_with("environment")
        self.assertEqual([c.args[0] for c in read.call_args_list if c.args[0].suffix == ".yaml"],
                         [self.base, self.dev])
        expected = {"crm_load_clients": "0 9 * * *", "crm_load_export_results": "0 6 * * *",
                    "crm_load_products": "0 4 * * *"}
        self.assertEqual(list(dags), sorted(expected))
        self.assertEqual(self.dag.call_count, 3)
        for (name, dag), invocation in zip(dags.items(), self.operator.call_args_list, strict=True):
            self.assertEqual(dag.dag_id, name)
            self.assertEqual(dag.tags, ["etl", "crm"])
            self.assertEqual(dag.schedule, (expected[name], "Europe/Moscow"))
            self.assertTrue(dag.is_paused_upon_creation)
            self.assertFalse(dag.auto_register or dag.catchup)
            self.assertEqual(dag.max_active_runs, 1)
            task = invocation.kwargs
            self.assertEqual((task["task_id"], task["retries"], task["do_xcom_push"]), ("load", 2, False))
            self.assertIs(task["python_callable"], self.factory._execute_load)
            self.assertEqual(task["op_kwargs"], dict(
                project="crm", flow_id=name.replace("_load_", "__"), config_dir=str(self.base.parent)))

    def test_yaml_change_without_new_entrypoint(self):
        self.assertIn("crm_load_products", self.parse())
        with self.dev.open("a", encoding="utf-8") as stream:
            stream.write("  - id: crm__products\n    enabled: false\n")
        with self.base.open("a", encoding="utf-8") as stream:
            stream.write("""
- id: crm__orders
  postgres: dwh
  direction: oracle2pg
  source: oracle_crm.orders
  target: crm.orders
  profile: State-incremental
  key_cols: [id]
  watermark_col: updated_at
  schedule: "0 * * * *"
  timezone: UTC
  enabled: true
""")
        dags = self.parse()
        self.assertNotIn("crm_load_products", dags)
        self.assertEqual(dags["crm_load_orders"].schedule, ("0 * * * *", "UTC"))

    def test_failed_project_isolated(self):
        self.dev.write_text("[broken", encoding="utf-8")
        with self.assertRaises(self.factory.runtime.ConfigError):
            self.parse()
        self.dag.assert_not_called()
        self.assertEqual(set(self.parse("billing")),
                         {"billing_load_clients", "billing_load_export_balances", "billing_load_payments"})

    def test_stage_split_and_single_without_connection(self):
        self.variable.return_value = "STAGE"
        self.assertEqual(set(self.parse("billing")),
                         {"billing_load_clients", "billing_load_export_balances", "billing_load_payments"})
        self.hook.assert_not_called()

    def test_environment_and_entrypoint(self):
        self.variable.return_value = "dev"
        with self.assertRaises(self.factory.runtime.ConfigError):
            self.parse()
        self.variable.side_effect = KeyError
        with self.assertRaises(self.factory.runtime.ConfigError):
            self.parse()
        self.variable.side_effect = None
        self.variable.return_value = "DEV"
        with self.assertRaises(self.factory.runtime.ConfigError):
            self.factory.build_project_dags(DAGS / "crm/etl/dag_crm_etl.py")
        self.dag.assert_not_called()
