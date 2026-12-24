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
        self.base = self.root / "crm/etl/config/flows/crm__products.yaml"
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
        self.import_factory()
        self.addCleanup(self.hook.assert_not_called)

    def import_factory(self):
        # Каждый новый разбор должен импортировать пакет из проверяемой поставки.
        self.enterContext(patch.object(sys, "path", [str(self.root), *sys.path]))
        for name in list(sys.modules):
            if name == "ora_pg_etl" or name.startswith("ora_pg_etl."):
                del sys.modules[name]
        self.factory = import_module("ora_pg_etl.core.factory")
        self.enterContext(patch.object(self.factory.runtime, "records", return_value={}))

    def parse(self, project="crm"):
        path = self.root / project / "etl" / f"dag_{project}_etl.py"
        namespace = runpy.run_path(str(path))
        return {key: dag for key, dag in namespace.items() if isinstance(dag, SimpleNamespace)}

    def test_git_sync_revision_switch(self):
        repo = self.root / "repo"
        first = shutil.copytree(DAGS, self.root / ".worktrees/first/dags")
        second = shutil.copytree(DAGS, self.root / ".worktrees/second/dags")
        dev = second / "crm/etl/config/flows/crm__clients.yaml"
        dev.write_text(dev.read_text(encoding="utf-8").replace("0 9 * * *", "0 8 * * *"), encoding="utf-8")
        repo.symlink_to(".worktrees/first")
        self.root = repo / "dags"
        self.import_factory()
        self.assertEqual(self.parse()["crm_load_clients"].schedule[0], "0 9 * * *")
        original = self.operator.call_args.kwargs["op_kwargs"]["config_dir"]
        self.assertEqual(original, str(first / "crm/etl/config"))

        pending = repo.with_name("next")
        pending.symlink_to(".worktrees/second")
        pending.replace(repo)
        self.dag.reset_mock()
        with self.assertRaises(self.factory.runtime.ConfigError):
            self.parse()
        self.dag.assert_not_called()

        self.import_factory()
        self.assertEqual(self.parse()["crm_load_clients"].schedule[0], "0 8 * * *")
        self.assertEqual(self.operator.call_args.kwargs["op_kwargs"]["config_dir"],
                         str(second / "crm/etl/config"))
        with self.assertRaises(self.factory.runtime.ConfigError):
            self.factory.build_project_dags(first / "crm/etl/dag_crm_etl.py")
        with self.assertRaises(self.factory.runtime.ConfigError):
            self.factory.runtime.parse_loads("crm", original)

    def test_invalid_entrypoint(self):
        entry = self.root / "crm/etl/dag_crm_etl.py"
        wrong = entry.with_name("dag_billing_etl.py")
        shutil.copyfile(entry, wrong)
        for path in (wrong, self.root / "crm/../crm/etl/dag_crm_etl.py",
                     self.root / "missing/etl/dag_missing_etl.py"):
            with self.subTest(path=path), self.assertRaises(self.factory.runtime.ConfigError):
                self.factory.build_project_dags(path)
        self.variable.assert_not_called()
        self.dag.assert_not_called()

    def test_reject_links_inside_project_tree(self):
        for relative in ("crm", "crm/etl", "crm/etl/dag_crm_etl.py", "crm/etl/config",
                         "crm/etl/config/envs/dev.yaml", "ora_pg_etl/policy.json"):
            with self.subTest(relative=relative):
                path = self.root / relative
                moved = path.rename(path.with_suffix(".other"))
                try:
                    path.symlink_to(moved)
                    with self.assertRaises(self.factory.runtime.ConfigError):
                        self.parse()
                finally:
                    path.unlink()
                    moved.rename(path)
        self.dag.assert_not_called()

    def test_single_read_and_independent_dags(self):
        with patch.object(Path, "read_text", autospec=True, side_effect=Path.read_text) as read:
            dags = self.parse()
        self.variable.assert_called_once_with("environment")
        self.assertEqual([c.args[0] for c in read.call_args_list if c.args[0].suffix == ".yaml"],
                         [p for name in ("billing", "crm") for root in [self.root / name / "etl/config"]
                          for p in (root / "envs/dev.yaml", *sorted((root / "flows").glob("*.yaml")))])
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
                project="crm", flow_id=name.replace("_load_", "__"), config_dir=str(self.base.parent.parent)))

    def test_yaml_change_without_new_entrypoint(self):
        self.assertIn("crm_load_products", self.parse())
        with self.base.open("a", encoding="utf-8") as stream:
            stream.write("envs:\n  DEV: {enabled: false}\n")
        with self.base.with_name("crm__orders.yaml").open("w") as stream:
            stream.write("""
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
