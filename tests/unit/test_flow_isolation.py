"""Локальность повреждений и неизменяемый состав уже созданного DagRun."""

from dataclasses import replace
from pathlib import Path
from shutil import copytree
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from etl.airflow_dags.ora_pg_etl.core import admin, factory, runtime
from etl.airflow_dags.ora_pg_etl.core.scripts import project_config
from route_fixture import demo_route

ROOT = Path(__file__).resolve().parents[2] / "etl/airflow_dags"


class Isolation(unittest.TestCase):
    def setUp(self):
        self.root = copytree(ROOT, Path(self.enterContext(TemporaryDirectory())) / "dags")
        self.directory = self.root / "crm/etl/config"
        self.path = self.directory / "flows/crm__clients.yaml"
        self.enterContext(patch.object(runtime, "__file__", str(self.root / "ora_pg_etl/core/runtime.py")))
        self.enterContext(patch.object(runtime, "_environment", return_value="DEV"))
        self.snapshot = runtime.parse_projects(self.root)
        self.known = {f.table.id: replace(runtime.candidate(f, self.snapshot.policy, demo_route(f)), phase="ready")
                      for f in self.snapshot.flows}
        self.records = self.enterContext(patch.object(runtime, "records", return_value=self.known))

    def test_isolated_invalid_file_and_unavailable_directory(self):
        self.path.write_text("[bad")
        partial = runtime.parse_projects(self.root)
        self.assertEqual(len(partial.flows), 5)
        self.assertEqual(partial.projects[1].rejections[0].flow_id, self.path.stem)
        self.assertFalse(partial.projects[1].unavailable)
        listing = Path.iterdir

        def fail(path):
            if path == self.path.parent:
                raise PermissionError
            return listing(path)

        with patch.object(Path, "iterdir", fail):
            billing, crm = runtime.parse_projects(self.root).projects
        self.assertTrue(crm.unavailable)
        self.assertFalse(crm.flows)
        self.assertEqual(len(billing.flows), 3)

    def test_corrupt_variable_and_factory_exception(self):
        def read(env, ids, *, corrupt):
            corrupt.add(runtime.record_key(env, self.path.stem))
            return self.known

        self.records.side_effect = read
        with (patch.object(factory, "_CORE_DIR", self.root / "ora_pg_etl/core"),
              patch.object(factory, "__file__", str(self.root / "ora_pg_etl/core/factory.py")),
              patch.object(factory, "_load_dag", side_effect=[RuntimeError(), "healthy"]),
              self.assertLogs(factory.__name__)):
            dags = factory.build_project_dags(self.directory.parent / "dag_crm_etl.py")
        self.assertEqual(dags, {"crm_load_products": "healthy"})
        self.records.assert_called_once()

    def test_queued_changed_and_new_id(self):
        for task in ("sync", "admin"):
            labels = self.snapshot.binding.labels(task)
            self.path.write_text(self.path.read_text().replace("1000\n", "2222\n"))
            self.path.with_name("crm__extra.yaml").write_text(
                self.path.with_name("crm__products.yaml").read_text())
            with patch.object(runtime, "_metadata", return_value=(runtime.Run("run", "manual", {}), labels)):
                result, _ = runtime.queued(runtime.parse_projects(self.root), "dag", task, "run", ())
            self.assertEqual({r.flow_id for r in result.projects[1].rejections}, {"crm__extra", self.path.stem})
            self.assertEqual({f.table.id for f in result.projects[1].flows}, {"crm__products", "crm__export_results"})

    def test_admin_broken_before_publication(self):
        self.path.write_text("[bad")
        partial = runtime.parse_projects(self.root)
        request = runtime.Run("run", "manual", {"operation": "apply", "project": "crm", "postgres": "dwh"})
        for expected in ("dwh", "metadata"):
            labels = partial.binding.labels("admin")
            with (self.subTest(database=expected),
                  patch.object(runtime, "_metadata", return_value=(request, labels)),
                  patch.object(admin, "_database"), patch.object(admin, "_report") as report,
                  patch("etl.airflow_dags.ora_pg_etl.core.sync.manage") as manage):
                manage.return_value = [unittest.mock.Mock(ok=True)]
                with self.assertRaises(admin._Rejected):
                    admin._execute(self.root, "run")
                self.assertEqual(report.call_args_list[0].kwargs["postgres"], expected)
                selected = manage.call_args.args[0].projects[1].flows
                self.assertEqual({f.table.id for f in selected}, {"crm__products", "crm__export_results"})
            self.known.pop(self.path.stem, None)

    def test_chunked_queue_rejects_lost_part(self):
        billing, crm = self.snapshot.projects
        template = crm.flows[-1]
        many = tuple(replace(template, table=replace(template.table, id=f"crm__flow_{n}"),
                             dag_id=f"crm_load_flow_{n}") for n in range(100))
        snapshot = replace(self.snapshot, projects=(billing, replace(crm, flows=many)))
        names = snapshot.binding.labels("sync")
        self.assertGreater(len(names), 1)
        self.assertLessEqual(max(map(len, names.values())), 2000)
        run = runtime.Run("run", "scheduled", {})
        with patch.object(runtime, "_metadata", return_value=(run, names)):
            self.assertEqual(runtime.queued(snapshot, "dag", "sync", "run", ()), (snapshot, run))
            names.pop("scope_1")
            with self.assertRaises(runtime.ConfigError):
                runtime.queued(snapshot, "dag", "sync", "run", ())

    def test_conflict_with_corrupt_name_in_other_project(self):
        # Имена двух разрешённых файлов схлопываются в один dag_id.
        other = self.root / "crm_load_west/etl/config"
        (other / "flows").mkdir(parents=True)
        (other / "envs").mkdir()
        (other / "envs/dev.yaml").write_text("postgres: {}")
        (other / "flows/crm_load_west__products.yaml").write_text("[bad")
        self.path.with_name("crm__west_load_products.yaml").write_text(
            self.path.with_name("crm__products.yaml").read_text())
        rows = project_config.projects(self.root, "DEV", self.snapshot.policy, only="crm")
        self.assertEqual(rows[0].flows, self.snapshot.projects[1].flows)
        self.assertIn("dag_id", str(rows[0].errors))
