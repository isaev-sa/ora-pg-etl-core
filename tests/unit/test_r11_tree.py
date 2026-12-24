"""Автономный импорт рабочего дерева вне репозитория."""

from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest


DAGS = Path(__file__).resolve().parents[2] / "etl/airflow_dags"


class Tree(unittest.TestCase):
    def test_package_and_examples(self):
        with TemporaryDirectory() as tmp:
            subprocess.run([sys.executable, "-I", "-c", """
import sys
from pathlib import Path
root = Path(sys.argv[1])
sys.path.insert(0, str(root))
for name in ('etl', 'airflow', 'psycopg2', 'pglast'):
    sys.modules[name] = None
from ora_pg_etl.core import admin, factory, retention, reconcile, runtime
from ora_pg_etl.core.scripts import project_config, access_policy
policy = access_policy.load_policy(root / 'ora_pg_etl/policy.json')
for env in project_config.ENVIRONMENTS:
    for name in ('crm', 'billing'):
        flows = project_config.load_project(name, env, root / name / 'etl/config')
        assert len(flows) == 3 and all(f.table.enabled for f in flows)
        assert {f.table.direction for f in flows} == {'oracle2pg', 'pg2oracle'}
        assert all(f.table.id != 'crm__orders' for f in flows)
        assert any(r.project == name and r.env == env for r in policy)
""", str(DAGS)], cwd=tmp, check=True)


class Projects(unittest.TestCase):
    def setUp(self):
        import shutil
        from etl.airflow_dags.ora_pg_etl.core.scripts import project_config
        self.api = project_config
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = shutil.copytree(DAGS, Path(tmp.name) / "dags")
        self.policy = project_config.read_policy(self.root)

    def test_isolation_and_scope(self):
        (self.root / "crm/etl/config/envs/prod.yaml").write_text("[broken")
        for env in ("DEV", "STAGE"):
            loaded = self.api.projects(self.root, env, self.policy)
            self.assertEqual([len(p.flows) for p in loaded], [3, 3])
        billing, crm = self.api.projects(self.root, "PROD", self.policy)
        self.assertTrue(crm.errors)
        self.assertEqual(len(billing.flows), 3)

    def test_missing_grant(self):
        policy = tuple(r for r in self.policy if r.postgres != "analytics")
        billing, crm = self.api.projects(self.root, "DEV", policy)
        self.assertIn("billing__payments", str(billing.errors))
        self.assertNotIn("pg_analytics_dev", str(billing.errors))
        self.assertEqual(len(billing.flows), 2)
        self.assertEqual(len(crm.flows), 3)

    def test_shared_owner_even_disabled(self):
        from dataclasses import replace
        rules = tuple(replace(r, targets=(*r.targets, "crm")) if r.project == "billing"
                      else r for r in self.policy)
        path = self.root / "billing/etl/config/flows/billing__peer.yaml"
        with path.open("a") as stream:
            stream.write("""
  postgres: dwh
  source: oracle_billing.clients
  target: crm.clients
  profile: State-full
  key_cols: [id]
  schedule: "0 6 * * *"
  timezone: UTC
  enabled: false
  retention_col: updated_at
  retention_interval: 3 days
""")
        for project in self.api.projects(self.root, "DEV", rules):
            self.assertIn("несколько владельцев", str(project.errors))
            self.assertTrue(project.flows)
            self.assertTrue(all(f.table.target != "crm.clients" for f in project.flows))

    def test_permission_error_is_local(self):
        from unittest.mock import patch
        exists = Path.exists

        def probe(path):
            if path == self.root / "crm/etl/config":
                raise PermissionError
            return exists(path)

        with patch.object(Path, "exists", probe):
            billing, crm = self.api.projects(self.root, "DEV", self.policy)
        self.assertTrue(crm.errors)
        self.assertEqual(len(billing.flows), 3)
