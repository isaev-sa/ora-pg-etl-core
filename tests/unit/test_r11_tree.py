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
