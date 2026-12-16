"""Проекты Р10 на исходных YAML и на изолированных испорченных копиях."""

from dataclasses import asdict, replace
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

import yaml

from etl.airflow_dags.ora_pg_etl.core.scripts.config import ConfigError, load_config
from etl.airflow_dags.ora_pg_etl.core.scripts.project_config import ENVIRONMENTS, SERVICE_DAGS, load_project, name_conflicts
if __package__:
    from .test_profiles import BASE, MATRIX
else:
    from test_profiles import BASE, MATRIX


ROOT = Path(__file__).resolve().parents[2]
EXAMPLES = ROOT / "tests/fixtures/r10/02"
DB = {"conn_id": "runner", "admin_conn_id": "admin"}
ROW = BASE | {"id": "crm__demo", "postgres": "dwh", "enabled": False}
ENV = {"postgres": {"dwh": DB}, "integrations": []}


class Examples(unittest.TestCase):
    def test_spec_example(self):
        spec = (ROOT / "specs/ЯДРО-ETL-ТЗ.md").read_text(encoding="utf-8")
        section = spec.split("## 9. Обвязка")[1].split("## 10.")[0]
        base, override = [part.split("```")[0] for part in section.split("```yaml\n")[1:]]
        with TemporaryDirectory() as tmp:
            directory = Path(tmp) / "crm/etl/config"
            (directory / "envs").mkdir(parents=True)
            (directory / "integrations.base.yaml").write_text(base)
            (directory / "envs/dev.yaml").write_text(override)
            flow, = load_project("crm", "DEV", directory)
            self.assertTrue(flow.table.enabled)
            self.assertEqual(flow.dag_id, "crm_load_orders")
            self.assertEqual(flow.table.load_mode, "incremental")
            self.assertEqual(flow.admin_conn_id, "pg_crm_dev_admin")

    def test_original_sections(self):
        document = (ROOT / "docs/airflow-dags.md").read_text(encoding="utf-8")
        projects = {}
        for project in ("crm", "billing"):
            path = EXAMPLES / "original" / project / "etl/config"
            files = sorted(path.rglob("*.yaml"))
            self.assertEqual(len(files), 4)
            for file in files:
                self.assertIn("```yaml\n" + file.read_text(encoding="utf-8") + "```", document)
            for env in ENVIRONMENTS:
                projects[project, env] = load_project(project, env, path)
        self.assertEqual(len(projects), 6)
        flows = [f for rows in projects.values() for f in rows]
        self.assertEqual(len(flows), 9)
        self.assertEqual(name_conflicts(flows), {})
        self.assertEqual([(f.env, f.table.id) for f in flows if not f.table.enabled],
                         [("DEV", "billing__payments")])
        for env, schedule, interval, batch in (("DEV", "0 9 * * *", "3 days", 1000),
                                                ("STAGE", "0 */3 * * *", "7 days", 10000),
                                                ("PROD", "*/15 * * * *", "365 days", 50000)):
            crm, = projects["crm", env]
            billing, payments = projects["billing", env]
            self.assertEqual((crm.planning.schedule, crm.table.retention_interval, crm.table.retention_batch),
                             (schedule, interval, batch))
            for entry in crm, billing:
                self.assertEqual(entry.env, env)
                self.assertEqual(entry.table.id, entry.project + "__clients")
                self.assertEqual(entry.dag_id, entry.project + "_load_clients")
                self.assertEqual(entry.dag_filename, f"dag_{entry.dag_id}.py")
                self.assertEqual(entry.retention_task_id, "clean_" + entry.table.id)
                self.assertEqual(entry.postgres, "dwh")
                self.assertEqual(entry.planning.postgres_conn_id, f"pg_{entry.project}_{env.lower()}")
                self.assertEqual(entry.admin_conn_id, entry.planning.postgres_conn_id + "_admin")
                self.assertTrue(asdict(entry.table).keys().isdisjoint(
                    {"postgres", "admin_conn_id", "project", "env", "dag_id", *asdict(entry.planning)}))
            self.assertEqual(payments.postgres, "analytics")
        prod = projects["billing", "PROD"][1]
        self.assertEqual(prod.planning.schedule, "*/5 * * * *")
        self.assertEqual(prod.planning.postgres_conn_id, "pg_analytics_prod")
        self.assertEqual(prod.admin_conn_id, "pg_analytics_prod_admin")

    def test_shared(self):
        for env in ENVIRONMENTS:
            for project, short, name in (("crm", "export_results", "results"),
                                         ("billing", "export_balances", "balances")):
                base = EXAMPLES / "original" / project / "etl/config"
                shared = EXAMPLES / "shared" / project / "etl/config"
                rows = load_project(project, env, shared)
                self.assertEqual(rows[:-1], load_project(project, env, base))
                out = rows[-1]
                self.assertEqual(out.table.id, f"{project}__{short}")
                self.assertEqual(out.table.direction, "pg2oracle")
                self.assertTrue(out.table.enabled)
                self.assertEqual((out.table.source, out.table.target),
                                 (f"{project}.{name}", f"oracle_{project}.{name}"))
                self.assertEqual(out.postgres, "dwh")
                self.assertEqual(out.planning.postgres_conn_id, rows[0].planning.postgres_conn_id)

    def test_autonomous(self):
        script = """
import sys
def audit(event, args):
    if event in ("socket.connect", "socket.getaddrinfo"):
        raise RuntimeError(event)
sys.addaudithook(audit)
for module in ("airflow", "psycopg", "psycopg2", "pglast"):
    sys.modules[module] = None
from etl.airflow_dags.ora_pg_etl.core.scripts.project_config import load_project
load_project("billing", "PROD", "tests/fixtures/r10/02/shared/billing/etl/config")
"""
        subprocess.run([sys.executable, "-c", script], check=True, cwd=ROOT, timeout=15)


class Project(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.directory = self.write()
        self.base = self.directory / "integrations.base.yaml"
        self.env = self.directory / "envs/dev.yaml"

    def write(self, project="crm", rows=(ROW,), override=ENV):
        directory = self.root / project / "etl/config"
        (directory / "envs").mkdir(exist_ok=True, parents=True)
        (directory / "integrations.base.yaml").write_text(yaml.safe_dump(rows), encoding="utf-8")
        (directory / "envs/dev.yaml").write_text(yaml.safe_dump(override), encoding="utf-8")
        return directory

    def read(self):
        return load_project("crm", "DEV", self.directory)

    def reject(self, *expected):
        with self.assertRaises(ConfigError) as raised:
            self.read()
        message = str(raised.exception)
        for word in ("crm", "DEV", str(self.directory), *expected):
            self.assertIn(word, message)
        self.assertNotIn("secret_marker", message)

    def test_merge_postgres_and_null(self):
        custom = ROW | {"safety_lag": "1 hour", "load_cols": ["id"], "enabled": True}
        self.write(rows=[custom, ROW | {"id": "crm__next"}], override={
            "postgres": {"dwh": DB, "other": {"conn_id": "other", "admin_conn_id": "owner"}},
            "integrations": [{"id": "crm__next", "enabled": True},
                             {"id": "crm__demo", "enabled": False, "postgres": "other", "safety_lag": None}],
        })
        first, second = self.read()
        self.assertEqual((first.table.id, second.table.id), ("crm__demo", "crm__next"))
        self.assertIsNone(first.table.safety_lag)
        self.assertEqual(first.table.load_cols, ("id",))
        self.assertFalse(first.table.enabled)
        self.assertTrue(second.table.enabled)
        self.assertEqual((first.postgres, first.planning.postgres_conn_id, first.admin_conn_id),
                         ("other", "other", "owner"))
        self.assertEqual(second.planning.postgres_conn_id, "runner")

    def test_profiles_and_disabled(self):
        for direction, profile, mode, write, delete in MATRIX:
            with self.subTest(direction=direction, profile=profile):
                row = ROW | {"direction": direction, "profile": profile}
                if mode == "incremental":
                    row["watermark_col"] = "stamp"
                if write == "upsert":
                    row["key_cols"] = ["id"]
                self.write(rows=[row])
                entry, = self.read()
                self.assertFalse(entry.table.enabled)
                self.assertEqual((entry.table.load_mode, entry.table.write_mode, entry.table.delete_check_mode),
                                 (mode, write, delete))
        for key, value in (("timezone", "Europe/Nowhere"), ("schedule", "0 0 31 2 *"),
                           ("source", "x"), ("write_mode", "secret_marker"), ("row_hash", True),
                           ("profile", "unknown"), ("enabled", None), ("postgres", None),
                           ("postgres_conn_id", "lab"), ("admin_conn_id", "admin"), ("password", "secret_marker")):
            with self.subTest(key=key):
                self.write(override=ENV | {"integrations": [{"id": ROW["id"], key: value}]})
                self.reject("dev.yaml", ROW["id"], key)
        self.write(rows=[ROW | {"profile": "History-diff", "direction": "pg2oracle"}])
        self.reject(ROW["id"], "direction")
        self.write(rows=[ROW | {"schedule": False}], override=ENV | {"integrations": [ROW]})
        self.reject("integrations.base.yaml", ROW["id"], "schedule")

    def test_invalid_routes_and_no_legacy_fallback(self):
        for field in DB:
            for value in (None, False, [], "", "postgres://secret_marker", "x" * 251):
                with self.subTest(field=field, value=value):
                    self.write(override=ENV | {"postgres": {"dwh": DB | {field: value}}})
                    self.reject("dev.yaml", ROW["id"], field)
            incomplete = {k: v for k, v in DB.items() if k != field}
            self.write(override=ENV | {"postgres": {"dwh": incomplete}})
            self.reject("dev.yaml", ROW["id"], field)
        self.write(override=ENV | {"postgres": {"dwh": {"conn_id": "x" * 250, "admin_conn_id": "y" * 250}}})
        self.assertEqual(len(self.read()[0].admin_conn_id), 250)
        self.write(override=ENV | {"postgres": {"dwh": DB, "unused": {"conn_id": "runner"}}})
        self.reject("unused", "admin_conn_id")
        self.write(override=ENV | {"postgres": {}})
        self.reject("dev.yaml", "postgres", ROW["id"])
        self.write(rows=[{k: v for k, v in ROW.items() if k != "postgres"}],
                   override=ENV | {"integrations": [ROW]})
        self.reject("integrations.base.yaml", "postgres", ROW["id"])
        self.write(rows=[ROW | {"postgres_conn_id": "lab"}])
        self.reject("postgres_conn_id")
        with self.assertRaises(ConfigError):
            load_config("dev", config_dir=self.directory)

    def test_invalid_structure_and_ids(self):
        for override, field in (([], "словарь"), ({"postgres": {}}, "integrations"),
                                ({"integrations": []}, "postgres"), (ENV | {"postgres": []}, "postgres"),
                                (ENV | {"integrations": None}, "integrations"), (ENV | {"extra": 1}, "extra"),
                                (ENV | {"integrations": [{"id": "crm__absent"}]}, "crm__absent"),
                                (ENV | {"integrations": [ROW, ROW]}, "повтор id"),
                                (ENV | {"postgres": {"dwh": DB | {"password": "secret_marker"}}}, "password"),
                                (ENV | {"postgres": {True: DB}}, "postgres")):
            with self.subTest(field=field):
                self.write(override=override)
                self.reject("dev.yaml", field)
        for flow_id in (None, True, 123, [], "", "other__demo", "crm__", "demo", "crm__a/b", "crm__a b"):
            with self.subTest(flow_id=flow_id):
                self.write(rows=[ROW | {"id": flow_id}])
                self.reject("integrations.base.yaml", "id")
        self.write(rows=[ROW, ROW])
        self.reject(ROW["id"], "повтор id")

    def test_duplicates_syntax_and_tags(self):
        for data, expected in (
            ("postgres: {}\n'postgres': {}\nintegrations: []", "повтор"),
            ("postgres: {dwh: {}, 'dwh': {}}\nintegrations: []", "повтор"),
            ("postgres: {dwh: {conn_id: a, conn_id: b}}\nintegrations: []", "повтор"),
            ("postgres: {}\nintegrations: [{id: crm__demo, id: crm__demo}]", "повтор"),
            ("postgres: {}\nintegrations: [{id: crm__demo, enabled: true, 'enabled': false}]", "повтор"),
            ("postgres: {}\nintegrations: [{id: crm__demo, <<: {enabled: true}}]", "имя поля"),
            ("postgres: !!python/object:builtins.dict {}\nintegrations: []", "словарь"),
            ("postgres: {}\nintegrations: &rows [*rows]", "словарь"),
            ("[secret_marker", "YAML"),
        ):
            with self.subTest(data=data):
                self.env.write_text(data, encoding="utf-8")
                self.reject("dev.yaml", expected)
        self.env.write_bytes(b"\xff")
        self.reject("dev.yaml", "UTF-8")
        self.write()
        self.base.write_text("- id: crm__demo\n  postgres: dwh\n  postgres: other\n", encoding="utf-8")
        self.reject("integrations.base.yaml", "повтор", "postgres")

    def test_path_and_selected_environment(self):
        for env in (None, True, [], "", "dev", " DEV", "QA", "../DEV", "STAGE", "PROD"):
            with self.subTest(env=env), self.assertRaises(ConfigError):
                load_project("crm", env, self.directory)
        for project in (None, True, "", "billing", "../crm", "crm/.."):
            with self.subTest(project=project), self.assertRaises(ConfigError):
                load_project(project, "DEV", self.directory)
        with self.assertRaises(ConfigError) as error:
            load_project("crm", "postgres://secret_marker", self.directory)
        self.assertNotIn("secret_marker", str(error.exception))
        reserved = self.write("ora_pg_etl", [{"id": "ora_pg_etl__demo"}])
        with self.assertRaisesRegex(ConfigError, "служебное"):
            load_project("ora_pg_etl", "DEV", reserved)
        with self.assertRaises(ConfigError):
            load_project("crm", "DEV", self.directory / "../config")
        for path in (self.env, self.base, self.directory / "envs", self.directory,
                     self.directory.parent, self.directory.parent.parent):
            with self.subTest(path=path):
                moved = path.rename(path.with_name("outside"))
                path.symlink_to(moved)
                try:
                    self.reject("config_dir")
                finally:
                    path.unlink()
                    moved.rename(path)

    def test_project_isolation(self):
        self.env.write_text("[]", encoding="utf-8")
        self.reject("dev.yaml")
        # tzdata может превысить глубину импорта вложенных модулей.
        self.write(rows=[ROW | {"timezone": "foo/" * 360 + "UTC"}])
        self.reject("timezone")
        directory = self.write("billing", [ROW | {"id": "billing__demo"}])
        entry, = load_project("billing", "DEV", directory)
        self.assertEqual(entry.dag_id, "billing_load_demo")

    def test_full_names_and_airflow_limits(self):
        project = "crm__team"
        short = "new__orders_load_all-v2.1"
        directory = self.write(project, [ROW | {"id": f"{project}__{short}"}])
        item, = load_project(project, "DEV", directory)
        self.assertEqual(item.dag_filename, f"dag_{project}_load_{short}.py")
        longest = "crm__" + "x" * 237
        self.write(rows=[ROW | {"id": longest}])
        item, = self.read()
        self.assertEqual(len("DAG:" + item.dag_id), 250)
        self.assertLessEqual(len(item.dag_filename.encode()), 255)
        self.assertLessEqual(len(item.retention_task_id), 250)
        self.write(rows=[ROW | {"id": longest + "x"}])
        self.reject("DAG:", "250")

    def test_ambiguous_joins_report_both_owners(self):
        for delimiter, field in (("__", "id"), ("_load_", "dag_id")):
            project = "crm" + delimiter + "west"
            self.write(rows=[ROW | {"id": f"crm__west{delimiter}demo"}])
            path = self.write(project, [ROW | {"id": f"{project}__demo"}])
            left, = self.read()
            right, = load_project(project, "DEV", path)
            errors = name_conflicts([left, right])
            self.assertEqual(errors.keys(), {"crm", project})
            for flow in (left, right):
                self.assertIn(f": {field} ", errors[flow.project][0])
                self.assertIn(flow.table.id, errors[flow.project][0])
        for dag in SERVICE_DAGS:
            self.assertIn("crm", name_conflicts([replace(left, dag_id=dag)]))
