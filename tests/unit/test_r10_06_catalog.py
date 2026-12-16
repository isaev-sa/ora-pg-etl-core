"""Р10.06. Локальная имитация Airflow, без scheduler и PostgreSQL."""

import importlib
import os
from pathlib import Path
import shutil
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import yaml

from etl.airflow_dags.ora_pg_etl.core import runtime
from etl.airflow_dags.ora_pg_etl.core.scripts import access_policy, catalog, config, project_config


FIXTURES = Path(__file__).resolve().parents[1] / "fixtures/r10"
CRM = Path("crm/etl/config")
CLIENT = "crm__clients"
INDEX = Path("ora_pg_etl/catalog")


class CatalogTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        base = Path(tmp.name)
        self.projects = shutil.copytree(FIXTURES / "02/shared", base / "projects")
        self.policy = base / "policy.json"
        shutil.copyfile(FIXTURES / "03/policy.json", self.policy)
        self.root = base / "dags"
        self.get = Mock(return_value="DEV")
        airflow = SimpleNamespace(Variable=SimpleNamespace(get=self.get))
        self.enterContext(patch.dict(sys.modules, {"airflow.models": airflow}))
        self.enterContext(patch.dict(os.environ, ETL_ENV="PROD"))

    def build(self, root=None):
        return catalog.compile_catalog(self.projects, self.policy, root or self.root)

    def parse(self, root=None):
        return runtime.parse_flow("crm", CLIENT, (root or self.root) / CRM)

    def run_load(self, root=None):
        return runtime.check_load("crm", CLIENT, (root or self.root) / CRM, run_id="manual")

    def bind(self, parsed, task="load", conf=None):
        run = runtime.Run("manual", "manual", conf or {})
        read = Mock(return_value=(run, {task: parsed.binding.task_display_name(task)}))
        self.enterContext(patch.object(runtime, "_metadata", read))
        return read

    def test_package_and_reproducible_build(self):
        for name in ("__pycache__", "ora_pg_etl", ".git"):
            (self.projects / name / "etl").mkdir(parents=True)
        (self.projects / "other").mkdir()
        (self.projects / CRM / "ignore.txt").write_text("test-marker")
        first = self.build()
        self.assertFalse(first.errors)
        self.assertEqual(len(first.entries), 5)
        self.assertEqual(sum(f.table.enabled for f in first.entries), 4)
        other = self.root.with_name("again")
        self.assertEqual(first, self.build(other))

        def files(path):
            return {p.relative_to(path): p.read_bytes() for p in path.rglob("*") if p.is_file()}

        self.assertEqual(files(self.root), files(other))
        self.assertFalse((self.root / CRM / "ignore.txt").exists())
        with self.assertRaises(config.ConfigError):
            self.build()
        with self.assertRaises(config.ConfigError):
            self.build(self.projects / "dags")
        with patch.object(sys, "path", [str(self.root), *sys.path]), patch.dict(sys.modules):
            lib = importlib.import_module("ora_pg_etl.core.runtime")
            for module in ("etl_load", "etl_retention", "etl_reconcile"):
                importlib.import_module("ora_pg_etl.core." + module)
            self.assertNotIn("ora_pg_etl.core.scripts.check_db", sys.modules)
            self.get.assert_not_called()
            parsed = lib.parse_flow("crm", CLIENT, self.root / CRM)
            self.assertEqual(parsed.flow.dag_id, "crm_load_clients")
            with self.assertRaises(lib.ConfigError):
                lib.parse_flow("crm", CLIENT, other / CRM)

    def test_inaccessible_project(self):
        lstat = Path.lstat

        def deny(path):
            if path == self.projects / "crm/etl":
                raise PermissionError
            return lstat(path)

        with patch.object(Path, "lstat", deny):
            result = self.build()
        self.assertEqual(set(result.errors), {"crm"})
        self.assertIn("crm/etl", result.errors["crm"][0])
        self.assertEqual([entry.project for entry in result.entries], ["billing"] * 3)

    def test_policy_snapshot(self):
        self.build()
        data = catalog.Catalog.open(self.root)
        original = access_policy.load_policy(self.policy)
        policy = self.root / INDEX / "policy.json"
        read = Path.read_bytes

        def swap(path):
            content = read(path)
            if path == policy:
                path.write_bytes(content.replace(b"r10-dev-dwh", b"other-installation"))
            return content

        with patch.object(Path, "read_bytes", swap):
            self.assertEqual(data.verify(), original)
        with self.assertRaises(config.ConfigError):
            data.verify()

    def test_environments_and_runner(self):
        self.build()
        for env in project_config.ENVIRONMENTS:
            self.get.return_value = env
            parsed = self.parse()
            self.assertEqual(parsed.binding.env, env)
            self.assertIn(parsed.flow, project_config.load_project("crm", env, self.projects / CRM))
            read = self.bind(parsed, conf={"direction": "oracle2pg"})
            route = self.run_load()
            read.assert_called_once_with("crm_load_clients", "manual")
            self.assertEqual(route.grant.rule.conn_id, "pg_crm_" + env.lower())
            cursor = Mock()
            role = "r10_crm"
            cursor.fetchone.return_value = (*route.grant.rule.identity, role, role)
            runtime.verify_runner(cursor, route.grant)
            cursor.execute.assert_called_once_with(access_policy.SESSION_SQL)
            for facts in (None, ("other", "dwh", role, role), (*route.grant.rule.identity, role, "other")):
                cursor.fetchone.return_value = facts
                with self.assertRaises(access_policy.PolicyError):
                    runtime.verify_runner(cursor, route.grant)
        self.assertEqual(self.get.call_count, 6)
        self.get.assert_called_with("environment")

    def test_bad_variable(self):
        self.build()
        self.bind(self.parse())
        for value in ("dev", " DEV", "QA", "PROD\n", "", True, None, ["STAGE"]):
            self.get.return_value = value
            for action in (self.parse, self.run_load, lambda: runtime.parse_projects(self.root)):
                with self.subTest(value=value), self.assertRaises(config.ConfigError):
                    action()
        self.get.side_effect = KeyError("test-marker")
        with self.assertRaises(config.ConfigError) as error:
            self.run_load()
        self.assertNotIn("test-marker", str(error.exception))

    def test_worker_reimport_and_dagrun(self):
        self.build()
        read = self.bind(self.parse())
        self.get.return_value = "PROD"
        self.assertEqual(self.parse().binding.env, "PROD")
        with self.assertRaisesRegex(config.ConfigError, "DagRun"):
            self.run_load()
        self.get.return_value = "DEV"
        change = self.projects / CRM / "envs/dev.yaml"
        change.write_bytes(change.read_bytes() + b"\n")
        new_root = self.root.with_name("new")
        self.build(new_root)
        self.assertNotEqual(self.parse().binding.version, self.parse(new_root).binding.version)
        with self.assertRaisesRegex(config.ConfigError, "DagRun"):
            self.run_load(new_root)
        read.return_value = (runtime.Run("manual", "manual", {}), {"load": "load"})
        with self.assertRaisesRegex(config.ConfigError, "DagRun"):
            self.run_load()
        read.side_effect = RuntimeError("test-marker")
        with self.assertRaisesRegex(config.ConfigError, "DagRun"):
            self.run_load()

    def test_conf_and_effective_direction(self):
        self.build()
        parsed = self.parse()
        for key in ("environment", "env", "project", "flow_id", "config_dir", "conn_id"):
            self.bind(parsed, conf={key: "DEV"})
            with self.assertRaises(config.ConfigError):
                self.run_load()
        self.bind(parsed, conf={"direction": "pg2oracle"})
        with self.assertRaises(access_policy.PolicyError):
            self.run_load()
        with self.assertRaisesRegex(config.ConfigError, "выключена"):
            runtime.check_load("billing", "billing__payments", self.root / "billing/etl/config", run_id="manual")

    def test_admin_and_retention(self):
        result = self.build()
        parsed = runtime.parse_projects(self.root)
        self.assertEqual(parsed.binding.version, result.version)
        self.assertEqual([p.project for p in parsed.projects], ["billing", "crm"])
        self.get.assert_called_once_with("environment")
        self.bind(parsed, "admin", {"project": "billing"})
        service = runtime.check_service(self.root, "ora_pg_etl_admin", "admin", "manual",
                                        allowed_conf=("project",))
        selected = service.project(service.dag_run.conf["project"])
        self.assertEqual(selected.flows, project_config.load_project("billing", "DEV", selected.config_dir))
        with self.assertRaises(config.ConfigError):
            service.project("../crm")
        source = selected.config_dir / "envs/dev.yaml"
        source.write_bytes(source.read_bytes() + b" ")
        with self.assertRaisesRegex(config.ConfigError, "dev.yaml"):
            service.project("billing")
        task = "clean_" + CLIENT
        read = self.bind(parsed, task)
        route = runtime.check_retention(self.root, "crm", CLIENT, run_id="manual")
        self.assertTrue(route.grant.retention)
        read.return_value[1]["removed"] = "removed [PROD other]"
        with self.assertRaisesRegex(config.ConfigError, "DagRun"):
            runtime.check_retention(self.root, "crm", CLIENT, run_id="manual")

    def test_tampered_files_and_paths(self):
        self.build()
        self.bind(self.parse())
        files = [INDEX / "index.json", INDEX / "version", INDEX / "policy.json",
                 "ora_pg_etl/core/runtime.py", CRM / "integrations.base.yaml", CRM / "envs/dev.yaml",
                 CRM / "catalog/dev/flows.json", CRM / "catalog/dev" / catalog._flow_file(CLIENT)]
        for relative in files:
            path = self.root / relative
            content = path.read_bytes()
            path.write_bytes(content + b" ")
            with self.subTest(relative=relative), self.assertRaises(config.ConfigError):
                self.run_load()
            path.write_bytes(content)
            moved = path.rename(path.with_suffix(".elsewhere"))
            path.symlink_to(moved)
            with self.subTest(relative=relative), self.assertRaises(config.ConfigError):
                self.run_load()
            path.unlink()
            moved.rename(path)
        for project, flow in (("../crm", CLIENT), ("crm", "../../etc"), ("crm", "billing__clients")):
            with self.assertRaises(config.ConfigError):
                runtime.parse_flow(project, flow, self.root / CRM)
        (self.root / CRM / "envs/dev.yaml").unlink()
        with self.assertRaisesRegex(config.ConfigError, "dev.yaml"):
            self.parse()
        billing, crm = runtime.parse_projects(self.root).projects
        self.assertTrue(crm.errors)
        self.assertEqual(len(billing.flows), 3)

    def test_isolated_incomplete_build(self):
        self.build()
        self.bind(runtime.parse_flow("billing", "billing__clients", self.root / "billing/etl/config"))
        env = self.projects / CRM / "envs/dev.yaml"
        for case, text in (("yaml", "[test-marker"), ("policy", env.read_text().replace("pg_crm", "other"))):
            env.write_text(text)
            root = self.root.with_name(case)
            result = self.build(root)
            self.assertEqual(set(result.errors), {"crm"})
            self.assertFalse((root / CRM).exists())
            self.assertEqual(len(result.entries), 3)
            billing, crm = runtime.parse_projects(root).projects
            self.assertFalse(billing.errors)
            self.assertEqual(crm.flows, ())
            self.assertIn("dev.yaml", crm.errors[0])
            self.assertIn("DEV", crm.errors[0])
            self.assertNotIn("test-marker", str(crm.errors))
            runtime.check_load("billing", "billing__clients", root / "billing/etl/config", run_id="manual")
            with self.assertRaisesRegex(config.ConfigError, "crm"):
                self.parse(root)
        env.unlink()
        env.symlink_to(env.with_name("stage.yaml"))
        self.assertIn("crm", self.build(self.root.with_name("symlink")).errors)

    def test_conflicts_include_disabled_and_both_projects(self):
        for delimiter, field in (("__", "id"), ("_load_", "dag_id")):
            other = f"crm{delimiter}west"
            for project, flow in (("crm", f"crm__west{delimiter}demo"), (other, f"{other}__demo")):
                path = self.projects / project / "etl/config"
                (path / "envs").mkdir(parents=True, exist_ok=True)
                row = dict(id=flow, postgres="dwh", source="oracle_crm.clients", target="crm.clients",
                           profile="State-replace", schedule="0 1 * * *", timezone="UTC", enabled=False)
                (path / "integrations.base.yaml").write_text(yaml.safe_dump([row]))
                for env in project_config.ENVIRONMENTS:
                    params = {"conn_id": "pg_crm_dev", "admin_conn_id": "pg_crm_dev_admin"}
                    data = dict(postgres={"dwh": params}, integrations=[])
                    (path / f"envs/{env.lower()}.yaml").write_text(yaml.safe_dump(data))
            result = self.build(self.root.with_name(field))
            self.assertEqual(set(result.errors), {"crm", other})
            for messages in result.errors.values():
                self.assertIn(f": {field} ", "\n".join(messages))
            shutil.rmtree(self.projects / other)

    def test_retention_collision(self):
        path = self.projects / CRM / "integrations.base.yaml"
        rows = yaml.safe_load(path.read_bytes())
        rows.append(dict(rows[0], id="crm__second"))
        path.write_text(yaml.safe_dump(rows))
        errors = self.build().errors
        self.assertEqual(set(errors), {"crm"})
        self.assertTrue(all("retention" in error for error in errors["crm"]))

    def test_100_flows_no_yaml_on_import(self):
        base = self.projects / CRM / "integrations.base.yaml"
        rows = yaml.safe_load(base.read_bytes())
        rows.extend(dict(rows[1], id=f"crm__extra_{i}") for i in range(95))
        base.write_text(yaml.safe_dump(rows))
        with patch.object(config, "_compose", wraps=config._compose) as compose:
            built = self.build()
            self.assertEqual(len(built.entries), 100)
            self.assertEqual(compose.call_count, 12)
        reads = []
        original = Path.read_bytes

        def count(path):
            reads.append(path)
            return original(path)

        with patch.object(Path, "read_bytes", count), patch.object(config, "_compose", side_effect=AssertionError):
            for entry in built.entries:
                directory = self.root / entry.project / "etl/config"
                parsed = runtime.parse_flow(entry.project, entry.table.id, directory)
                self.assertEqual(parsed.flow, entry)
        self.assertFalse(any(path.suffix == ".yaml" for path in reads))
        self.assertEqual(len(reads), 400)
        self.assertEqual(self.get.call_count, 100)
        self.get.assert_called_with("environment")
