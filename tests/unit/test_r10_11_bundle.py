"""Р10.11. Сборка и защита предыдущего результата без Airflow."""

from contextlib import redirect_stderr, redirect_stdout
from hashlib import sha256
from io import StringIO
from pathlib import Path
import runpy
import shutil
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import yaml

from etl.airflow_dags.ora_pg_etl.core import runtime
from etl.airflow_dags.ora_pg_etl.core.scripts import build_dags, catalog
from etl.airflow_dags.ora_pg_etl.core.scripts.config import ConfigError


_FIXTURES = Path(__file__).resolve().parents[1] / "fixtures/r10"
_CONFIG = Path("crm/etl/config")
_ENV = _CONFIG / "envs/dev.yaml"
_CLIENTS = Path("crm/etl/dag_crm_load_clients.py")


def _files(directory):
    return {str(path.relative_to(directory)): path.read_bytes() for path in directory.rglob("*") if path.is_file()}


class BundleTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.projects = shutil.copytree(_FIXTURES / "02/shared", self.root / "projects")
        self.policy = self.root / "policy.json"
        shutil.copyfile(_FIXTURES / "03/policy.json", self.policy)
        self.output = self.root / "out"
        self.dags = self.output / "dags"

    def build(self, output=None):
        return build_dags.build_dags(self.projects, self.policy, output or self.output)

    def cli(self, output, *options):
        message = StringIO()
        with redirect_stdout(message), redirect_stderr(message):
            code = build_dags.main(["--projects", str(self.projects), "--policy", str(self.policy),
                                    "--output", str(output), *options])
        return code, message.getvalue()

    def test_repeated_build_and_content(self):
        for file in ("crm/etl/dag_foreign.py", "crm/etl/config/private.txt", ".env"):
            (self.projects / file).write_bytes(b"test-marker")
        source = _files(self.projects)
        first = self.build()
        self.assertFalse(first.errors)
        saved = _files(self.output)
        other = self.root / "other"
        self.assertEqual(self.build(other), first)
        self.assertEqual(_files(other), saved)
        self.assertEqual(self.cli(self.output), (0, f"Потоков: 5. Версия каталога: {first.version}\n"))
        self.assertEqual(_files(self.output), saved)
        self.assertEqual(_files(self.projects), source)
        self.assertNotIn(b"test-marker", b"".join(saved.values()))
        files = _files(self.dags)
        manifest = "".join(f"{sha256(body).hexdigest()}  ./{name}\n" for name, body in sorted(files.items()))
        self.assertEqual(saved["ora_pg_etl.sha256"], manifest.encode())
        self.assertEqual(files["ora_pg_etl/catalog/version"], first.version.encode())
        self.assertEqual(files["ora_pg_etl/catalog/policy.json"], self.policy.read_bytes())
        for name in source:
            if name.endswith(".yaml"):
                self.assertEqual(files[name], source[name])
        self.assertEqual({Path(name).name for name in files if Path(name).name.startswith("dag_")}, {
            "dag_ora_pg_etl_admin.py", "dag_ora_pg_etl_retention.py",
            "dag_billing_load_clients.py", "dag_billing_load_payments.py", "dag_billing_load_export_balances.py",
            "dag_crm_load_clients.py", "dag_crm_load_export_results.py",
        })
        self.assertNotIn(b"globals().update", b"".join(files.values()))
        self.assertNotIn("ora_pg_etl/core/scripts/build_dags.py", files)

    def test_yaml_only_add_disabled_then_remove(self):
        first = self.build()
        saved = _files(self.output)
        base = self.projects / _CONFIG / "integrations.base.yaml"
        old = base.read_bytes()
        rows = yaml.safe_load(old)
        rows.append(dict(rows[1], id="crm__new.part-1"))
        base.write_text(yaml.safe_dump(rows), encoding="utf-8")
        added = self.build()
        self.assertNotEqual(added.version, first.version)
        self.assertFalse(added.entries[-1].table.enabled)
        self.assertEqual(len(added.entries), 6)
        path = self.dags / "crm/etl/dag_crm_load_new.part-1.py"
        factory = Mock(return_value=None)
        with patch.dict(sys.modules, {"ora_pg_etl.core.factory": SimpleNamespace(build_load=factory)}):
            self.assertIsNone(runpy.run_path(str(path))["dag"])
        factory.assert_called_once_with("crm", "crm__new.part-1", self.dags / _CONFIG)
        base.write_bytes(old)
        self.assertEqual(self.build(), first)
        self.assertEqual(_files(self.output), saved)

    def test_isolated_diagnostic_and_cli_status(self):
        self.build()
        saved = _files(self.output)
        (self.projects / _ENV).write_text("[private-test-marker")
        diagnostic = self.root / "diagnostic"
        for output, options in ((self.output, []), (diagnostic, ["--diagnostic"])):
            code, message = self.cli(output, *options)
            self.assertEqual(code, 1)
            self.assertIn("crm/etl/config/envs/dev.yaml", message)
            self.assertNotIn("private-test-marker", message)
        self.assertEqual(self.cli(self.output, "--diagnostic")[0], 1)
        self.assertEqual(_files(self.output), saved)
        rejected = self.root / "failed"
        self.assertEqual(self.cli(rejected)[0], 1)
        self.assertFalse(rejected.exists())
        self.assertFalse((diagnostic / "dags/crm").exists())
        files = _files(diagnostic)
        self.assertNotIn(b"private-test-marker", b"".join(files.values()))
        self.assertEqual(len([name for name in files if "/dag_" in name]), 5)

    def test_collision_and_unsafe_id(self):
        config = self.projects / _CONFIG
        other = self.projects / "crm_load_x/etl/config"
        shutil.copytree(config, other)
        for folder, prefix, new in ((config, "crm__", "crm__x_load_"), (other, "crm__", "crm_load_x__")):
            for file in folder.rglob("*.yaml"):
                file.write_bytes(file.read_bytes().replace(prefix.encode(), new.encode()))
        result = self.build()
        for project in ("crm", "crm_load_x"):
            self.assertIn("dag_id crm_load_x_load_clients", str(result.errors[project]))
        self.assertFalse(self.output.exists())
        base = config / "integrations.base.yaml"
        base.write_bytes(base.read_bytes().replace(b"crm__x_load_clients", b"crm__../../escape'"))
        self.assertIn("id", str(self.build().errors["crm"]))
        self.assertFalse(self.output.exists())

    def test_refuse_overlap_symlink_or_unmanaged_folder(self):
        self.output.mkdir()
        file = self.output / "dag_foreign.py"
        file.write_bytes(b"keep")
        link = self.root / "link"
        link.symlink_to(self.root / "new")
        saved = _files(self.root)
        for output in (self.projects, self.projects / "sub", self.root, self.output, link, link / "child"):
            with self.subTest(output=output), self.assertRaises(ConfigError):
                self.build(output)
        self.assertEqual(_files(self.root), saved)
        self.assertFalse((self.root / "new").exists())

    def test_refuse_foreign_files_and_modified_results(self):
        self.build()
        for path in (self.output / "notes", self.dags / "crm/etl/dag_other.py", self.dags / ".hidden"):
            path.write_text("keep")
            with self.assertRaises(ConfigError):
                self.build()
            self.assertEqual(path.read_text(), "keep")
            path.unlink()
        extra = self.dags / "other"
        extra.mkdir()
        with self.assertRaises(ConfigError):
            self.build()
        extra.rmdir()
        entry = self.dags / _CLIENTS
        entry.write_text("modified")
        with self.assertRaises(ConfigError):
            self.build()
        self.assertEqual(entry.read_text(), "modified")
        entry.unlink()
        entry.symlink_to(self.projects / _ENV)
        with self.assertRaises(ConfigError):
            self.build()
        self.assertTrue(entry.is_symlink())

    def test_invalid_policy_and_incomplete_or_stale_package(self):
        self.build()
        saved = _files(self.output)
        compile_catalog = catalog.compile_catalog
        for file in ("ora_pg_etl/catalog/version", "ora_pg_etl/core/admin.py",
                     "ora_pg_etl/core/scripts/project_db.py", str(_ENV)):
            def corrupt(projects, policy, root):
                result = compile_catalog(projects, policy, root)
                (root / file).write_bytes(b"changed")
                return result

            with self.subTest(file=file), patch.object(catalog, "compile_catalog", corrupt):
                with self.assertRaises(ConfigError):
                    self.build()
            self.assertEqual(_files(self.output), saved)
        package = catalog.prepare_package

        def incomplete(root):
            core = package(root)
            (core / "retention.py").unlink()
            return core

        with patch.object(catalog, "prepare_package", incomplete), self.assertRaises(ConfigError):
            self.build()
        self.policy.write_text("[")
        self.assertEqual(self.cli(self.output)[0], 1)
        self.assertEqual(_files(self.output), saved)

    def test_stale_entry_and_yaml(self):
        self.build()
        entry = self.dags / _CLIENTS
        old = entry.read_bytes()
        env = self.projects / _ENV
        env.write_bytes(env.read_bytes().replace(b"0 9 ", b"0 8 "))
        self.build()
        current = entry.read_bytes()
        entry.write_bytes(old)
        factory = Mock()
        with patch.dict(sys.modules, {"ora_pg_etl.core.factory": SimpleNamespace(build_load=factory)}):
            with self.assertRaisesRegex(RuntimeError, "Версии"):
                runpy.run_path(str(entry))
        factory.assert_not_called()
        entry.write_bytes(current)
        (self.dags / _ENV).write_text("stale")
        with patch.object(runtime, "_environment", return_value="DEV"), patch.object(runtime, "_metadata") as read:
            with self.assertRaisesRegex(ConfigError, "контрольная сумма"):
                runtime.check_load("crm", "crm__clients", self.dags / _CONFIG, run_id="manual")
            read.assert_not_called()

    def test_cleanup_error_after_replacement(self):
        old = self.build()
        env = self.projects / _ENV
        env.write_bytes(env.read_bytes().replace(b"0 9 ", b"0 8 "))
        remove = shutil.rmtree

        def fail_backup(path, *args, **kwargs):
            if Path(path).name.startswith(".ora_pg_etl-old-"):
                raise PermissionError("private")
            return remove(path, *args, **kwargs)

        with patch.object(shutil, "rmtree", fail_backup):
            code, message = self.cli(self.output)
        backup, = self.root.glob(".ora_pg_etl-old-*")
        self.assertEqual(code, 0)
        self.assertIn("Сборка установлена", message)
        self.assertIn(backup.name, message)
        self.assertNotIn("private", message)
        self.assertEqual(catalog.Catalog.open(backup / "dags").version, old.version)
        self.assertNotEqual(catalog.Catalog.open(self.dags).version, old.version)
        self.assertEqual((self.dags / _ENV).read_bytes(), env.read_bytes())

    def test_restore_previous_after_failed_rename(self):
        self.build()
        saved = _files(self.output)
        rename = Path.rename

        def fail_new(path, target):
            if path.name == "release" and target == self.output:
                raise OSError("test")
            return rename(path, target)

        with patch.object(Path, "rename", fail_new), self.assertRaises(OSError):
            self.build()
        self.assertEqual(_files(self.output), saved)
        self.assertEqual({f.name for f in self.root.iterdir()}, {"projects", "policy.json", "out"})
