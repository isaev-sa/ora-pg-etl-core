"""Проверки самого интеграционного теста без запуска Docker."""

import json
import os
from hashlib import sha256
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

INTEGRATION = Path(__file__).resolve().parents[1] / "integration"
sys.path.insert(0, str(INTEGRATION))
import fixtures
import lab
import replace


class Preflight(unittest.TestCase):
    def test_airflow_snapshot(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "req.txt"
            path.write_text("task INFO - Python 3.12.4\ntask INFO - /example/python\n"
                            "task INFO - psycopg2-binary==2.9.9\ntask INFO - external==1.0\n",
                            encoding="utf-8")
            packages = "external==1.0\npglast==7.25\npsycopg2-binary==2.9.9"
            with patch.object(lab, "execute", side_effect=["Python 3.12.4", packages]):
                lab._check_snapshot(path)
            for python, freeze in [
                ("Python 3.12.5", packages), ("Python 3.12.4", packages.replace("2.9.9", "2.9.10")),
                ("Python 3.12.4", packages.replace("external==1.0\n", "")),
                ("Python 3.12.4", packages.replace("pglast==7.25\n", "")),
                ("Python 3.12.4", packages + "\nunexpected==1.0"),
            ]:
                with self.subTest(python=python, freeze=freeze), patch.object(
                        lab, "execute", side_effect=[python, freeze]), self.assertRaises(AssertionError):
                    lab._check_snapshot(path)

    def test_optimized_python_stops_before_docker(self):
        for script, flags, optimize in [
            ("replace.py", ["-O"], ""), ("replace.py", [], "1"),
            ("fixtures.py", ["-O"], ""), ("fixtures.py", [], "1"),
        ]:
            result = subprocess.run(
                [sys.executable, *flags, str(INTEGRATION / script)],
                env={**os.environ, "PATH": "", "PYTHONOPTIMIZE": optimize},
                text=True, capture_output=True,
            )
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("PYTHONOPTIMIZE", result.stderr)

    def test_wrong_version_before_init(self):
        for oracle, postgres, xe, reason in [
            ("21.3.0.0.0", "170005", False, "Oracle 19"),
            ("19.3.0.0.0", "170005", True, "Oracle 21"),
            ("21.3.0.0.0", "170004", True, "PostgreSQL 17.5"),
        ]:
            with self.subTest(reason=reason), patch.object(lab, "oracle", return_value=oracle), \
                 patch.object(lab, "pg", return_value=postgres), patch.object(lab, "execute") as execute:
                with self.assertRaisesRegex(AssertionError, reason):
                    lab.prepare(xe)
                execute.assert_not_called()

    def test_first_call_uses_reinstalled_sql(self):
        events = []
        with patch.object(lab, "oracle", return_value="19.3.0.0.0"), \
             patch.object(lab, "pg", side_effect=["170005", RuntimeError("broken SQL")]), \
             patch.object(lab, "verify_mounts"), \
             patch.object(lab, "execute", side_effect=lambda service, *a: events.append(service)):
            with self.assertRaisesRegex(RuntimeError, "broken SQL"):
                lab.prepare(xe=False)
        self.assertEqual(events, ["oracle", "postgres"])

    def test_wrong_mount_before_init(self):
        for status in ("healthy []", "starting []"):
            with self.subTest(status=status), patch.object(lab, "oracle", return_value="21.3.0.0.0"), \
                 patch.object(lab, "pg", return_value="170005"), patch.object(lab, "initialize") as init, \
                 patch.object(lab.subprocess, "check_output", side_effect=("oracle-id", status)):
                with self.assertRaisesRegex(AssertionError, "oracle"):
                    lab.prepare(xe=True)
                init.assert_not_called()

    def test_stale_files(self):
        for service, remote, names in [
            ("postgres", "/etl", ["04_retention.sql"]),
            ("airflow", "/opt/airflow/dags", ["ora_pg_etl/.airflowignore",
                                              "crm/etl/config/flows/crm__clients.yaml",
                                              "crm/etl/config/envs/dev.yaml", "crm/etl/dag_crm_etl.py"]),
        ]:
            with TemporaryDirectory() as directory:
                root = Path(directory)
                for name in names:
                    path = root / name
                    path.parent.mkdir(parents=True, exist_ok=True)
                    path.write_text(name, encoding="utf-8")
                files = "\n".join(f"{remote}/{name}" for name in names)
                hashes = "\n".join(f"{sha256(name.encode()).hexdigest()}  {remote}/{name}" for name in names)
                with patch.object(lab, "execute", side_effect=[files, hashes]):
                    lab._verify_files(service, root, Path(remote))
                for name in names:
                    with self.subTest(name=name), patch.object(lab, "execute", side_effect=[files, hashes]):
                        (root / name).write_text("changed", encoding="utf-8")
                        with self.assertRaisesRegex(AssertionError, name):
                            lab._verify_files(service, root, Path(remote))
                        (root / name).write_text(name, encoding="utf-8")
                with patch.object(lab, "execute", return_value=files + "\n" + remote + "/old.py"):
                    with self.assertRaisesRegex(AssertionError, "состав"):
                        lab._verify_files(service, root, Path(remote))

    def test_deployed_policy_matches_template_and_cluster(self):
        relative = Path("ora_pg_etl/policy.json")
        remote = Path("/opt/airflow/dags")
        template = (INTEGRATION.parents[1] / "etl/airflow_dags" / relative).read_bytes()
        cluster = "7412345678901234567"
        with TemporaryDirectory() as tmp, patch.object(lab, "pg", return_value=cluster):
            root = Path(tmp)
            (root / relative.parent).mkdir()
            (root / relative).write_bytes(template)
            rules = json.loads(template)
            for rule in rules:
                if rule["env"] == "DEV":
                    rule["installation"] = cluster

            def verify():
                data = (json.dumps(rules, indent=2, ensure_ascii=False) + "\n").encode()
                file = str(remote / relative)
                hashes = f"{sha256(data).hexdigest()}  {file}"
                with patch.object(lab, "execute", side_effect=[file, hashes]):
                    lab._verify_files("airflow", root, remote)

            verify()
            for field in ("installation", "conn_id"):
                previous = rules[0][field]
                rules[0][field] = "7400000000000000001"
                with self.assertRaisesRegex(AssertionError, "policy.json"):
                    verify()
                rules[0][field] = previous
            for invalid in (
                template.replace(b'"env": "DEV"', b'"env": "PROD", "env": "DEV"', 1),
                template.replace(b'"installation": "7400000000000000001",', b"", 1),
                template.replace(b"7400000000000000001", b"7412345678901234567", 1),
            ):
                (root / relative).write_bytes(invalid)
                with self.assertRaisesRegex(AssertionError, "policy.json"):
                    verify()

    def test_database_selection(self):
        with patch.object(lab, "execute") as execute:
            lab.pg("SELECT 1")
            self.assertEqual(execute.call_args.args[-1], "dwh")
            lab.pg("SELECT 1", database="analytics")
            self.assertEqual(execute.call_args.args[-1], "analytics")
            with self.assertRaises(ValueError):
                lab.pg("SELECT 1", database="unknown")
            self.assertEqual(execute.call_count, 2)


class RepeatInit(unittest.TestCase):
    def test_missing_event_before_init_is_detected(self):
        row = '["repeat","2025-01-02 00:00:00.000000"]\n'
        for db, local, remote in [("PostgreSQL", row, row * 2), ("Oracle", row * 2, row)]:
            with self.subTest(db=db), patch.object(fixtures, "pg", return_value=local), \
                 patch.object(fixtures, "oracle", return_value=remote):
                with self.assertRaisesRegex(AssertionError, db):
                    fixtures.check_events()

    def test_lost_data_is_detected(self):
        for damaged in ("row_state", "in", "out"):
            with self.subTest(damaged=damaged):
                data = {"row_state": "marker", "in": [[11, "birch"]], "out": [[21, "pine"]]}

                def read(sql):
                    self.assertIn("etl.row_state", sql)
                    return data["row_state"]

                def initialize(setup):
                    data[damaged] = []

                with patch.object(replace, "initialize", initialize), \
                     patch.object(replace, "pg", read), patch.object(replace, "target", data.get):
                    with self.assertRaisesRegex(AssertionError, "init"):
                        replace.check_init("setup")

    def test_fixture_loss_is_detected(self):
        for damaged in ("etl.row_state", "etl.run_log", "etl.table_state", "etl.table_config",
                        ':"src".case_src', ':"app".state_src', ':"dst".keyed_dst', ':"app".event_dst'):
            with self.subTest(damaged=damaged):
                data = {damaged: '[{"label":null},{"label":null}]'}

                def read(sql):
                    self.assertIn("FROM " + damaged + " t;", sql)
                    return damaged + "|" + data[damaged]

                def initialize(setup):
                    data[damaged] = '[{"label":null}]'

                with patch.object(fixtures, "pg", read), patch.object(fixtures, "initialize", initialize):
                    with self.assertRaisesRegex(AssertionError, "init изменил"):
                        fixtures.check_init("setup", filled=True)

    def test_empty_target_reseed_is_detected(self):
        key = ':"dst".state_dst'
        with patch.object(fixtures, "initialize"), \
             patch.object(fixtures, "snapshot", side_effect=[{key: "[]"}, {key: "[{}]"}]):
            with self.assertRaisesRegex(AssertionError, "init изменил"):
                fixtures.check_init("setup", filled=False)
