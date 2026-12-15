"""Проверки самого интеграционного теста без запуска Docker."""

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
        with patch.object(lab, "oracle", return_value="21.3.0.0.0"), \
             patch.object(lab, "pg", return_value="170005"), \
             patch.object(lab, "execute", return_value="stale SQL"), patch.object(lab, "initialize") as init:
            with self.assertRaisesRegex(AssertionError, "01_lab.sh"):
                lab.prepare(xe=True)
            init.assert_not_called()

    def test_stale_retention_before_init(self):
        def mounted(service, command, path):
            self.assertEqual(command, "sha256sum")
            if path == "/etl/04_retention.sql":
                return "stale"
            local = path.replace("/container-entrypoint-initdb.d/", "docker/oracle/init/")
            local = local.replace("/docker-entrypoint-initdb.d/", "docker/postgres/init/")
            local = local.replace("/etl/", "etl/sql/")
            return sha256((INTEGRATION.parents[1] / local).read_bytes()).hexdigest()

        with patch.object(lab, "oracle", return_value="21.3.0.0.0"), \
             patch.object(lab, "pg", return_value="170005"), \
             patch.object(lab, "execute", side_effect=mounted), patch.object(lab, "initialize") as init:
            with self.assertRaisesRegex(AssertionError, "04_retention.sql"):
                lab.prepare(xe=True)
            init.assert_not_called()

    def test_airflow_config_copy(self):
        with TemporaryDirectory() as directory, patch.dict(
            os.environ, ETL_ENV="qa", ETL_CONFIG_DIR=directory
        ):
            config = Path(directory)
            root = config / "repo"
            base = config / "integrations.base.yaml"
            override = config / "envs/qa.yaml"
            paths = {
                "lab.sh": root / "docker/airflow.sh",
                "lab_secrets.py": root / "docker/lab_secrets.py",
                "etl/scripts/config.py": root / "etl/scripts/config.py",
                "etl/config/integrations.base.yaml": base,
                "etl/config/envs/qa.yaml": override,
                "dags/test.py": root / "etl/dags/test.py",
            }
            for name, path in paths.items():
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(name, encoding="utf-8")
            hashes = "\n".join(f"{sha256(p.read_bytes()).hexdigest()}  /opt/airflow/{name}"
                               for name, p in paths.items())
            mounted = ["qa", "/opt/airflow/dags/test.py", hashes]
            with patch.object(lab, "execute", side_effect=mounted):
                lab._verify_airflow(root)
            # После подмены копии старый контейнер видит прежние байты.
            for name, path in paths.items():
                with self.subTest(path=path), patch.object(lab, "execute", side_effect=mounted):
                    path.write_text("changed", encoding="utf-8")
                    with self.assertRaisesRegex(AssertionError, name):
                        lab._verify_airflow(root)
                    path.write_text(name, encoding="utf-8")

    def test_stale_airflow_environment_and_dags(self):
        with patch.dict(os.environ, ETL_ENV="dev"):
            for output, reason in [(["qa"], "ETL_ENV"), (["dev", "/opt/airflow/dags/old.py"], "dags")]:
                with patch.object(lab, "execute", side_effect=output), self.assertRaisesRegex(AssertionError, reason):
                    lab._verify_airflow(INTEGRATION.parents[1])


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
