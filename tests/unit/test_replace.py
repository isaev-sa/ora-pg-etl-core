"""Проверки самого интеграционного теста без запуска Docker."""

import os
from hashlib import sha256
from pathlib import Path
import subprocess
import sys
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
