"""Проверки самого интеграционного теста без запуска Docker."""

import os
from pathlib import Path
import subprocess
import sys
import unittest
from unittest.mock import patch

INTEGRATION = Path(__file__).resolve().parents[1] / "integration"
sys.path.insert(0, str(INTEGRATION))
import replace


class Preflight(unittest.TestCase):
    def test_optimized_python_stops_before_docker(self):
        for flags, optimize in [(["-O"], ""), ([], "1")]:
            result = subprocess.run(
                [sys.executable, *flags, str(INTEGRATION / "replace.py")],
                env={**os.environ, "PATH": "", "PYTHONOPTIMIZE": optimize},
                text=True, capture_output=True,
            )
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("PYTHONOPTIMIZE", result.stderr)

    def test_wrong_oracle_before_init(self):
        with patch.object(replace, "oracle", return_value="21.3.0.0.0"), \
             patch.object(replace, "execute") as execute:
            with self.assertRaisesRegex(AssertionError, "19"):
                replace.prepare(xe=False)
            execute.assert_not_called()

    def test_first_call_uses_reinstalled_sql(self):
        events = []
        with patch.object(replace, "oracle", return_value="19.3.0.0.0"), \
             patch.object(replace, "verify_mounts"), \
             patch.object(replace, "execute", side_effect=lambda service, *a: events.append(service)), \
             patch.object(replace, "check_contract", side_effect=RuntimeError("broken SQL")):
            with self.assertRaisesRegex(RuntimeError, "broken SQL"):
                replace.prepare(xe=False)
        self.assertEqual(events, ["oracle", "postgres"])

    def test_wrong_mount(self):
        with patch.object(replace, "execute", return_value="stale SQL"):
            with self.assertRaisesRegex(AssertionError, "01_lab.sh"):
                replace.verify_mounts("/opt/oracle/scripts/setup")


class RepeatInit(unittest.TestCase):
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
