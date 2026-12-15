"""Отрицательные проверки сверки исторических фикстур без Docker."""

from pathlib import Path
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "integration"))
import history_fixtures as history


class HistoryFixtures(unittest.TestCase):
    def test_missing_duplicate_in_either_source(self):
        duplicate = '["A"]\n["A"]'
        for name, direct, remote in (("Oracle", '["A"]', duplicate), ("FDW", duplicate, '["A"]')):
            with self.subTest(name=name), patch.object(history, "oracle_admin"), \
                 patch.object(history, "oracle", return_value=direct), \
                 patch.object(history, "pg", return_value=remote):
                with self.assertRaisesRegex(AssertionError, name):
                    history.seed_history("duplicates")

    def test_repeat_init_detects_changed_hash_lost_duplicate_and_reseed(self):
        for table, before, after in (
            (':"app".history_diff_dst', '[{"row_hash":"a"}]', '[{"row_hash":"b"}]'),
            (':"app".history_generation_dst', '[{},{}]', '[{}]'),
            (':"src".history_src', '[]', '[{"label":"leaf"}]'),
        ):
            with self.subTest(table=table), patch.object(history, "initialize"), \
                 patch.object(history, "snapshot", side_effect=[{table: before}, {table: after}]):
                with self.assertRaisesRegex(AssertionError, "init изменил"):
                    history.check_init("setup", filled=before != "[]")
