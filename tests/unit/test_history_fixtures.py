"""Проверки сверки исторических фикстур и результатов загрузки без Docker."""

from datetime import datetime, timezone
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "integration"))
from history_diff import parse_time
import history_fixtures as history


class HistoryFixtures(unittest.TestCase):
    def test_postgres_omits_trailing_fractional_zeros(self):
        for fraction, microseconds in (("", 0), (".1", 100000), (".74335", 743350), (".000001", 1)):
            with self.subTest(fraction=fraction):
                self.assertEqual(
                    parse_time(f"2026-12-15T05:19:41{fraction}+00:00"),
                    datetime(2026, 12, 15, 5, 19, 41, microseconds, tzinfo=timezone.utc),
                )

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
