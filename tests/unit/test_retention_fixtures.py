"""Независимые ожидания для наборов Р7 и защиты повторного init."""

from datetime import date, datetime
from pathlib import Path
import sys
import unittest
from unittest.mock import patch
from zoneinfo import ZoneInfo

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "integration"))
import retention_fixtures as retention


class RetentionFixtures(unittest.TestCase):
    def test_moscow_midnight_keeps_the_instant(self):
        cutoff = datetime.fromisoformat("2026-10-31T21:00:00+00:00")
        rows = [
            (2, 3, "fresh", datetime(2027, 1, 30), date(2027, 1, 30),
             datetime.fromisoformat("2027-01-29T21:00:00+00:00")),
            (2, 4, None, None, None, None),
        ]
        with patch.object(retention, "pg"), patch.object(retention, "target_rows", return_value=rows):
            actual = retention.seed_target(cutoff, "repeat", local_zone=ZoneInfo("Europe/Moscow"))
            self.assertEqual(actual, rows)

    def test_boundary_across_midnight_utc(self):
        # В локальной зоне T приходится на предыдущий день.
        cutoff = datetime.fromisoformat("2025-02-28T17:00:00-07:00")
        stamps = [
            (1, 1, "oldest", "02-25", "02-24", "02-26"),
            (1, 2, "older", "02-26", "02-25", "02-25"),
            (1, 3, "old", "02-27", "02-26", "02-27"),
            (1, 4, "yesterday", "02-28", "02-27", "02-28"),
            (1, 5, "before", "02-28T23:59:59.999999", "02-28", "03-01T00:00:00.000001"),
            (2, 1, "equal", "03-01", "03-01", "03-01"),
            (2, 2, "after", "03-01T00:00:00.000001", "03-02", "02-28T23:59:59.999999"),
            (2, 3, "fresh", "05-30", "05-30", "05-30"),
        ]
        rows = [
            (region, key, label, datetime.fromisoformat("2025-" + changed),
             date.fromisoformat("2025-" + business),
             datetime.fromisoformat("2025-" + observed).replace(tzinfo=retention.UTC))
            for region, key, label, changed, business, observed in stamps
        ]
        rows.append((2, 4, None, None, None, None))
        for name, expected in (("boundary", rows), ("repeat", rows[-2:]), ("empty", [])):
            with self.subTest(name=name), patch.object(retention, "pg"), \
                 patch.object(retention, "target_rows", return_value=expected):
                self.assertEqual(retention.seed_target(cutoff, name), expected)

    def test_naive_cutoff_before_truncate(self):
        with patch.object(retention, "pg") as pg, self.assertRaises(ValueError):
            retention.seed_target(datetime(2025, 3, 1))
        pg.assert_not_called()

    def test_repeat_init_detects_changed_rows_and_reseed(self):
        for table, before, after in (
            ("etl.table_config", '[{"retention_batch":2}]', '[{"retention_batch":10000}]'),
            ("etl.table_state", '[{"last_run_id":1}]', "[]"),
            ("etl.row_state", '[{"last_seen_load":3}]', '[{"last_seen_load":2}]'),
            ("etl.run_log", '[{"id":"marker"}]', "[]"),
            (':"app".retention_dst', "[]", "[{}]"),
            (':"app".retention_dst', '[{"label":"A"}]', '[{"label":"B"}]'),
        ):
            with self.subTest(table=table), patch.object(retention, "initialize"), \
                 patch.object(retention, "snapshot", side_effect=[{table: before}, {table: after}]):
                with self.assertRaisesRegex(AssertionError, "init изменил"):
                    retention.check_init("setup", filled=before != "[]")
