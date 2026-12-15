"""Независимые примеры для расчёта ожиданий сценария 12 без Docker."""

from datetime import date, datetime, timedelta, timezone
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "integration"))
from retention import expired, threshold


class RetentionExpectations(unittest.TestCase):
    def test_moscow_new_year_before_utc(self):
        start = datetime.fromisoformat("2025-12-31T21:00:00.000001+00:00")
        for mode, expected in [
            ("rolling", "2025-12-01T21:00:00.000001+00:00"),
            ("calendar_month", "2025-12-01T00:00:00+03:00"),
            ("calendar_year", "2025-01-01T00:00:00+03:00"),
        ]:
            with self.subTest(mode=mode):
                self.assertEqual(threshold(start, mode).isoformat(), expected)

    def test_midnight_and_column_order(self):
        midnight = datetime(2025, 1, 1, tzinfo=timezone.utc)
        before = midnight - timedelta(microseconds=1)
        first = (1, 1, "a", before.replace(tzinfo=None), date(2024, 12, 31), midnight)
        second = (1, 2, "b", midnight.replace(tzinfo=None), date(2025, 1, 1), before)
        rows = [second, (2, 1, None, None, None, None), first]
        self.assertEqual(expired(rows, "changed_at", midnight), [first])
        self.assertEqual(expired(rows, "observed_at", midnight), [second])
        self.assertEqual(expired(rows, "business_date", midnight), [first])
        later = midnight + timedelta(microseconds=1)
        self.assertEqual(expired(rows, "business_date", later), [first, second])
