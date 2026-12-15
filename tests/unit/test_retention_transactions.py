"""Отрицательные пробы сверки Р7.4 без СУБД."""

from contextlib import redirect_stdout
from copy import deepcopy
from datetime import datetime, timezone
from io import StringIO
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "integration"))
from retention_transactions import COUNTERS, FLOW, OLD, PEER, timestamp, verify_load


class RetentionTransactions(unittest.TestCase):
    def setUp(self):
        self.before = dict(log=[{"run_id": 4}], seq=[5, True], config={FLOW: {}},
                           state={PEER: {"last_run_id": 4}}, seen=[], rows=[], other=[])
        self.after = deepcopy(self.before)
        self.after["seq"] = [6, True]
        self.after["rows"] = deepcopy(OLD[:1])
        self.after["log"].append(dict(
            id=FLOW, run_id=6, status="ok", profile="State-incremental", direction="oracle2pg",
            error=None, started_at="2026-01-01T00:00:00+00:00", finished_at="2026-01-01T00:00:02+00:00",
            inserted=1, updated=0, deleted=0, new_versions=0,
        ))
        self.after["state"][FLOW] = dict(
            id=FLOW, last_run_id=6, last_load_id=None, updated_at="2026-01-01T00:00:01+00:00",
            last_watermark=OLD[0]["changed_at"],
        )

    def verify(self, after):
        with redirect_stdout(StringIO()):
            verify_load(self.before, after, FLOW, OLD[:1], (1, 0, 0, 0), OLD[0]["changed_at"])

    def test_rollback_gap_in_sequence(self):
        self.verify(self.after)
        self.after["seq"] = [7, True]
        with self.assertRaises(AssertionError):
            self.verify(self.after)

    def test_unrelated_effects(self):
        for path, value in [
            (("state", PEER, "last_run_id"), 6),
            (("state", FLOW, "last_watermark"), None),
            (("state", FLOW, "updated_at"), "2026-01-01T00:00:03+00:00"),
            (("config", FLOW), {"enabled": False}),
            (("seen",), [{"id": FLOW}]),
            (("log", 0, "run_id"), 3),
            (("log", 1, "status"), "error"),
            (("rows", 0, "business_date"), "2001-01-01"),
            (("other",), OLD),
            *((("log", 1, counter), 2) for counter in COUNTERS),
        ]:
            with self.subTest(path=path), self.assertRaises(AssertionError):
                changed = deepcopy(self.after)
                part = changed
                for key in path[:-1]:
                    part = part[key]
                part[path[-1]] = value
                self.verify(changed)

    def test_json_timestamp_precision(self):
        for value, expected in (
            (datetime(2026, 1, 1, microsecond=1), "2026-01-01T00:00:00.000001"),
            (datetime(2026, 1, 1, microsecond=123400, tzinfo=timezone.utc), "2026-01-01T00:00:00.1234+00:00"),
            (datetime(2026, 1, 1), "2026-01-01T00:00:00"),
        ):
            with self.subTest(value=value):
                self.assertEqual(timestamp(value), expected)
        self.assertIsNone(timestamp(None))
