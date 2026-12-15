"""Контрольные подмены результатов конкурентных загрузок без тестового стенда."""

from collections import Counter
from copy import deepcopy
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "integration"))
from history_diff import digest
from history_load import check_trace
from history_transactions import DIFF, PEER, check_change


class HistoryTransactions(unittest.TestCase):
    def test_return_preserves_first_observation_and_other_flow(self):
        # Номер 2 был пустым. Оба потока уже видели A в общей цели.
        key = digest("(A)")
        old, now = "2026-01-01T00:00:00+00:00", "2026-01-03T00:00:00+00:00"
        before = {
            "state": {DIFF: dict(last_load_id=2, last_run_id=7, updated_at=old,
                                 last_watermark="2025-01-01T00:00:00")},
            "seen": {(flow, key): dict(id=flow, row_hash=key, first_seen_load=1, last_seen_load=1)
                     for flow in (DIFF, PEER)},
            "diff": Counter({("A", 1, old, key): 2}),
            "log": [dict(run_id=7, status="ok")],
        }
        after = deepcopy(before)
        after["state"][DIFF].update(last_load_id=3, last_run_id=9, updated_at=now)
        after["seen"][DIFF, key]["last_seen_load"] = 3
        after["diff"]["A", 3, now, key] = 1
        after["log"].append(dict(
            run_id=9, id=DIFF, profile="History-diff", direction="oracle2pg",
            started_at=now, finished_at=now, status="ok", error=None,
            inserted=1, updated=0, deleted=0, new_versions=1,
        ))
        check_change(before, after, DIFF, "A", "A")
        for field, index, value in (
            ("state", DIFF, {"last_load_id": 4}), ("state", DIFF, {"last_watermark": None}),
            ("seen", (DIFF, key), {"first_seen_load": 3}), ("seen", (PEER, key), {"last_seen_load": 3}),
            ("log", 0, {"status": "running"}), ("log", 1, {"new_versions": 0}),
        ):
            broken = deepcopy(after)
            broken[field][index].update(value)
            with self.subTest(field=field, change=value), self.assertRaises(AssertionError):
                check_change(before, broken, DIFF, "A", "A")
        after["diff"]["A", 1, old, key] -= 1
        with self.assertRaises(AssertionError):
            check_change(before, after, DIFF, "A", "A")

    @patch("history_load.source_scan", return_value=("SELECT", {"Node Type": "Foreign Scan"}))
    def test_statement_audit_detects_even_zero_row_changes(self, _scan):
        insert = "NOTICE:  history ROW INSERT\nNOTICE:  history STATEMENT INSERT\n"
        check_trace(insert, "diff", 1, "history_src", 1, 1)
        for extra in ("STATEMENT UPDATE", "STATEMENT DELETE", "STATEMENT TRUNCATE", "ROW INSERT"):
            with self.subTest(extra=extra), self.assertRaises(AssertionError):
                check_trace(insert + "NOTICE:  history " + extra, "diff", 1, "history_src", 1, 1)
