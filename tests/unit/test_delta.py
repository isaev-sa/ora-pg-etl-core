"""Сохранение трассировки и контрольные подмены в планах без запуска Docker."""

from io import StringIO
import json
from pathlib import Path
import subprocess
import sys
import unittest
from unittest.mock import patch


TESTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(TESTS / "integration"))
from delta import CUTOFF, check_pushdown
from lab import execute
from load_trace import source_scan


class TraceCapture(unittest.TestCase):
    def test_command_error_preserves_stderr(self):
        log = StringIO()
        result = subprocess.CompletedProcess(["docker"], 1, "", "plan\nERROR\n")
        with patch("lab.subprocess.run", return_value=result), self.assertRaisesRegex(AssertionError, "ERROR"):
            execute("postgres", stderr_log=log)
        self.assertEqual(log.getvalue(), result.stderr)

    def test_timeout_preserves_partial_stderr_and_original_error(self):
        log = StringIO()
        error = subprocess.TimeoutExpired(["docker"], 120, stderr=b"partial plan\n\xd0")
        with patch("lab.subprocess.run", side_effect=error), self.assertRaises(subprocess.TimeoutExpired) as raised:
            execute("postgres", stderr_log=log)
        self.assertIs(raised.exception, error)
        self.assertEqual(log.getvalue(), "partial plan\n\ufffd")


class SourceScan(unittest.TestCase):
    query = "SELECT id, changed_at FROM app.case_src"

    def trace(self, loops=1, rows=4, *, relation="case_src", sql=None):
        plan = {
            "Query Text": sql or f"CREATE TEMP TABLE etl_snapshot_5 ON COMMIT DROP AS {self.query}",
            "Plan": {"Node Type": "Result", "Plans": [
                {"Node Type": "Seq Scan", "Relation Name": relation, "Actual Rows": rows,
                 **({"Actual Loops": loops} if loops is not None else {})},
            ]},
        }
        return "duration: 1.2 ms  plan:\n" + json.dumps(plan) + "\n"

    def test_only_executed_scan_counts(self):
        trace = (self.trace(None, sql="EXPLAIN SELECT FROM ONLY app.case_src") +
                 self.trace(loops=0) + self.trace(relation="etl_snapshot_5", loops=3) +
                 self.trace(relation="state_dst", loops=2) + self.trace())
        query, _ = source_scan(trace, 5, "case_src", 4)
        self.assertEqual(self.query, query)

    def test_another_source_query_or_event_target_read(self):
        for extra in (self.trace(sql=self.query), self.trace(loops=None),
                      self.trace(relation="event_dst", rows=0)):
            with self.subTest(extra=extra), self.assertRaises(AssertionError):
                source_scan(self.trace() + extra, 5, "case_src", 4, unread_target="event_dst")

    def test_wrong_snapshot_or_scan_count(self):
        for trace in ("", self.trace(loops=2), self.trace(rows=3), self.trace() * 2,
                      self.trace().replace("snapshot_5", "snapshot_6")):
            with self.subTest(trace=trace), self.assertRaises(AssertionError):
                source_scan(trace, 5, "case_src", 4)


class Pushdown(unittest.TestCase):
    def setUp(self):
        saved = (TESTS / "fixtures/pushdown/delta-plan.json").read_text(encoding="utf-8")
        self.scan = json.loads(saved)[0]["Plan"]
        self.query = self.scan["Oracle query"]

    def test_saved_plan(self):
        check_pushdown(self.scan)

    def test_local_filter_cannot_replace_either_predicate(self):
        select, where = self.query.split(" WHERE ")
        business, watermark = where.split(" AND ")
        for predicate, remaining in ((business, watermark), (watermark, business)):
            with self.subTest(predicate=predicate):
                plan = {**self.scan, "Oracle query": f"{select} WHERE {remaining}", "Filter": predicate}
                with self.assertRaises(AssertionError):
                    check_pushdown(plan)

    def test_predicates_in_different_scans(self):
        first, second = self.query.split(" AND ")
        plan = {"Node Type": "Append", "Plans": [
            {**self.scan, "Oracle query": first},
            {**self.scan, "Oracle query": "SELECT * FROM t WHERE " + second},
        ]}
        with self.assertRaises(AssertionError):
            check_pushdown(plan)

    def test_wrong_comparison_or_boundary(self):
        for old, new in [('> 50', '> 500'), (' > ', ' >= '), (' AND ', ' OR '),
                         (CUTOFF, CUTOFF[:-1] + "7"), (f"'{CUTOFF} AD'", ":p1")]:
            with self.subTest(new=new), self.assertRaises(AssertionError):
                check_pushdown({**self.scan, "Oracle query": self.query.replace(old, new)})
