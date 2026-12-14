"""Контрольные подмены в сохранённом плане сценария 14, без запуска Docker."""

import json
from pathlib import Path
import sys
import unittest


TESTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(TESTS / "integration"))
from delta import CUTOFF, check_pushdown, source_scan


class SourceScan(unittest.TestCase):
    query = "SELECT id, changed_at FROM app.case_src"

    def trace(self, loops=1, rows=4):
        plan = {
            "Query Text": f"CREATE TEMP TABLE etl_snapshot_5 ON COMMIT DROP AS {self.query}",
            "Plan": {"Relation Name": "case_src", "Actual Rows": rows, "Actual Loops": loops},
        }
        return "duration: 1.2 ms  plan:\n" + json.dumps(plan) + "\n"

    def test_only_executed_scan_counts(self):
        query, _ = source_scan(self.trace(loops=0) + self.trace(), 5, "case_src", 4)
        self.assertEqual(self.query, query)

    def test_wrong_snapshot_or_scan_count(self):
        for trace in ("", self.trace(loops=2), self.trace(rows=3), self.trace() * 2,
                      self.trace().replace("snapshot_5", "snapshot_6")):
            with self.subTest(trace=trace), self.assertRaises(AssertionError):
                source_scan(trace, 5, "case_src", 4)


class Pushdown(unittest.TestCase):
    def setUp(self):
        saved = (TESTS / "acceptance" / "delta-plan.json").read_text(encoding="utf-8")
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
