"""Контрольные подмены в сохранённом плане сценария 14, без запуска Docker."""

import json
from pathlib import Path
import sys
import unittest


TESTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(TESTS / "integration"))
from delta import CUTOFF, check_pushdown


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
