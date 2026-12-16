"""Контракт демонстрационного YAML для последующей оркестрации."""

import unittest

from etl.airflow_dags.ora_pg_etl.core.scripts.config import load_config


class Demo(unittest.TestCase):
    def test_dev(self):
        base = {f.table.id: f for f in load_config()}
        dev = {f.table.id: f for f in load_config("dev")}
        self.assertEqual(base.keys(), dev.keys())
        self.assertTrue(all(not f.table.enabled for f in base.values()))
        self.assertEqual({f.planning.postgres_conn_id for f in dev.values()}, {"lab"})
        enabled = {k: (v.planning.schedule, v.planning.timezone)
                   for k, v in dev.items() if v.table.enabled}
        self.assertEqual(enabled, {"in": ("*/15 * * * *", "Europe/Moscow"),
                                   "out": ("5 * * * *", "UTC")})
        self.assertNotEqual(base["in"].planning, dev["in"].planning)
        self.assertNotEqual(dev["in"].table.target, dev["out"].table.target)
        self.assertIsNone(dev["in"].table.load_cols)
        self.assertEqual(dev["out"].table.load_cols, ("label", "id"))

    def test_profiles(self):
        tables = {f.table.id: f.table for f in load_config("dev")}
        for prefix, direction in (("in", "oracle2pg"), ("out", "pg2oracle")):
            profiles = {"": "State-replace", "_full": "State-full",
                        "_state": "State-incremental", "_event": "Event-append"}
            if prefix == "in":
                profiles.update(_history_diff="History-diff", _history_generation="History-generation",
                                _retention="State-incremental", _retention_full="State-full")
            self.assertEqual({t.id: t.profile for t in tables.values() if t.direction == direction},
                             {prefix + suffix: profile for suffix, profile in profiles.items()})
        target = tables["in_history_generation"].target
        self.assertEqual(sum(t.target == target for t in tables.values()), 1)
        self.assertEqual(tables["in_retention"].target, tables["in_retention_full"].target)
