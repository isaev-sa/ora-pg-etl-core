"""Автономный контракт YAML с диспетчером etl.load и правилами Р7."""

from dataclasses import fields
from pathlib import Path
import re
from tempfile import TemporaryDirectory
import unittest

import yaml

from etl.airflow_dags.ora_pg_etl.core.scripts.config import ConfigError, TableConfig, load_config


SQL = Path(__file__).resolve().parents[2] / "etl" / "sql"
MATRIX = (
    ("oracle2pg", "State-incremental", "incremental", "upsert", "none"),
    ("oracle2pg", "State-full", "full", "upsert", "none"),
    ("oracle2pg", "State-replace", "full", "replace", "none"),
    ("oracle2pg", "Event-append", "incremental", "append_only", "none"),
    ("oracle2pg", "History-diff", "full", "diff_append", "by_hash"),
    ("oracle2pg", "History-generation", "full", "generation", "generation"),
    ("pg2oracle", "State-incremental", "incremental", "upsert", "none"),
    ("pg2oracle", "State-full", "full", "upsert", "none"),
    ("pg2oracle", "State-replace", "full", "replace", "none"),
    ("pg2oracle", "Event-append", "incremental", "append_only", "none"),
)
BASE = dict(id="demo", source="src.items", target="dst.items", profile="State-replace",
            schedule="0 * * * *", timezone="Europe/Moscow")
RETENTION = dict(profile="State-full", key_cols=["id"], retention_col="changed_at",
                 retention_interval="30 days")


class Profiles(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.directory = Path(temp.name)
        (self.directory / "envs").mkdir()

    def read(self, changes, override=None):
        base = self.directory / "integrations.base.yaml"
        base.write_text(yaml.safe_dump([BASE | changes]), encoding="utf-8")
        env = None
        if override is not None:
            env = "test"
            path = self.directory / "envs/test.yaml"
            path.write_text(yaml.safe_dump([{"id": "demo"} | override]), encoding="utf-8")
        flow, = load_config(env, config_dir=self.directory)
        return flow

    def rejected(self, field, **changes):
        with self.subTest(changes=changes):
            with self.assertRaises(ConfigError) as error:
                self.read(changes)
            self.assertIn("integrations.base.yaml", str(error.exception))
            self.assertIn(field, str(error.exception))

    def test_matrix_matches_dispatcher(self):
        sql = (SQL / "02_load_oracle2pg.sql").read_text(encoding="utf-8")
        dispatcher = sql.split("CREATE OR REPLACE PROCEDURE etl.load(")[1].split("END CASE;")[0]
        # Ветка upsert объединяет две четвёрки, остальные содержат по одной.
        actual = []
        for branch in re.findall(r"WHEN v_config.direction (.*?) THEN", dispatcher, re.DOTALL):
            directions, modes = branch.split("AND (v_config.profile,")
            for direction in re.findall(r"'([^']+)'", directions):
                for combo in re.findall(r"\('([^']+)',\s*'([^']+)',\s*'([^']+)',\s*'([^']+)'\)", modes):
                    actual.append((direction, *combo))
        self.assertCountEqual(actual, MATRIX)

    def test_short_and_explicit_modes(self):
        for direction, profile, load, write, delete in MATRIX:
            with self.subTest(direction=direction, profile=profile):
                row = dict(direction=direction, profile=profile)
                if write == "upsert":
                    row["key_cols"] = ["key"]
                if load == "incremental":
                    row["watermark_col"] = "modified"
                expected = dict(load_mode=load, write_mode=write, delete_check_mode=delete,
                                row_hash=profile == "History-diff")
                short = self.read(row)
                self.assertEqual(short, self.read(row | expected))
                self.assertEqual((short.table.direction, short.table.profile), (direction, profile))
                for name, value in expected.items():
                    self.assertEqual(getattr(short.table, name), value)
                self.rejected("row_hash", **row, row_hash=not expected["row_hash"])

    def test_schema_and_defaults(self):
        sql = (SQL / "01_schema.sql").read_text(encoding="utf-8")
        definition = sql.split("CREATE TABLE IF NOT EXISTS etl.table_config (")[1].split(");")[0]
        names = re.findall(r"^  (\w+) ", definition, re.MULTILINE)
        names += re.findall(r"ALTER TABLE etl.table_config ADD COLUMN IF NOT EXISTS (\w+)", sql)
        self.assertCountEqual([f.name for f in fields(TableConfig)], names)
        flow = self.read({})
        table = flow.table
        self.assertEqual(table.direction, "oracle2pg")
        self.assertIs(table.enabled, True)
        self.assertEqual(table.safety_lag, "5 minutes")
        self.assertIsNone(table.key_cols)
        self.assertIsNone(table.load_cols)
        self.assertIsNone(table.retention_col)
        self.assertIsNone(table.retention_interval)
        self.assertEqual(table.retention_mode, "rolling")
        self.assertEqual(table.retention_batch, 10000)
        self.assertEqual(flow.planning.postgres_conn_id, "lab")

    def test_conflicts_and_unsupported_directions(self):
        for profile in ("History-diff", "History-generation"):
            self.rejected("direction", direction="pg2oracle", profile=profile)
        self.rejected("direction", direction="unknown")
        self.rejected("profile", profile="state-full")
        for name, expected, actual in (
            ("load_mode", "full", "incremental"),
            ("write_mode", "replace", "upsert"),
            ("delete_check_mode", "none", "by_hash"),
            ("row_hash", False, True),
        ):
            with self.subTest(name=name):
                with self.assertRaises(ConfigError) as error:
                    self.read({}, {name: actual})
                for part in ("test.yaml", "demo", name, repr(expected), repr(actual)):
                    self.assertIn(part, str(error.exception))

    def test_change_profile_after_merge(self):
        history = self.read({}, {"profile": "History-diff"}).table
        self.assertEqual(history.write_mode, "diff_append")
        self.assertIs(history.row_hash, True)
        replaced = self.read({"profile": "History-diff"}, {"profile": "State-replace"}).table
        self.assertIs(replaced.row_hash, False)
        self.assertEqual(replaced.delete_check_mode, "none")
        with self.assertRaisesRegex(ConfigError, "test.yaml.*demo.*write_mode.*diff_append.*replace"):
            self.read({"write_mode": "replace"}, {"profile": "History-diff"})
        with self.assertRaisesRegex(ConfigError, "test.yaml.*demo.*key_cols"):
            self.read({"profile": "State-full", "key_cols": ["id"]}, {"key_cols": None})

    def test_disabled_still_validated(self):
        self.assertIs(self.read({"enabled": False}).table.enabled, False)
        self.rejected("profile", enabled=False, profile="invalid")
        self.rejected("schedule", enabled=False, schedule="invalid")
        self.rejected("key_cols", enabled=False, profile="State-full")
        self.rejected("watermark_col", enabled=False, profile="Event-append")

    def test_dag_and_connection_names(self):
        self.assertEqual(len("DAG:etl_load_" + self.read({"id": "x" * 237}).table.id), 250)
        for value in ("", " ", "a/b", "a b", "name!", "x" * 238, "x" * 241, "x" * 242):
            self.rejected("id:", id=value)
        self.rejected("максимум 237", enabled=False, id="x" * 238)
        for value in ("", " ", "a/b", "a b", "postgresql://example", "x" * 251):
            self.rejected("postgres_conn_id", postgres_conn_id=value)
        self.assertEqual(self.read({"postgres_conn_id": "qa-1.pg"}).planning.postgres_conn_id, "qa-1.pg")

    def test_cron_and_iana(self):
        for cron in ("", "1 2 3", "* * * * * *", "0/0 * * * *", "60 * * * *", "0 0 31 2 *", "0 25 * * *"):
            self.rejected("schedule", schedule=cron)
        for zone in ("", "UTC+03", "Europe/Unknown", "localtime", "posix/UTC", "/UTC", "../Europe/Moscow",
                     "America.Argentina/Buenos_Aires"):
            self.rejected("timezone", timezone=zone)
        for cron, zone in (("0 0 29 2 *", "UTC"), ("0 9 * * MON-FRI", "America/Argentina/Buenos_Aires")):
            flow = self.read(dict(schedule=cron, timezone=zone))
            self.assertEqual((flow.planning.schedule, flow.planning.timezone), (cron, zone))

    def test_qualified_relations_and_exact_column_names(self):
        for field in ("source", "target"):
            for name in ("", "table", ".items", "a.", "db.a.t", "a.b WHERE 1=1", 'a.""', "s." + "я" * 32):
                self.rejected(field, **{field: name})
        keys = ['a"b', "a,b"]
        row = dict(source='src."Same name"', target='"a.b"."item""s"', profile="State-incremental",
                   key_cols=keys, load_cols=["Order", *keys], watermark_col='Time,"stamp')
        table = self.read(row).table
        self.assertEqual(table.key_cols, tuple(keys))
        self.assertEqual(table.load_cols, ("Order", *keys))
        self.assertNotIn(table.watermark_col, table.load_cols)

    def test_projection_and_watermark(self):
        for field in ("key_cols", "load_cols"):
            for names in ([], ["id", "id"], [None], ["id", " "], ["x" * 64]):
                self.rejected(field, **{field: names})
        self.rejected("watermark_col", profile="Event-append", watermark_col=" ")
        for name in ("load_id", "loaded_at", "row_hash"):
            for profile in ("History-diff", "History-generation"):
                self.rejected("load_cols", profile=profile, load_cols=["value", name])
            self.rejected("key_cols", profile="State-full", key_cols=[name])
        self.rejected("load_cols", profile="State-full", key_cols=["k1", "k2"], load_cols=["k2"])
        self.rejected("watermark_col", profile="State-incremental", key_cols=["k"])
        self.rejected("key_cols", profile="State-incremental", watermark_col="changed")
        self.rejected("watermark_col", profile="Event-append", watermark_col=None)

    def test_safety_lag(self):
        for lag in (None, "0", "0 seconds", "1 day 5 minutes", "00:00:00.1"):
            self.assertEqual(self.read({"safety_lag": lag}).table.safety_lag, lag)
        for lag in ("", "never", "-1 microsecond", "1 month -30 days", "1 day ago", "-00:01:00"):
            self.rejected("safety_lag", safety_lag=lag)

    def test_retention(self):
        for profile in ("State-incremental", "State-full"):
            for mode, term in (("rolling", "30 days"), ("calendar_month", "13 months"),
                               ("calendar_month", "1 year 1 month"),
                               ("calendar_year", "2 years"), ("calendar_year", "24 months")):
                with self.subTest(profile=profile, mode=mode, term=term):
                    row = dict(RETENTION, profile=profile, watermark_col="changed_at",
                               retention_mode=mode, retention_batch=1, retention_interval=term)
                    table = self.read(row).table
                    self.assertEqual((table.retention_mode, table.retention_interval, table.retention_batch),
                                     (mode, term, 1))
        cleared = self.read(RETENTION, dict(retention_col=None, retention_interval=None)).table
        self.assertIsNone(cleared.retention_col)
        self.assertIsNone(cleared.retention_interval)

    def test_invalid_retention(self):
        self.rejected("retention_col", **dict(RETENTION, retention_col=" "))
        self.rejected("retention_col", **dict(RETENTION, retention_col=None))
        self.rejected("retention_interval", **dict(RETENTION, retention_interval=None))
        self.rejected("retention_mode", **RETENTION, retention_mode="Calendar_month")
        self.rejected("retention_interval", **RETENTION, direction="pg2oracle")
        for name in ("State-replace", "History-diff", "History-generation", "Event-append"):
            self.rejected("retention_col", **dict(RETENTION, profile=name, watermark_col="changed_at"))
        for batch in (0, -1, None, 2147483648):
            self.rejected("retention_batch", **RETENTION, retention_batch=batch)
        for mode, term in (("rolling", "0 days"), ("rolling", "-1 day"), ("rolling", "infinity"),
                           ("calendar_month", "0 months"), ("calendar_month", "1.5 months"),
                           ("calendar_year", "13 months"), ("calendar_year", "1 year 1 day")):
            self.rejected("retention_interval", **dict(RETENTION, retention_mode=mode, retention_interval=term))
