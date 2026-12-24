"""Автономный контракт YAML с диспетчером etl.load и правилами Р7."""

from dataclasses import fields
from pathlib import Path
import re
from tempfile import TemporaryDirectory
import unittest

import yaml

from etl.airflow_dags.ora_pg_etl.core.scripts.config import ConfigError, TableConfig
from etl.airflow_dags.ora_pg_etl.core.scripts.project_config import load_project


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
BASE = dict(id="crm__demo", postgres="dwh", source="src.items", target="dst.items", profile="State-replace",
            schedule="0 * * * *", timezone="Europe/Moscow")
RETENTION = dict(profile="State-full", key_cols=["id"], retention_col="changed_at",
                 retention_interval="30 days")


class Profiles(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.directory = Path(temp.name) / "crm/etl/config"
        (self.directory / "envs").mkdir(parents=True)

    def read(self, changes, override=None):
        row = BASE | changes
        base = self.directory / "flows" / f"{row.pop('id')}.yaml"
        base.parent.mkdir(exist_ok=True)
        if override is not None:
            row["envs"] = {"DEV": override}
        base.write_text(yaml.safe_dump(row), encoding="utf-8")
        env = {
            "postgres": {"dwh": {"conn_id": "qa-1.pg"}},
        }
        (self.directory / "envs/dev.yaml").write_text(yaml.safe_dump(env), encoding="utf-8")
        flow, = load_project("crm", "DEV", self.directory)
        return flow

    def rejected(self, field, **changes):
        with self.subTest(changes=changes):
            with self.assertRaises(ConfigError) as error:
                self.read(changes)
            self.assertIn("flows/", str(error.exception))
            self.assertIn(field, str(error.exception))

    def test_matrix_matches_dispatcher(self):
        sql = (SQL / "02_load_oracle2pg.sql").read_text(encoding="utf-8")
        dispatcher = sql.split("CREATE OR REPLACE PROCEDURE etl.load(")[1].split("END CASE;")[0]
        # Сверяем все комбинации, включая опциональную сверку ключей.
        actual = []
        for branch in re.findall(r"WHEN v_config.direction (.*?) THEN", dispatcher, re.DOTALL):
            directions, modes = branch.split("AND (v_config.profile,")
            for direction in re.findall(r"'([^']+)'", directions):
                for combo in re.findall(r"\('([^']+)',\s*'([^']+)',\s*'([^']+)',\s*'([^']+)'\)", modes):
                    actual.append((direction, *combo))
        extra = [(direction, profile, load, write, mode)
                 for direction, profile, load, write, _ in MATRIX if write == "upsert"
                 for mode in ("by_key_full", "by_key_period")]
        self.assertCountEqual(actual, [*MATRIX, *extra])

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
        sql = "\n".join(file.read_text(encoding="utf-8") for file in sorted((SQL / "migrations").glob("*.sql")))
        definition = sql.split("CREATE TABLE etl.table_config (")[1].split(");")[0]
        names = re.findall(r"^ +(\w+) ", definition, re.MULTILINE)
        for change in re.findall(r"ALTER TABLE etl\.table_config\b[^;]*;", sql):
            names += re.findall(r"ADD COLUMN (?:IF NOT EXISTS )?(\w+)", change)
        self.assertCountEqual([f.name for f in fields(TableConfig)] + ["registered_route"], names)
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
        self.assertEqual(flow.planning.postgres_conn_id, "qa-1.pg")

    def test_delete_check(self):
        period = dict(delete_check_mode="by_key_period", delete_check_col="created_at",
                      delete_check_interval="2 months")
        for direction, profile, load, write, _ in MATRIX:
            row = dict(direction=direction, profile=profile, key_cols=["id"], watermark_col="modified")
            if write != "upsert":
                for mode in ("by_key_full", "by_key_period"):
                    self.rejected("delete_check_mode", **row, delete_check_mode=mode)
                continue
            with self.subTest(direction=direction, profile=profile):
                base = self.read(row).table
                self.assertFalse(base.checks_keys)
                self.assertIsNone(base.delete_check_col)
                self.assertIsNone(base.delete_check_interval)
                self.assertTrue(self.read(row, dict(delete_check_mode="by_key_full")).table.checks_keys)
                self.assertEqual(self.read(row | period).table.delete_check_period_mode, "rolling")
                table = self.read(row | period, dict(delete_check_period_mode="calendar_month")).table
                self.assertEqual((table.delete_check_col, table.delete_check_interval), ("created_at", "2 months"))
                self.assertTrue(table.checks_keys)

    def test_delete_period_validation(self):
        row = dict(profile="State-full", key_cols=["id"], delete_check_mode="by_key_period",
                   delete_check_col="created_at", delete_check_interval="1 month")
        for field, changes in (
            ("delete_check_mode", dict(delete_check_mode="by_key_full")),
            ("delete_check_mode", dict(delete_check_mode="none")),
            ("delete_check_col", dict(delete_check_col=None)),
            ("delete_check_col", dict(load_cols=["id"])),
            ("delete_check_interval", dict(delete_check_interval=None)),
            ("delete_check_interval", dict(delete_check_interval="0 months")),
            ("delete_check_interval", dict(delete_check_interval="-1 day")),
            ("delete_check_interval", dict(delete_check_interval="30 days", delete_check_period_mode="calendar_month")),
            ("delete_check_period_mode", dict(delete_check_period_mode="calendar_year")),
        ):
            self.rejected(field, **(row | changes))
        # Отключение в одной среде очищает оба поля периода.
        self.assertFalse(self.read(row, dict(delete_check_mode="none", delete_check_col=None,
                                             delete_check_interval=None)).table.checks_keys)

    def test_registered_period_strategy_after_environment_override(self):
        period = dict(profile="State-incremental", key_cols=["id", "created_at"], watermark_col="changed",
                      delete_check_mode="by_key_period", delete_check_col="created_at",
                      delete_check_interval="1 month")
        self.assertEqual(self.read(period).table.delete_check_strategy, "batches")
        self.assertEqual(self.read(period, {"delete_check_strategy": "range"}).table.delete_check_strategy, "range")
        for override in (
            dict(delete_check_strategy=None),
            dict(delete_check_strategy="unknown"),
            dict(delete_check_strategy="range", key_cols=["id"]),
            dict(delete_check_strategy="range", direction="pg2oracle"),
            dict(delete_check_strategy="range", profile="State-full"),
            dict(delete_check_strategy="range", delete_check_mode="none", delete_check_col=None,
                 delete_check_interval=None),
        ):
            with self.subTest(override=override), self.assertRaisesRegex(ConfigError, "delete_check_strategy"):
                self.read(period, override)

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
                for part in ("flows/", "crm__demo", name, repr(expected)):
                    self.assertIn(part, str(error.exception))

    def test_change_profile_after_merge(self):
        history = self.read({}, {"profile": "History-diff"}).table
        self.assertEqual(history.write_mode, "diff_append")
        self.assertIs(history.row_hash, True)
        replaced = self.read({"profile": "History-diff"}, {"profile": "State-replace"}).table
        self.assertIs(replaced.row_hash, False)
        self.assertEqual(replaced.delete_check_mode, "none")
        with self.assertRaisesRegex(ConfigError, "flows/.*crm__demo.*write_mode.*diff_append"):
            self.read({"write_mode": "replace"}, {"profile": "History-diff"})
        with self.assertRaisesRegex(ConfigError, "flows/.*crm__demo.*key_cols"):
            self.read({"profile": "State-full", "key_cols": ["id"]}, {"key_cols": None})

    def test_disabled_still_validated(self):
        self.assertIs(self.read({"enabled": False}).table.enabled, False)
        self.rejected("profile", enabled=False, profile="invalid")
        self.rejected("schedule", enabled=False, schedule="invalid")
        self.rejected("key_cols", enabled=False, profile="State-full")
        self.rejected("watermark_col", enabled=False, profile="Event-append")

    def test_project_and_connection_names(self):
        longest = "crm__" + "x" * 237
        self.assertEqual(len("DAG:" + self.read({"id": longest}).dag_id), 250)
        for value in ("", " ", "crm__a/b", "crm__a b", "crm__name!", longest + "x"):
            self.rejected("id:", id=value)
        self.rejected("250", enabled=False, id=longest + "x")
        for value in ("", " ", "a/b", "a b", "postgresql://example"):
            self.rejected("postgres", postgres=value)
        self.rejected("postgres_conn_id", postgres_conn_id="qa-1.pg")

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
