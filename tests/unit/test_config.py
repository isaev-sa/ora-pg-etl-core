"""Проверки чтения YAML на отдельных файлах без БД и Airflow."""

from dataclasses import asdict, FrozenInstanceError
from textwrap import dedent, indent
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from etl.airflow_dags.ora_pg_etl.core.scripts.project_config import ConfigError, load_project


BASE = """\
  source: oracle_filt.active_state
  target: app_schema.state_dst
  profile: State-incremental
  key_cols: [id]
  watermark_col: changed_at
  schedule: "*/15 * * * *"
  timezone: Europe/Moscow
  postgres: dwh
  enabled: false
"""

DATABASE = """\
postgres:
  dwh: {conn_id: pg_dwh_dev}
"""

OVERRIDE = """\
  schedule: "0 * * * *"
  load_cols: [id, label]
"""


class ReadConfig(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.directory = Path(temp.name) / "crm/etl/config"
        self.base = self.directory / "flows/crm__in_state.yaml"
        self.override = self.directory / "envs" / "dev.yaml"
        self.override.parent.mkdir(parents=True)
        self.base.parent.mkdir(exist_ok=True)
        self.base.write_text(BASE, encoding="utf-8")
        self.write_override(OVERRIDE)
        (self.override.parent / "stage.yaml").write_text(DATABASE, encoding="utf-8")

    def write_override(self, rows):
        self.override.write_text(DATABASE, encoding="utf-8")
        base = self.base.read_text().split("  envs:")[0]
        self.base.write_text(base + "  envs:\n    DEV:\n" + indent(dedent(rows), "      "))

    def read(self, env="STAGE"):
        return load_project("crm", env, self.directory)

    def test_base_and_environment(self):
        original, = self.read()
        updated, = self.read("DEV")
        self.assertEqual(original.planning.schedule, "*/15 * * * *")
        self.assertIsNone(original.table.load_cols)
        self.assertEqual(updated.planning.schedule, "0 * * * *")
        self.assertEqual(updated.planning.timezone, "Europe/Moscow")
        self.assertEqual(updated.planning.postgres_conn_id, "pg_dwh_dev")
        self.assertTrue(asdict(updated.planning).keys().isdisjoint(asdict(updated.table)))
        self.assertEqual(updated.table.load_cols, ("id", "label"))
        self.assertEqual(updated.table.key_cols, ("id",))
        self.assertIs(updated.table.enabled, False)
        self.assertEqual(updated.table.source, "oracle_filt.active_state")
        self.assertEqual(updated.table.target, "app_schema.state_dst")
        with self.assertRaises(FrozenInstanceError):
            updated.table.enabled = True
        self.assertEqual(self.read(), (original,))
        self.assertTrue(self.base.read_text().startswith(BASE))

    def test_oracle_bulk_delete_opt_in_for_pg2oracle_state_replace(self):
        self.assertIs(self.read()[0].table.oracle_bulk_delete, False)
        base = BASE.replace("State-incremental", "State-replace") + "  oracle_bulk_delete: true\n"
        for invalid in (base, base.replace("true", "yes"), base.replace("true", "'true'")):
            with self.subTest(invalid=invalid):
                self.base.write_text(invalid, encoding="utf-8")
                with self.assertRaisesRegex(ConfigError, "oracle_bulk_delete"):
                    self.read()
        self.base.write_text(base + "  direction: pg2oracle\n", encoding="utf-8")
        self.assertIs(self.read()[0].table.oracle_bulk_delete, True)
        self.write_override("oracle_bulk_delete: false")
        self.assertIs(self.read("DEV")[0].table.oracle_bulk_delete, False)

    def test_order_replacement_zero_and_false(self):
        self.base.write_text(BASE.replace("false", "true") + "  load_cols: [id, changed_at]\n")
        self.base.with_name("crm__other.yaml").write_text(BASE + "  envs:\n    DEV: {enabled: true}\n")
        self.write_override(OVERRIDE + "  enabled: false\n  safety_lag: 0\n")
        first, second = self.read("DEV")
        self.assertEqual((first.table.id, second.table.id), ("crm__in_state", "crm__other"))
        self.assertEqual(first.table.load_cols, ("id", "label"))
        self.assertIs(first.table.enabled, False)
        self.assertEqual(first.table.safety_lag, "0")
        self.assertIs(second.table.enabled, True)
        self.assertEqual(second.table.safety_lag, "5 minutes")

    def test_null_clears_nullable_fields(self):
        self.base.write_text(BASE + "  load_cols: [id]\n  safety_lag: 10 minutes\n", encoding="utf-8")
        self.write_override("  load_cols: null\n  safety_lag: ~\n")
        flow, = self.read("DEV")
        self.assertIsNone(flow.table.load_cols)
        self.assertIsNone(flow.table.safety_lag)
        self.assertEqual(flow.table.watermark_col, "changed_at")

    def test_required_fields_after_merge(self):
        self.base.write_text(BASE.replace("  timezone: Europe/Moscow\n", ""), encoding="utf-8")
        with self.assertRaisesRegex(ConfigError, "flows/crm__in_state.yaml.*crm__in_state.*timezone"):
            self.read()
        self.write_override(OVERRIDE + "  timezone: UTC\n")
        self.assertEqual(self.read("DEV")[0].planning.timezone, "UTC")

    def test_invalid_environment(self):
        for env in (None, "dev", "", ".", "..", "../dev", "/tmp/test", "a/b", r"a\b", "a\x00b", 1):
            with self.subTest(env=env), self.assertRaisesRegex(ConfigError, "env"):
                self.read(env)
        with self.assertRaisesRegex(ConfigError, "prod.yaml"):
            self.read("PROD")
        (self.override.parent / "prod.yaml").symlink_to(self.override)
        with self.assertRaisesRegex(ConfigError, "prod.yaml.*config_dir"):
            self.read("PROD")

    def test_duplicate_keys_and_ids(self):
        for data, field in (
            (BASE + BASE, "source"),
            (BASE + "  envs:\n    DEV:\n      enabled: true\n      enabled: false\n", "enabled"),
            (BASE + "  'enabled': true\n", "enabled"),
            (BASE + "  envs: {DEV: {}, DEV: {}}", "DEV"),
        ):
            self.base.write_text(data)
            with self.assertRaisesRegex(ConfigError, f"crm__in_state.*повтор.*{field}"):
                self.read("DEV")

    def test_unknown_id_field_and_types(self):
        self.write_override("id: crm__missing\n")
        with self.assertRaisesRegex(ConfigError, "crm__in_state.*id"):
            self.read("DEV")
        for field, value in (
            ("extra", "anything"), ("schedule", "false"), ("timezone", "null"),
            ("enabled", "0"), ("enabled", '"false"'), ("row_hash", "null"),
            ("retention_batch", "true"), ("retention_batch", '"10"'),
            ("key_cols", "id"), ("key_cols", "[[id]]"), ("load_cols", "[id, 7]"),
            ("load_cols", "[null]"), ("load_mode", "null"), ("safety_lag", "false"),
            ("target", "!custom app_schema.state_dst"), ("watermark_col", "{}"),
            ("enabled", "!!python/object/apply:bool [1]"), ("load_cols", "&loop [*loop]"),
        ):
            with self.subTest(field=field, value=value):
                self.write_override(f"  {field}: {value}\n")
                with self.assertRaisesRegex(ConfigError, f"flows/.*crm__in_state.*{field}"):
                    self.read("DEV")

    def test_reject_bad_base_even_when_overridden(self):
        self.base.write_text(BASE.replace('"*/15 * * * *"', "12"), encoding="utf-8")
        with self.assertRaisesRegex(ConfigError, "flows/crm__in_state.yaml.*crm__in_state.*schedule"):
            self.read("DEV")

    def test_malformed_files(self):
        for data in ("", "{}", "id: test", "- 1", "- {}", "- id: 42", "- id: ''",
                     "- id: crm__in_state\n  1: value", "- id: [", "[]\n---\n[]",
                     r'- id: "\UFFFFFFFF"', r'- id: "\uD800"', r'- id: "a\x00b"',
                     "!!python/object:builtins.dict {}", "!!python/tuple []"):
            with self.subTest(data=data):
                self.base.write_text(data, encoding="utf-8")
                with self.assertRaisesRegex(ConfigError, "flows/crm__in_state.yaml"):
                    self.read()
        self.base.write_bytes(b"\xff")
        with self.assertRaisesRegex(ConfigError, "UTF-8"):
            self.read()

    def test_error_does_not_echo_input(self):
        for data in ("- id: crm__in_state\n  password: dummy_marker", "- [dummy_marker"):
            self.write_override(data)
            with self.assertRaises(ConfigError) as error:
                self.read("DEV")
            self.assertNotIn("dummy_marker", str(error.exception))
