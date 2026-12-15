"""Проверки чтения YAML на отдельных файлах без БД и Airflow."""

from dataclasses import asdict, FrozenInstanceError
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from etl.scripts.config import ConfigError, load_config, select_tables


BASE = """\
- id: in_state
  source: oracle_filt.active_state
  target: app_schema.state_dst
  profile: State-incremental
  key_cols: [id]
  watermark_col: changed_at
  schedule: "*/15 * * * *"
  timezone: Europe/Moscow
  postgres_conn_id: lab
  enabled: false
"""

OVERRIDE = """\
- id: in_state
  schedule: "0 * * * *"
  load_cols: [id, label]
"""


class ReadConfig(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.directory = Path(temp.name)
        self.base = self.directory / "integrations.base.yaml"
        self.override = self.directory / "envs" / "qa-1.yaml"
        self.override.parent.mkdir()
        self.base.write_text(BASE, encoding="utf-8")
        self.override.write_text(OVERRIDE, encoding="utf-8")

    def read(self, env=None):
        return load_config(env, config_dir=self.directory)

    def test_select_tables_after_override(self):
        self.base.write_text(BASE + BASE.replace("in_state", "other"), encoding="utf-8")
        first, second = self.read("qa-1")
        for key, expected in ((None, [first.table, second.table]), ("in_state", [first.table]),
                              ("other", [second.table])):
            self.assertEqual(select_tables("qa-1", config_dir=self.directory, flow_id=key), expected)
        with self.assertRaisesRegex(ConfigError, "Неизвестный id"):
            select_tables("qa-1", config_dir=self.directory, flow_id="missing")

    def test_base_and_environment(self):
        original, = self.read()
        updated, = self.read("qa-1")
        self.assertEqual(original.planning.schedule, "*/15 * * * *")
        self.assertIsNone(original.table.load_cols)
        self.assertEqual(updated.planning.schedule, "0 * * * *")
        self.assertEqual(updated.planning.timezone, "Europe/Moscow")
        self.assertEqual(updated.planning.postgres_conn_id, "lab")
        self.assertTrue(asdict(updated.planning).keys().isdisjoint(asdict(updated.table)))
        self.assertEqual(updated.table.load_cols, ("id", "label"))
        self.assertEqual(updated.table.key_cols, ("id",))
        self.assertIs(updated.table.enabled, False)
        self.assertEqual(updated.table.source, "oracle_filt.active_state")
        self.assertEqual(updated.table.target, "app_schema.state_dst")
        with self.assertRaises(FrozenInstanceError):
            updated.table.enabled = True
        self.assertEqual(self.read(), (original,))
        self.assertEqual(self.base.read_text(encoding="utf-8"), BASE)

    def test_order_replacement_zero_and_false(self):
        self.base.write_text(BASE.replace("false", "true") + "  load_cols: [id, changed_at]\n"
                             + BASE.replace("in_state", "other"), encoding="utf-8")
        self.override.write_text("- id: other\n  enabled: true\n" + OVERRIDE
                                 + "  enabled: false\n  safety_lag: 0\n", encoding="utf-8")
        first, second = self.read("qa-1")
        self.assertEqual((first.table.id, second.table.id), ("in_state", "other"))
        self.assertEqual(first.table.load_cols, ("id", "label"))
        self.assertIs(first.table.enabled, False)
        self.assertEqual(first.table.safety_lag, "0")
        self.assertIs(second.table.enabled, True)
        self.assertEqual(second.table.safety_lag, "5 minutes")

    def test_null_clears_nullable_fields(self):
        self.base.write_text(BASE + "  load_cols: [id]\n  safety_lag: 10 minutes\n", encoding="utf-8")
        self.override.write_text("- id: in_state\n  load_cols: null\n  safety_lag: ~\n", encoding="utf-8")
        flow, = self.read("qa-1")
        self.assertIsNone(flow.table.load_cols)
        self.assertIsNone(flow.table.safety_lag)
        self.assertEqual(flow.table.watermark_col, "changed_at")

    def test_required_fields_after_merge(self):
        self.base.write_text(BASE.replace("  timezone: Europe/Moscow\n", ""), encoding="utf-8")
        with self.assertRaisesRegex(ConfigError, "integrations.base.yaml.*in_state.*timezone"):
            self.read()
        self.override.write_text(OVERRIDE + "  timezone: UTC\n", encoding="utf-8")
        self.assertEqual(self.read("qa-1")[0].planning.timezone, "UTC")

    def test_spec_example_with_explicit_modes(self):
        spec = Path(__file__).resolve().parents[2] / "specs" / "ЯДРО-ETL-ТЗ.md"
        example = spec.read_text(encoding="utf-8").split("## 9. Обвязка")[1].split("```yaml\n")[1].split("```")[0]
        self.base.write_text(example, encoding="utf-8")
        incoming, outgoing = self.read()
        self.assertEqual(incoming.table.load_mode, "incremental")
        self.assertEqual(outgoing.table.write_mode, "replace")
        self.assertEqual(outgoing.table.direction, "pg2oracle")
        self.assertEqual(incoming.planning.postgres_conn_id, "lab")
        self.assertEqual(outgoing.planning.postgres_conn_id, "lab")

    def test_invalid_environment(self):
        for env in ("", ".", "..", "../qa-1", "/tmp/test", "a/b", r"a\b", "a\x00b", 1):
            with self.subTest(env=env), self.assertRaisesRegex(ConfigError, "env"):
                self.read(env)
        (self.override.parent / "link.yaml").symlink_to(self.base)
        with self.assertRaisesRegex(ConfigError, "link.yaml.*env"):
            self.read("link")
        with self.assertRaisesRegex(ConfigError, "missing.yaml"):
            self.read("missing")

    def test_duplicate_keys_and_ids(self):
        for path, data, field in (
            (self.base, BASE + BASE, "id"),
            (self.override, OVERRIDE + OVERRIDE, "id"),
            (self.base, BASE + "  'enabled': true\n", "enabled"),
            (self.override, OVERRIDE + "  id: replacement\n", "id"),
        ):
            with self.subTest(file=path, field=field):
                self.base.write_text(BASE, encoding="utf-8")
                path.write_text(data, encoding="utf-8")
                with self.assertRaisesRegex(ConfigError, f"{path.name}.*in_state.*повтор.*{field}"):
                    self.read("qa-1")

    def test_unknown_id_field_and_types(self):
        self.override.write_text("- id: missing\n", encoding="utf-8")
        with self.assertRaisesRegex(ConfigError, "qa-1.yaml.*missing.*id"):
            self.read("qa-1")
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
                self.override.write_text(f"- id: in_state\n  {field}: {value}\n", encoding="utf-8")
                with self.assertRaisesRegex(ConfigError, f"qa-1.yaml.*in_state.*{field}"):
                    self.read("qa-1")

    def test_reject_bad_base_even_when_overridden(self):
        self.base.write_text(BASE.replace('"*/15 * * * *"', "12"), encoding="utf-8")
        with self.assertRaisesRegex(ConfigError, "integrations.base.yaml.*in_state.*schedule"):
            self.read("qa-1")

    def test_malformed_files(self):
        for data in ("", "{}", "id: test", "- 1", "- {}", "- id: 42", "- id: ''",
                     "- id: in_state\n  1: value", "- id: [", "[]\n---\n[]",
                     r'- id: "\UFFFFFFFF"', r'- id: "\uD800"', r'- id: "a\x00b"',
                     "!!python/object:builtins.dict {}", "!!python/tuple []"):
            with self.subTest(data=data):
                self.base.write_text(data, encoding="utf-8")
                with self.assertRaisesRegex(ConfigError, "integrations.base.yaml"):
                    self.read()
        self.base.write_bytes(b"\xff")
        with self.assertRaisesRegex(ConfigError, "UTF-8"):
            self.read()

    def test_error_does_not_echo_input(self):
        for data in ("- id: in_state\n  password: dummy_marker", "- [dummy_marker"):
            self.override.write_text(data, encoding="utf-8")
            with self.assertRaises(ConfigError) as error:
                self.read("qa-1")
            self.assertNotIn("dummy_marker", str(error.exception))
