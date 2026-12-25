"""Проверяет поставку автономного SQL без запуска PostgreSQL."""

from contextlib import redirect_stderr
from hashlib import sha256
import io
from pathlib import Path
import re
import shutil
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from tools import build_install_sql as installer


class InstallSQL(unittest.TestCase):
    def source_copy(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        for name in installer.SOURCES:
            shutil.copyfile(installer.SQL / name, root / name)
        shutil.copytree(installer.SQL / "migrations", root / "migrations")
        return root

    def test_current_file(self):
        self.assertTrue(
            installer.OUTPUT.read_bytes() == installer.build().encode("utf-8"),
            "Пересоберите etl/sql/install.sql командой python tools/build_install_sql.py",
        )

    def test_core_has_no_oracle_dictionary_queries(self):
        # Отдельные ALL_* доступны без GRANT. Успешный вызов на XE сам по себе
        # не выявит такое обращение, в том числе внутри динамического SQL.
        dags = installer.SQL.parent / "airflow_dags"
        files = [*installer.SQL.rglob("*.sql"), *dags.rglob("*.py")]
        forbidden = re.compile(
            r'\boracle_key_catalog_|\b(?:FROM|JOIN)\s+"?(?:SYS"?\s*\.\s*"?|'
            r'(?:ALL_|DBA_|USER_|V\$|GV\$))[A-Z0-9_$]+', re.I)
        for file in files:
            with self.subTest(file=file):
                source = file.read_text(encoding="utf-8")
                self.assertNotRegex(source, forbidden)

    def test_unchanged_definitions(self):
        # Вложенные строки, комментарии и COMMIT должны остаться частью исходных тел.
        source = "\n".join((installer.SQL / name).read_text(encoding="utf-8")
                           for name in installer.SOURCES)
        script = installer.OUTPUT.read_text(encoding="utf-8")
        definitions = re.compile(r"CREATE OR REPLACE (?:FUNCTION|PROCEDURE) .*?\$\$;", re.S)
        expected = definitions.findall(source)
        self.assertTrue(expected)
        self.assertEqual(definitions.findall(script), expected)

    def test_migrations_are_included_in_order(self):
        root = self.source_copy()
        files = sorted((root / "migrations").glob("*.sql"))
        script = installer.build(root)
        self.assertNotIn(r"\ir ", script)
        for file in files:
            self.assertEqual(script.count(file.read_text(encoding="utf-8").strip()), 1)
        shutil.copyfile(files[0], root / "migrations" / "999_extra.sql")
        with self.assertRaisesRegex(ValueError, "Список миграций"):
            installer.build(root)

    def test_published_migration_checksums(self):
        for name, checksum in (
            ("001_initial.sql", "43b2d5abc9e8e1e70f0ed6ec8f9333f4412aac3872906df11f43758ff36165dd"),
            ("002_delete_check.sql", "129118ddddf90264ff1ee3623bfc97bad07f450e5206795bbc30b1fc167777f8"),
            ("003_role_mode.sql", "e906411c8072c85ac417b747ee9eb56575ce093ae340bc22e2acc68a707ee6ab"),
            ("004_load_steps.sql", "fc16c7cf7bdab8b8d659b8eebd5ab64e5b7827277b7917d9d9e7813f6c141e8d"),
            ("005_view_bindings.sql", "0f4f78c24e52d893c03a51431356ed35fbffa3a30d101ae8aa1f4b9c8dedea84"),
        ):
            with self.subTest(migration=name):
                source = (installer.SQL / "migrations" / name).read_text(encoding="utf-8")
                self.assertEqual(sha256(source.split("$migration$")[1].encode()).hexdigest(), checksum)

    def test_invalid_migration(self):
        root = self.source_copy()
        file = root / "migrations" / "001_initial.sql"
        file.write_text(file.read_text(encoding="utf-8") + "SELECT 1;\n", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "оформление миграции"):
            installer.build(root)
        schema = root / "01_schema.sql"
        source = schema.read_text(encoding="utf-8")
        release, revision = installer.target(source)
        schema.write_text(source.replace(f"'{release}'", "'0.01.0'"), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "версию выпуска"):
            installer.build(root)
        schema.write_text(source.replace(f"v_target_revision constant integer := {revision};",
                                         f"v_target_revision constant integer := {revision + 1};"), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "Целевая ревизия"):
            installer.build(root)
        file.rename(file.with_name("000_initial.sql"))
        schema.write_text(source.replace("001_initial.sql", "000_initial.sql"), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "нумерация"):
            installer.build(root)

    def test_new_sql_around_psql_commands(self):
        root = self.source_copy()
        schema = root / "01_schema.sql"
        original = schema.read_text(encoding="utf-8")
        command = "SET LOCAL lock_timeout = '5s';\n"
        schema.write_text(command + original, encoding="utf-8")
        result = installer.build(root)
        self.assertLess(result.index(command), result.index("DO $prepare$"))
        schema.write_text(original.replace("AS etl_original_path,", "AS new_path,"),
                          encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "блок psql"):
            installer.build(root)

    def test_privilege_check_cannot_be_dropped(self):
        root = self.source_copy()
        source = root / "04_retention.sql"
        original = source.read_text(encoding="utf-8")
        source.write_text(original.replace(installer.APPLY_PRIVILEGES, ""), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "применение прав"):
            installer.build(root)

    def test_role_switch_parameters_absent(self):
        script = installer.build(self.source_copy())
        self.assertNotIn("SET LOCAL ROLE", script)
        self.assertNotIn("v_allow_role_change", script)
        self.assertNotIn("v_single_user_mode", script)

    def test_check_never_writes(self):
        with TemporaryDirectory() as directory:
            output = Path(directory) / "install.sql"
            with (patch.object(installer, "OUTPUT", output),
                  patch.object(sys, "argv", ["build_install_sql.py", "--check"]),
                  redirect_stderr(io.StringIO())):
                self.assertEqual(installer.main(), 1)
                self.assertFalse(output.exists())
                output.write_bytes(b"old")
                self.assertEqual(installer.main(), 1)
                self.assertEqual(output.read_bytes(), b"old")
                output.write_bytes(installer.build().encode("utf-8"))
                self.assertEqual(installer.main(), 0)
