"""Проверяет поставку автономного SQL без запуска PostgreSQL."""

from contextlib import redirect_stderr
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
        self.assertLess(result.index(command), result.index("CREATE ROLE"))

        # При изменении самого блока нельзя молча потерять новую команду.
        schema.write_text(original.replace("SELECT format(", command + "SELECT format("),
                          encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "блок psql"):
            installer.build(root)

    def test_role_commands_with_comments(self):
        root = self.source_copy()
        source = root / "03_load_pg2oracle.sql"
        original = source.read_text(encoding="utf-8")
        source.write_text("-- Владелец\n" + original.replace("RESET ROLE;", "/* Возврат */ RESET ROLE;"),
                          encoding="utf-8")
        result = installer.build(root)
        self.assertEqual(result.count("SET LOCAL ROLE %I"), 4)
        self.assertEqual(result.count("set_config('role', v_original_role, true)"), 4)
        source.write_text(original.replace("RESET ROLE;", ""), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "восстановление роли"):
            installer.build(root)

    def test_runner_check_cannot_be_dropped(self):
        root = self.source_copy()
        source = root / "02_load_oracle2pg.sql"
        original = source.read_text(encoding="utf-8")
        source.write_text(original.replace("AS runner_access", "AS renamed"), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "блок psql"):
            installer.build(root)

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
