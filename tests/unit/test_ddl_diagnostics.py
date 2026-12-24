"""Ручной generate_ddl на CRM DEV с подставными сеансами PostgreSQL."""

from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
import json
from pathlib import Path
import traceback
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, patch
import warnings

from psycopg2 import Error, extensions, sql

from etl.airflow_dags.ora_pg_etl.core import admin, runtime
from etl.airflow_dags.ora_pg_etl.core.scripts import config_db


ROOT = Path(__file__).resolve().parents[2] / "etl/airflow_dags"
KEY = "crm__clients"
MARKER = "ddl_private_marker"
SOURCE = (42, "oracle_crm", "clients", "f", True)
TARGET = (None, "crm", "clients", None, True)


class AdminDDL(unittest.TestCase):
    def setUp(self):
        self.runner, self.owner = MagicMock(), MagicMock()
        self.cur = self.owner.cursor.return_value.__enter__.return_value
        self.cur.fetchall.return_value = [(True,)]  # project_mode
        self.connect = self.enterContext(patch.object(
            admin, "_connect", side_effect=[self.runner, self.owner]))
        self.enterContext(patch.object(runtime, "_environment", return_value="DEV"))
        self.enterContext(patch.object(config_db, "_verify", return_value=MARKER))
        self.enterContext(patch.object(config_db, "assume_owner"))
        # Для рендеринга простых имён CRM psycopg2 требует живой курсор.
        self.enterContext(patch.object(extensions, "quote_ident", lambda name, cur: f'"{name}"'))

    def _run(self, status, message=None, *, flow_id=KEY):
        run = runtime.Run("run", "manual", dict(operation="generate_ddl", project="crm", flow_id=flow_id))
        trace = rejection = ""
        with (patch.object(runtime, "_check_run", return_value=run),
              redirect_stdout(StringIO()) as output, redirect_stderr(StringIO()) as errors,
              self.assertNoLogs(level="DEBUG"), warnings.catch_warnings(record=True) as caught):
            warnings.simplefilter("always")
            try:
                admin._run(ROOT, "run")
            except admin._Rejected as exc:
                trace = traceback.format_exc()
                rejection = str(exc)
        self.assertEqual(caught, [])
        self.assertEqual(errors.getvalue(), "")
        self.assertNotIn(MARKER, output.getvalue() + trace)
        self.assertEqual(trace.count("Traceback (most recent call last)"), int(status != "ok"))
        if status is None:
            self.assertEqual(rejection, "Проверьте доступность проекта, принадлежность полного ID и логической БД")
            self.connect.assert_not_called()
            self.assertEqual(output.getvalue(), "")
            return
        self.assertEqual(rejection, "" if status == "ok" else
                         "Проверьте статусы БД. Перед повтором сверьте конфигурацию")
        self.runner.set_session.assert_called_once_with(readonly=True, autocommit=False)
        self.runner.commit.assert_not_called()
        self.runner.rollback.assert_called_once_with()
        self.runner.close.assert_called_once_with()
        self.owner.set_session.assert_called_once_with(
            isolation_level="READ COMMITTED", readonly=True, autocommit=False)
        self.owner.close.assert_called_once_with()
        self.assertEqual((self.owner.commit.call_count, self.owner.rollback.call_count),
                         (1, 0) if status == "ok" else (0, 1))
        line, = output.getvalue().splitlines()
        self.assertTrue(line.startswith("ETL_ADMIN "))
        self.assertEqual(json.loads(line.removeprefix("ETL_ADMIN ")),
                         dict(project="crm", postgres="dwh", status=status, messages=[message]))

    def test_missing_source(self):
        self.cur.fetchone.return_value = (None, "oracle_crm", "clients", None, True)
        self._run("failed", f"{KEY} — generate_ddl / source — объект отсутствует. Проверьте имя и схему.")

    def test_source_schema_without_usage(self):
        self.cur.fetchone.return_value = (*SOURCE[:-1], False)
        self._run("failed", f"{KEY} — generate_ddl / source — нет USAGE на схему. "
                  "Проверьте права владельца ядра.")

    def _catalog(self, remote):
        self.cur.fetchone.side_effect = [SOURCE, (42,), (True,), TARGET, TARGET, (32,), (True,)]
        binding = (*SOURCE[:3], "crm_read", "R10_CRM", remote)
        self.cur.fetchall.side_effect = [[(True,)], [binding]]

    def test_substituted_oracle_table(self):
        self._catalog(MARKER)
        self._run("failed", f"{KEY} — generate_ddl / source — привязка Oracle не соответствует "
                  "разрешению проекта. Сверьте объект и маршрут FDW.")

    def _projection(self):
        self._catalog("CLIENTS")
        self.cur.__iter__.side_effect = [
            iter([("id",), ("updated_at",)]),
            iter([("id", "integer", True, False, False),
                  ("updated_at", "timestamp without time zone", True, True, True)]),
        ]

    def _fail_key(self, state):
        self._projection()

        class DriverError(Error):
            pgcode = state
            diag = SimpleNamespace(message_detail=MARKER, message_hint=MARKER, internal_query=MARKER)
            cursor = self.cur

        def execute(query, params=None):
            if isinstance(query, sql.Composed) and query.as_string(self.cur).startswith("PREPARE etl_ddl_key "):
                self.cur.query = f"SELECT '{MARKER}'".encode()
                raise DriverError(MARKER)

        self.cur.execute.side_effect = execute

    def test_key_driver_error(self):
        self._fail_key("42883")
        self._run("failed", f"{KEY} — generate_ddl / key_cols — причина не установлена. "
                  "Проверьте параметры этого этапа и журнал БД у администратора (SQLSTATE 42883).")

    def test_session_lost_during_key_check(self):
        self._fail_key("08006")
        self._run("failed", "группа — generate_ddl / session — проверьте подключение, "
                  "идентичность БД и логины сеанса (SQLSTATE 08006).")

    def test_allowed_ddl(self):
        self._projection()
        self._run("ok", 'CREATE TABLE "crm"."clients" (\n    "id" integer,\n'
                  '    "updated_at" timestamp without time zone,\n    PRIMARY KEY ("id")\n);')

    def test_unknown_id_from_dagrun(self):
        self._run(None, flow_id=f"crm__{MARKER}")
