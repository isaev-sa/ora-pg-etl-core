"""Контракт вызова etl.retention без Airflow и БД."""

import sys
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, call, patch

from etl.airflow_dags.ora_pg_etl.core.etl_retention import execute_retention


class RetentionTask(unittest.TestCase):
    def setUp(self):
        self.hook = Mock()
        modules = {
            "airflow.providers.postgres.hooks.postgres": SimpleNamespace(PostgresHook=self.hook),
        }
        self.enterContext(patch.dict(sys.modules, modules))

    def test_one_top_level_call(self):
        for error in (None, RuntimeError("отказ второй порции")):
            with self.subTest(error=error):
                self.hook.reset_mock()
                conn = self.hook.return_value.get_conn.return_value
                conn.cursor.return_value.execute.side_effect = error
                args = dict(flow_id="crm__retention", postgres_conn_id="east", check_session=self.hook.verify)
                if error:
                    with self.assertRaises(RuntimeError) as raised:
                        execute_retention(**args)
                    self.assertIs(raised.exception, error)
                else:
                    self.assertIsNone(execute_retention(**args))
                self.assertEqual(self.hook.mock_calls, [
                    call(postgres_conn_id="east"), call().get_conn(),
                    call().get_conn().set_session(isolation_level="READ COMMITTED", autocommit=True),
                    call().get_conn().cursor(),
                    call.verify(conn.cursor.return_value),
                    call().get_conn().cursor().execute("CALL etl.retention(%s)", ("crm__retention",)),
                    call().get_conn().cursor().close(), call().get_conn().close(),
                ])

    def test_rejection_before_call_closes_same_session(self):
        conn = self.hook.return_value.get_conn.return_value
        verify = Mock(side_effect=RuntimeError("blocked"))
        with self.assertRaisesRegex(RuntimeError, "blocked"):
            execute_retention(flow_id="crm__retention", postgres_conn_id="east", check_session=verify)
        verify.assert_called_once_with(conn.cursor.return_value)
        conn.cursor.return_value.execute.assert_not_called()
        conn.cursor.return_value.close.assert_called_once_with()
        conn.close.assert_called_once_with()
