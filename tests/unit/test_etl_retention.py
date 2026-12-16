"""Контракт вызова etl.retention без Airflow и БД."""

from dataclasses import replace
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, call, patch

from etl.airflow_dags.ora_pg_etl.core.etl_retention import execute_retention, retention_task
from etl.airflow_dags.ora_pg_etl.core.scripts.config import load_config


class RetentionTask(unittest.TestCase):
    def setUp(self):
        self.hook = Mock()
        modules = {
            "airflow.operators.python": SimpleNamespace(PythonOperator=dict),
            "airflow.providers.postgres.hooks.postgres": SimpleNamespace(PostgresHook=self.hook),
        }
        self.enterContext(patch.dict(sys.modules, modules))

    def test_one_top_level_call(self):
        for error in (None, RuntimeError("отказ второй порции")):
            with self.subTest(error=error):
                self.hook.reset_mock()
                conn = self.hook.return_value.get_conn.return_value
                conn.cursor.return_value.execute.side_effect = error
                args = dict(flow_id="in_retention", postgres_conn_id="east")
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
                    call().get_conn().cursor().execute("CALL etl.retention(%s)", ("in_retention",)),
                    call().get_conn().cursor().close(), call().get_conn().close(),
                ])

    def test_long_ids_preserve_last_character_and_connection(self):
        flow = next(f for f in load_config() if f.table.id == "in_retention")
        for name in ("east", "west"):
            key = "a" * 236 + name[0]
            task = retention_task(replace(flow, table=replace(flow.table, id=key, enabled=True),
                                          planning=replace(flow.planning, postgres_conn_id=name)))
            self.assertEqual(task["task_id"], "clean_" + key)
            self.assertLessEqual(len(task["task_id"]), 250)
            self.assertEqual(task["op_kwargs"], dict(flow_id=key, postgres_conn_id=name))
            self.assertIs(task["python_callable"], execute_retention)
            self.assertFalse(task["do_xcom_push"])
            self.assertEqual(task["retries"], 0)
        self.hook.assert_not_called()
