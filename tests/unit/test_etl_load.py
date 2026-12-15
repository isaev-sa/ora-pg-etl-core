"""Контракт PythonOperator и транзакций загрузки без Airflow и БД."""

from datetime import datetime, timezone
from itertools import product
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import ANY, Mock, call, patch

from etl.dags.etl_load import UncertainLoad, execute_load, load_task, run_load
from etl.scripts.config import load_config


LOAD = "CALL etl.load(%s, %s, %s, %s)"
LOG = "CALL etl.log_load_error(%s, %s, %s, %s, %s, %s)"
SESSION = dict(isolation_level="READ COMMITTED", autocommit=False)
FLOW = dict(flow_id="test", profile="State-replace", base_direction="oracle2pg")


def manual(**conf):
    return SimpleNamespace(run_type="manual", conf=conf)


class Load(unittest.TestCase):
    def setUp(self):
        self.trace = Mock()
        self.first, self.second = self.trace.first, self.trace.second
        self.connect = self.trace.connect
        self.connect.side_effect = [self.first, self.second]
        self.cursor = self.first.cursor.return_value
        self.log = self.second.cursor.return_value
        self.error = RuntimeError("Ошибка 'вставки'\nконтекст ")

    def test_success_exact_order(self):
        result = run_load(self.connect, **FLOW, dag_run=manual(
            load_mode="full", delete_check="none", direction="pg2oracle"))
        self.assertIsNone(result)
        self.assertEqual(self.trace.mock_calls, [
            call.connect(), call.first.set_session(**SESSION), call.first.cursor(),
            call.first.cursor().execute(LOAD, ("test", "full", "none", "pg2oracle")),
            call.first.commit(), call.first.cursor().close(), call.first.close(),
        ])

    def test_defaults_and_nonmanual_runs(self):
        for run in (None, manual(), manual(direction=None, load_mode=None, delete_check=None),
                    SimpleNamespace(run_type="manual", conf=None),
                    SimpleNamespace(run_type="scheduled", conf={"load_mode": "full", "direction": 1}),
                    SimpleNamespace(run_type="backfill", conf={"delete_check": "by_hash"})):
            with self.subTest(run=run):
                connect = Mock()
                run_load(connect, **FLOW, dag_run=run)
                connect.return_value.cursor.return_value.execute.assert_called_once_with(
                    LOAD, ("test", None, None, None))

    def test_invalid_types_before_connection(self):
        for key in ("load_mode", "delete_check", "direction"):
            for value in (False, 0, 1.5, [], {}):
                with self.subTest(key=key, value=value), self.assertRaisesRegex(TypeError, key):
                    run_load(self.connect, **FLOW, dag_run=manual(**{key: value}))
        with self.assertRaises(TypeError):
            run_load(self.connect, **FLOW, dag_run=SimpleNamespace(run_type="manual", conf=[]))
        self.connect.assert_not_called()

    def test_rollback_then_separate_log(self):
        self.cursor.execute.side_effect = self.error
        start = datetime.now(timezone.utc)
        with self.assertRaises(RuntimeError) as raised:
            run_load(self.connect, **FLOW, dag_run=manual(load_mode="x' %s", direction=""))
        self.assertIs(raised.exception, self.error)
        self.assertEqual(self.trace.mock_calls, [
            call.connect(), call.first.set_session(**SESSION), call.first.cursor(),
            call.first.cursor().execute(LOAD, ("test", "x' %s", None, "")),
            call.first.rollback(), call.first.cursor().close(), call.first.close(),
            call.connect(), call.second.set_session(**SESSION), call.second.cursor(),
            call.second.cursor().execute(LOG, ("test", ANY, "error", str(self.error), "", "State-replace")),
            call.second.commit(), call.second.cursor().close(), call.second.close(),
        ])
        started = self.log.execute.call_args.args[1][1]
        self.assertLessEqual(start, started)
        self.assertLessEqual(started, datetime.now(timezone.utc))

    def test_setup_failure_is_not_a_rollback(self):
        for method in ("connect", "set_session", "cursor"):
            with self.subTest(method=method):
                connect = Mock()
                conn = connect.return_value
                failing = connect if method == "connect" else getattr(conn, method)
                failing.side_effect = self.error
                with self.assertRaises(RuntimeError) as raised:
                    run_load(connect, **FLOW)
                self.assertIs(raised.exception, self.error)
                connect.assert_called_once_with()
                conn.rollback.assert_not_called()
                conn.commit.assert_not_called()
                self.assertEqual(conn.close.call_count, int(method != "connect"))

    def test_call_without_message(self):
        interruption = KeyboardInterrupt()
        self.cursor.execute.side_effect = interruption
        with self.assertRaises(KeyboardInterrupt) as raised:
            run_load(self.connect, **FLOW)
        self.assertIs(raised.exception, interruption)
        self.first.rollback.assert_called_once_with()
        self.log.execute.assert_called_once_with(
            LOG, ("test", ANY, "error", "KeyboardInterrupt", "oracle2pg", "State-replace"))
        self.second.commit.assert_called_once_with()

    def test_log_failure_preserves_call_error(self):
        for method, error_type in product(("connect", "execute", "commit"), (OSError, BaseException)):
            with self.subTest(method=method, error_type=error_type):
                first, second = Mock(), Mock()
                original = RuntimeError("CALL")
                first.cursor.return_value.execute.side_effect = original
                error = error_type("внутренние данные подключения")
                connect = Mock(side_effect=[first, error if method == "connect" else second])
                if method == "execute":
                    second.cursor.return_value.execute.side_effect = error
                if method == "commit":
                    second.commit.side_effect = error
                with self.assertRaises(RuntimeError) as raised:
                    run_load(connect, **FLOW)
                self.assertIs(raised.exception, original)
                self.assertIn(error_type.__name__, original.__notes__[0])
                self.assertNotIn(str(error), original.__notes__[0])
                self.assertEqual(connect.call_count, 2)
                self.assertEqual(second.commit.call_count, int(method == "commit"))
                if method != "connect":
                    second.cursor.return_value.close.assert_called_once_with()
                    second.close.assert_called_once_with()

    def test_unconfirmed_rollback(self):
        self.cursor.execute.side_effect = self.error
        self.first.rollback.side_effect = OSError("rollback")
        with self.assertRaises(UncertainLoad) as raised:
            run_load(self.connect, **FLOW, dag_run=manual(direction="pg2oracle"))
        error = raised.exception
        self.assertEqual(error.phase, "ROLLBACK")
        self.assertEqual(error.attempt.direction, "pg2oracle")
        self.assertIs(error.__cause__.__context__, self.error)
        self.connect.assert_called_once_with()
        self.first.commit.assert_not_called()
        self.cursor.close.assert_called_once_with()
        self.first.close.assert_called_once_with()

    def test_close_errors_do_not_change_outcome(self):
        for call_error in (None, self.error):
            with self.subTest(failure=bool(call_error)), self.assertLogs("etl.dags.etl_load", "WARNING"):
                first, second = Mock(), Mock()
                for conn in (first, second):
                    conn.close.side_effect = OSError()
                    conn.cursor.return_value.close.side_effect = OSError()
                first.cursor.return_value.execute.side_effect = call_error
                connect = Mock(side_effect=[first, second])
                if call_error:
                    with self.assertRaises(RuntimeError) as raised:
                        run_load(connect, **FLOW)
                    self.assertIs(raised.exception, call_error)
                    second.commit.assert_called_once_with()
                    second.close.assert_called_once_with()
                else:
                    run_load(connect, **FLOW)
                    first.commit.assert_called_once_with()
                    connect.assert_called_once_with()
                first.close.assert_called_once_with()


class FailWithoutRetry(Exception):
    pass


class Operator(unittest.TestCase):
    def setUp(self):
        self.hook = Mock()
        self.connect = self.hook.return_value.get_conn
        self.conn = self.connect.return_value
        modules = {
            "airflow.operators.python": SimpleNamespace(PythonOperator=dict),
            "airflow.providers.postgres.hooks.postgres": SimpleNamespace(PostgresHook=self.hook),
            "airflow.exceptions": SimpleNamespace(AirflowFailException=FailWithoutRetry),
        }
        self.enterContext(patch.dict(sys.modules, modules))

    def test_only_three_manual_fields(self):
        flow = next(f for f in load_config("dev") if f.table.id == "out")
        task = load_task(flow)
        self.hook.assert_not_called()
        self.assertEqual(task["retries"], 2)
        self.assertFalse(task["do_xcom_push"])
        run = manual(id="in", flow_id="in", profile="Event-append", base_direction="oracle2pg",
                     postgres_conn_id="other", source="x", target="y", delete_check="generation")
        self.conn.cursor.return_value.execute.side_effect = ValueError("rejected")
        log = Mock()
        self.connect.side_effect = [self.conn, log]
        with self.assertRaises(ValueError):
            task["python_callable"](**task["op_kwargs"], dag_run=run)
        self.hook.assert_called_once_with(postgres_conn_id="lab")
        self.conn.cursor.return_value.execute.assert_called_once_with(
            LOAD, ("out", None, "generation", None))
        log.cursor.return_value.execute.assert_called_once_with(
            LOG, ("out", ANY, "error", "rejected", "pg2oracle", "State-replace"))

    def test_commit_error_disables_retry_without_error_log(self):
        for cause in (OSError("commit"), BaseException("timeout")):
            with self.subTest(cause=cause):
                self.hook.reset_mock()
                self.conn.commit.side_effect = cause
                with self.assertRaises(FailWithoutRetry) as raised:
                    execute_load(**FLOW, postgres_conn_id="custom", dag_run=manual())
                self.hook.assert_called_once_with(postgres_conn_id="custom")
                self.connect.assert_called_once_with()
                self.conn.commit.assert_called_once_with()
                self.conn.rollback.assert_not_called()
                self.conn.cursor.return_value.close.assert_called_once_with()
                self.conn.close.assert_called_once_with()
                error = raised.exception.__cause__
                self.assertIsInstance(error, UncertainLoad)
                self.assertIs(error.__cause__, cause)
                self.assertEqual(error.phase, "COMMIT")
                self.assertEqual(error.attempt.direction, "oracle2pg")

    def test_interrupted_close_does_not_enable_retry(self):
        for phase in ("success", "COMMIT", "ROLLBACK"):
            with self.subTest(phase=phase), self.assertLogs("etl.dags.etl_load", "WARNING"):
                self.hook.reset_mock()
                conn = self.connect.return_value = Mock()
                cursor = conn.cursor.return_value
                cursor.close.side_effect = BaseException("timeout")
                conn.close.side_effect = BaseException("timeout")
                if phase == "success":
                    execute_load(**FLOW, postgres_conn_id="lab", dag_run=manual())
                    conn.commit.assert_called_once_with()
                else:
                    if phase == "COMMIT":
                        conn.commit.side_effect = OSError()
                    else:
                        cursor.execute.side_effect = RuntimeError()
                        conn.rollback.side_effect = OSError()
                    with self.assertRaises(FailWithoutRetry) as raised:
                        execute_load(**FLOW, postgres_conn_id="lab", dag_run=manual())
                    self.assertEqual(raised.exception.__cause__.phase, phase)
                cursor.close.assert_called_once_with()
                conn.close.assert_called_once_with()
                self.connect.assert_called_once_with()
