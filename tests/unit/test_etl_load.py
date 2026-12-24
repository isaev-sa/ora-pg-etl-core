"""Контракт PythonOperator и транзакций загрузки без Airflow и БД."""

from datetime import datetime, timezone
from itertools import product
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import ANY, Mock, call, patch

from etl.airflow_dags.ora_pg_etl.core import factory
from etl.airflow_dags.ora_pg_etl.core.etl_load import LoadStopped, UncertainLoad, run_load
from etl.airflow_dags.ora_pg_etl.core.etl_reconcile import variable_key


LOAD = "CALL etl.load(%s, %s, %s, %s)"
LOG = "CALL etl.log_load_error(%s, %s, %s, %s, %s, %s)"
SESSION = dict(isolation_level="READ COMMITTED", autocommit=False)


def manual(**conf):
    return SimpleNamespace(run_type="manual", conf=conf)


class Load(unittest.TestCase):
    def setUp(self):
        self.trace = Mock()
        self.flow = dict(flow_id="test", profile="State-replace", base_direction="oracle2pg",
                         verify_session=self.trace.verify, before_call=self.trace.admit)
        self.guard = self.trace.guard
        self.guard.pending.return_value = False
        self.first, self.second = self.trace.first, self.trace.second
        self.connect = self.trace.connect
        self.connect.side_effect = [self.first, self.second]
        self.cursor = self.first.cursor.return_value
        self.log = self.second.cursor.return_value
        self.error = RuntimeError("Ошибка 'вставки'\nконтекст ")

    def test_success_exact_order(self):
        result = run_load(self.connect, guard=self.guard, **self.flow, dag_run=manual(
            load_mode="full", delete_check="none", direction="pg2oracle"))
        self.assertIsNone(result)
        self.assertEqual(self.trace.mock_calls, [
            call.guard.pending(), call.connect(), call.first.set_session(**SESSION), call.first.cursor(),
            call.verify(self.cursor), call.admit(self.cursor),
            call.first.cursor().execute(LOAD, ("test", "full", "none", "pg2oracle")),
            call.guard.hold(ANY, "COMMIT"), call.first.commit(), call.guard.release(),
            call.first.cursor().close(), call.first.close(),
        ])

    def test_defaults_and_nonmanual_runs(self):
        for run in (None, manual(), manual(direction=None, load_mode=None, delete_check=None),
                    SimpleNamespace(run_type="manual", conf=None),
                    SimpleNamespace(run_type="scheduled", conf={"load_mode": "full", "direction": 1}),
                    SimpleNamespace(run_type="backfill", conf={"delete_check": "by_hash"})):
            with self.subTest(run=run):
                connect = Mock()
                run_load(connect, guard=self.guard, **self.flow, dag_run=run)
                connect.return_value.cursor.return_value.execute.assert_called_once_with(
                    LOAD, ("test", None, None, None))

    def test_invalid_types_before_connection(self):
        for key in ("load_mode", "delete_check", "direction"):
            for value in (False, 0, 1.5, [], {}):
                with self.subTest(key=key, value=value), self.assertRaisesRegex(TypeError, key):
                    run_load(self.connect, guard=self.guard, **self.flow, dag_run=manual(**{key: value}))
        with self.assertRaises(TypeError):
            run_load(self.connect, guard=self.guard, **self.flow, dag_run=SimpleNamespace(run_type="manual", conf=[]))
        self.connect.assert_not_called()

    def test_rollback_then_separate_log(self):
        self.cursor.execute.side_effect = self.error
        start = datetime.now(timezone.utc)
        with self.assertRaises(RuntimeError) as raised:
            run_load(self.connect, guard=self.guard, **self.flow, dag_run=manual(load_mode="x' %s", direction=""))
        self.assertIs(raised.exception, self.error)
        self.assertEqual(self.trace.mock_calls, [
            call.guard.pending(), call.connect(), call.first.set_session(**SESSION), call.first.cursor(),
            call.verify(self.cursor), call.admit(self.cursor),
            call.first.cursor().execute(LOAD, ("test", "x' %s", None, "")),
            call.first.rollback(), call.first.cursor().close(), call.first.close(),
            call.connect(), call.second.set_session(**SESSION), call.second.cursor(),
            call.verify(self.log),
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
                    run_load(connect, guard=self.guard, **self.flow)
                self.assertIs(raised.exception, self.error)
                connect.assert_called_once_with()
                conn.rollback.assert_not_called()
                conn.commit.assert_not_called()
                self.assertEqual(conn.close.call_count, int(method != "connect"))

    def test_call_without_message(self):
        interruption = KeyboardInterrupt()
        self.cursor.execute.side_effect = interruption
        with self.assertRaises(KeyboardInterrupt) as raised:
            run_load(self.connect, guard=self.guard, **self.flow)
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
                    run_load(connect, guard=self.guard, **self.flow)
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
            run_load(self.connect, guard=self.guard, **self.flow, dag_run=manual(direction="pg2oracle"))
        error = raised.exception
        self.assertEqual(error.phase, "ROLLBACK")
        self.assertEqual(error.attempt.direction, "pg2oracle")
        self.assertIs(error.__cause__.__context__, self.error)
        self.guard.hold.assert_called_once_with(error.attempt.started_at, "ROLLBACK")
        self.log.execute.assert_called_once_with(
            LOG, ("test", error.attempt.started_at, "unknown", "rollback", "pg2oracle", "State-replace"))
        self.second.commit.assert_called_once_with()
        self.first.commit.assert_not_called()
        self.cursor.close.assert_called_once_with()
        self.first.close.assert_called_once_with()

    def test_guard_before_call(self):
        for result in (True, OSError("metadata"), BaseException()):
            with self.subTest(result=result):
                self.guard.pending.side_effect = [result]
                with self.assertRaises(LoadStopped):
                    run_load(self.connect, guard=self.guard, **self.flow)
        self.connect.assert_not_called()
        self.guard.release.assert_not_called()

    def test_hold_failure_rolls_back(self):
        self.guard.hold.side_effect = OSError("private")
        with self.assertRaisesRegex(RuntimeError, "Сохранение признака") as raised:
            run_load(self.connect, guard=self.guard, **self.flow)
        self.assertNotIn("private", str(raised.exception))
        self.first.commit.assert_not_called()
        self.first.rollback.assert_called_once_with()
        self.guard.release.assert_not_called()
        self.log.execute.assert_called_once_with(
            LOG, ("test", ANY, "error", str(raised.exception), "oracle2pg", "State-replace"))
        self.second.commit.assert_called_once_with()

    def test_hold_and_rollback_unconfirmed(self):
        self.guard.hold.side_effect = OSError("private")
        self.first.rollback.side_effect = OSError("rollback")
        with self.assertRaises(UncertainLoad) as raised:
            run_load(self.connect, guard=self.guard, **self.flow)
        self.first.commit.assert_not_called()
        self.assertIn("Сохранение признака", raised.exception.__cause__.__notes__[0])
        self.guard.release.assert_not_called()
        self.assertEqual(self.log.execute.call_args.args[1][2:4], ("unknown", "rollback"))

    def test_unknown_exact_order(self):
        self.first.commit.side_effect = self.error
        with self.assertRaises(UncertainLoad) as raised:
            run_load(self.connect, guard=self.guard, **self.flow, dag_run=manual(direction="pg2oracle"))
        self.assertIs(raised.exception.__cause__, self.error)
        start = raised.exception.attempt.started_at
        self.assertEqual(self.trace.mock_calls, [
            call.guard.pending(), call.connect(), call.first.set_session(**SESSION), call.first.cursor(),
            call.verify(self.cursor), call.admit(self.cursor),
            call.first.cursor().execute(LOAD, ("test", None, None, "pg2oracle")),
            call.guard.hold(start, "COMMIT"), call.first.commit(),
            call.first.cursor().close(), call.first.close(),
            call.connect(), call.second.set_session(**SESSION), call.second.cursor(),
            call.verify(self.log),
            call.second.cursor().execute(LOG, ("test", start, "unknown", str(self.error),
                                               "pg2oracle", "State-replace")),
            call.second.commit(), call.second.cursor().close(), call.second.close(),
        ])

    def test_close_errors_do_not_change_outcome(self):
        for call_error in (None, self.error):
            with self.subTest(failure=bool(call_error)), self.assertLogs("etl.airflow_dags.ora_pg_etl.core.etl_load", "WARNING"):
                first, second = Mock(), Mock()
                for conn in (first, second):
                    conn.close.side_effect = OSError()
                    conn.cursor.return_value.close.side_effect = OSError()
                first.cursor.return_value.execute.side_effect = call_error
                connect = Mock(side_effect=[first, second])
                if call_error:
                    with self.assertRaises(RuntimeError) as raised:
                        run_load(connect, guard=self.guard, **self.flow)
                    self.assertIs(raised.exception, call_error)
                    second.commit.assert_called_once_with()
                    second.close.assert_called_once_with()
                else:
                    run_load(connect, guard=self.guard, **self.flow)
                    first.commit.assert_called_once_with()
                    connect.assert_called_once_with()
                first.close.assert_called_once_with()


class FailWithoutRetry(Exception):
    pass


class Operator(unittest.TestCase):
    def setUp(self):
        self.check = self.enterContext(patch.object(factory.runtime, "check_load"))
        self.enterContext(patch.object(factory.runtime, "verify_runner"))
        self.enterContext(patch.object(factory.runtime, "lock_runner"))
        self.enterContext(patch.object(factory.runtime, "verify_registered_route"))
        self.guard_cls = self.enterContext(patch.object(factory, "Guard"))
        self.guard = self.guard_cls.return_value
        self.guard.pending.return_value = False
        self.hook = Mock()
        self.connect = self.hook.return_value.get_conn
        self.conn = self.connect.return_value
        modules = {
            "airflow.providers.postgres.hooks.postgres": SimpleNamespace(PostgresHook=self.hook),
            "airflow.exceptions": SimpleNamespace(AirflowFailException=FailWithoutRetry),
        }
        self.enterContext(patch.dict(sys.modules, modules))

    def execute(self, *, kind="manual", number=1, direction="oracle2pg", profile="State-replace"):
        ti = SimpleNamespace(task_id="load", dag_id="crm_load_test", run_id="run", try_number=number)
        table = SimpleNamespace(id="crm__test", direction=direction, profile=profile,
                                load_mode="incremental" if profile in ("State-incremental", "Event-append")
                                else "full", delete_check_mode="none")
        self.check.return_value = SimpleNamespace(
            confirmed={},
            flow=SimpleNamespace(env="DEV", dag_id=ti.dag_id, table=table),
            dag_run=SimpleNamespace(run_type=kind, run_id=ti.run_id, conf={}),
            grant=SimpleNamespace(direction=direction, rule=SimpleNamespace(conn_id="pg_crm_dev")),
        )
        factory._execute_load(project="crm", flow_id=table.id, config_dir="crm/etl/config", ti=ti)

    def test_key_covers_environment_and_full_id(self):
        key = variable_key("dev", "a" * 241)
        self.assertLessEqual(len(key), 250)
        self.assertEqual(variable_key("dev", "a" * 241), key)
        self.assertNotEqual(variable_key("dev", "a" * 240 + "b"), key)
        self.assertNotEqual(variable_key("prod", "a" * 241), key)
        self.assertNotEqual(variable_key("a_b", "c"), variable_key("a", "b_c"))

    def test_no_retry_or_call_after_clear_manual_or_schedule(self):
        self.guard.pending.return_value = True
        for kind in ("scheduled", "manual"):
            for number in (1, 2):
                with self.subTest(kind=kind, number=number), self.assertRaises(FailWithoutRetry):
                    self.execute(kind=kind, number=number)
                self.guard_cls.assert_called_with("DEV", "crm__test", "run", number)
        self.connect.assert_not_called()
        self.guard.release.assert_not_called()

    def test_every_outbound_profile_stops_on_unknown(self):
        for profile in ("State-replace", "State-full", "State-incremental", "Event-append"):
            with self.subTest(profile=profile):
                first, second = Mock(), Mock()
                first.commit.side_effect = ConnectionError("lost response")
                self.connect.side_effect = [first, second]
                self.guard.pending.side_effect = [False, True]
                with self.assertRaisesRegex(FailWithoutRetry, "COMMIT"):
                    self.execute(direction="pg2oracle", profile=profile)
                second.cursor.return_value.execute.assert_called_once_with(
                    LOG, ("crm__test", ANY, "unknown", "lost response", "pg2oracle", profile))
                with self.assertRaisesRegex(FailWithoutRetry, "предыдущей попытки"):
                    self.execute(direction="pg2oracle", profile=profile)
                self.guard.release.assert_not_called()

    def test_release_failure_after_success(self):
        self.guard.release.side_effect = BaseException("timeout")
        with self.assertRaisesRegex(FailWithoutRetry, "COMMIT подтверждён"):
            self.execute()
        self.connect.assert_called_once_with()
        self.conn.commit.assert_called_once_with()
        self.conn.rollback.assert_not_called()
        self.conn.close.assert_called_once_with()

    def test_unknown_log_failure_never_retries(self):
        for step in ("connect", "execute", "commit"):
            with self.subTest(step=step):
                cause = OSError("commit")
                self.conn.commit.side_effect = cause
                second, error = Mock(), BaseException("private")
                self.connect.side_effect = [self.conn, error if step == "connect" else second]
                if step == "execute":
                    second.cursor.return_value.execute.side_effect = error
                if step == "commit":
                    second.commit.side_effect = error
                with self.assertRaises(FailWithoutRetry) as raised:
                    self.execute()
                self.assertNotIn(str(cause), str(raised.exception))
                self.assertIn("unknown в etl.run_log не подтверждена", cause.__notes__[0])
                self.assertNotIn("private", cause.__notes__[0])
                self.guard.release.assert_not_called()
                if step != "connect":
                    second.close.assert_called_once_with()

    def test_commit_error_disables_retry_and_logs_unknown(self):
        for cause in (OSError("commit"), BaseException("timeout")):
            with self.subTest(cause=cause):
                self.hook.reset_mock()
                self.conn.commit.side_effect = cause
                second = Mock()
                self.connect.side_effect = [self.conn, second]
                with self.assertRaises(FailWithoutRetry) as raised:
                    self.execute()
                self.assertEqual(self.hook.call_args_list, [call(postgres_conn_id="pg_crm_dev")] * 2)
                self.assertEqual(self.connect.call_count, 2)
                second.commit.assert_called_once_with()
                self.guard.release.assert_not_called()
                self.conn.commit.assert_called_once_with()
                self.conn.rollback.assert_not_called()
                self.conn.cursor.return_value.close.assert_called_once_with()
                self.conn.close.assert_called_once_with()
                self.assertIsNone(raised.exception.__cause__)
                self.assertTrue(raised.exception.__suppress_context__)
                self.assertIn("COMMIT", str(raised.exception))
                second.cursor.return_value.execute.assert_called_once_with(
                    LOG, ("crm__test", ANY, "unknown", str(cause), "oracle2pg", "State-replace"))

    def test_interrupted_close_does_not_enable_retry(self):
        for phase in ("success", "COMMIT", "ROLLBACK"):
            with self.subTest(phase=phase), self.assertLogs("etl.airflow_dags.ora_pg_etl.core.etl_load", "WARNING"):
                self.hook.reset_mock()
                conn = self.connect.return_value = Mock()
                self.connect.side_effect = [conn, Mock()]
                cursor = conn.cursor.return_value
                cursor.close.side_effect = BaseException("timeout")
                conn.close.side_effect = BaseException("timeout")
                if phase == "success":
                    self.execute()
                    conn.commit.assert_called_once_with()
                else:
                    if phase == "COMMIT":
                        conn.commit.side_effect = OSError()
                    else:
                        cursor.execute.side_effect = RuntimeError()
                        conn.rollback.side_effect = OSError()
                    with self.assertRaises(FailWithoutRetry) as raised:
                        self.execute()
                    self.assertIn(phase, str(raised.exception))
                cursor.close.assert_called_once_with()
                conn.close.assert_called_once_with()
                self.assertEqual(self.connect.call_count, 1 if phase == "success" else 2)
