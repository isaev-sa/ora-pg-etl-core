"""Р12.6. Реальные пути регистрации и сверки на имитациях ответов PostgreSQL."""

from route_fixture import demo_route

from contextlib import redirect_stdout
from dataclasses import replace
from importlib import import_module
from io import StringIO
from pathlib import Path
import unittest
from unittest.mock import MagicMock, Mock, call, patch

from etl.airflow_dags.ora_pg_etl.core import admin, reconcile, runtime, sync
from etl.airflow_dags.ora_pg_etl.core.scripts import apply_config, config_db, project_db


DAGS = Path(__file__).resolve().parents[2] / "etl/airflow_dags"
KEY = "billing__payments"
LOGIN = "airflow_fdw"
VERSION = (LOGIN, True)
POLICY = runtime.config.read_policy(DAGS)


def _analytics(env):
    return next(rule for rule in POLICY if rule.env == env and rule.postgres == "analytics")


def _session(rule, login, *rows):
    connection = MagicMock()
    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.fetchone.side_effect = [(*rule.identity, login, login), *rows]
    return connection, cursor


def _single(*extra, allowed=True):
    conn, cur = _session(_analytics("STAGE"), LOGIN, (allowed, None), *extra)
    cur.fetchall.side_effect = [[VERSION], [(True,)]]
    return conn, cur


class Registration(unittest.TestCase):
    def test_substituted_connections_stop_before_owner(self):
        rule = _analytics("STAGE")
        facts = (*rule.identity, LOGIN, LOGIN)
        for i in range(4):
            wrong, cur = _single()
            cur.fetchone.side_effect = [(*facts[:i], "private", *facts[i+1:])]
            connect = Mock(return_value=wrong)
            with self.subTest(column=i), self.assertRaises(config_db.DatabaseError) as exc:
                with config_db.transaction(connect=connect, rule=rule):
                    self.fail("Открыта регистрация с подменой сеанса")
            self.assertNotIn("private", str(exc.exception))
            connect.assert_called_once_with(rule.conn_id)
            self.assertEqual(cur.execute.call_count, 2)
            cur.execute.assert_called_with(runtime.access.SESSION_SQL)
            wrong.rollback.assert_called_once_with()
            wrong.commit.assert_not_called()
            wrong.close.assert_called_once_with()

    def test_missing_owner_or_rights_stops_before_apply(self):
        for result in (None, (False, None)):
            conn, cur = _session(_analytics("STAGE"), LOGIN, result)
            connect = Mock(return_value=conn)
            with self.subTest(result=result), self.assertRaisesRegex(config_db.RolledBack, "права"):
                with config_db.transaction(connect=connect, rule=_analytics("STAGE"), readonly=False):
                    self.fail("Пропущена проверка владельца и прав")
            self.assertEqual(cur.execute.call_count, 3)
            cur.execute.assert_called_with(runtime.access.OWNER_SQL)
            cur.fetchall.assert_not_called()
            conn.rollback.assert_called_once_with()
            conn.commit.assert_not_called()

    def test_inconsistent_version_blocks_before_registration(self):
        for rows in ([], [VERSION, VERSION], [("other", True)], [(LOGIN, False)],
                     [("split", LOGIN, "runner", LOGIN, True)], [("single", LOGIN, LOGIN, LOGIN, True)]):
            conn, cur = _single()
            cur.fetchall.side_effect = [rows]
            with self.subTest(rows=rows), self.assertRaises(config_db.RolledBack):
                with config_db.transaction(connect=Mock(return_value=conn), rule=_analytics("STAGE"), readonly=False):
                    self.fail("Получен допуск при ошибке версии")
            cur.execute.assert_called_with(runtime.access.VERSION_SQL)
            conn.rollback.assert_called_once_with()
            conn.commit.assert_not_called()


class Operations(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.object(runtime, "_environment", return_value="STAGE"))
        self.snapshot = runtime.parse_projects(DAGS)
        self.flow = next(f for f in self.snapshot.flows if f.table.id == KEY)
        self.connect = Mock()
        self.transitions = []
        self.enterContext(patch.object(runtime, "transition", side_effect=self.transitions.extend))
        self.enterContext(patch.object(sync, "_running", return_value=False))
        self.marker = self.enterContext(patch.object(sync, "marker", return_value=None))
        self.enterContext(patch.object(apply_config, "_lock"))
        self.plan = self.enterContext(patch.object(apply_config, "_plan", return_value=({}, [], [])))

    def process(self, old=None, operation="sync"):
        return sync._process(self.snapshot, self.flow, old, project_db, self.connect, operation)

    def test_sync_and_check_single_connection(self):
        first, writer = _single()
        second, reader = _single()
        self.connect.side_effect = [first, second]
        # Оставляем настоящий путь открытия транзакций в apply и check.
        check = import_module(project_db.__package__ + ".check_db")
        project = check.Project(dict(source=10, target=20, registered_route=demo_route(self.flow)), [])
        with (patch.object(check, "check_objects", return_value=({KEY: project}, {})),
              patch.object(check, "binding_issue", return_value=None), patch.object(check, "_source"),
              patch.object(check, "explain_source", return_value=("", [], "")), patch.object(check, "verify_pushdown"),
              patch.object(check, "registered", return_value={}), patch.object(check, "_compare")):
            self.assertEqual(self.process().status, "committed")
        self.assertEqual([r.phase for _, r in self.transitions], ["pending", "applying", "verify", "ready"])
        self.assertEqual(self.connect.call_args_list, [call("pg_analytics_stage")] * 2)
        for conn, cursor, readonly in ((first, writer, False), (second, reader, True)):
            conn.set_session.assert_called_once_with(isolation_level="READ COMMITTED", readonly=readonly,
                                                     autocommit=False)
            self.assertNotIn("SET LOCAL ROLE", str(cursor.execute.call_args_list))
            cursor.execute.assert_any_call(runtime.access.SESSION_SQL)
            conn.commit.assert_called_once_with()
            conn.close.assert_called_once_with()
        old = self.transitions[-1][1]
        self.transitions.clear()
        self.assertEqual(self.process(old).status, "ok")
        self.assertFalse(self.transitions)
        self.assertEqual(self.connect.call_count, 2)

    def test_unknown_sync_and_failed_manual_check_keep_generation_blocked(self):
        first, _ = _single()
        first.commit.side_effect = OSError("private")
        self.connect.side_effect = [first]
        self.assertEqual(self.process().status, "unknown")
        old = self.transitions[-1][1]
        self.assertEqual(old.phase, "unknown")
        self.plan.assert_called_once()
        for operation in ("sync", "check", "apply"):
            wrong, _ = _session(_analytics("STAGE"), "r10_analytics")
            self.connect.side_effect = [wrong]
            self.transitions.clear()
            result = self.process(old, operation)
            self.assertFalse(result.ok)
            self.assertEqual(self.transitions, [(old, old)] if operation == "sync" else [])
            wrong.commit.assert_not_called()
            wrong.close.assert_called_once_with()
            self.plan.assert_called_once()

    def test_pending_attempt_prevents_registration_of_changed_configuration(self):
        self.marker.return_value = {"attempt_id": "a" * 32}
        old = replace(runtime.candidate(self.flow, self.snapshot.policy, demo_route(self.flow)), phase="ready", registration="1" * 64)
        self.assertEqual(self.process(old).status, "busy")
        (before, after), = self.transitions
        self.assertEqual(before, old)
        self.assertEqual(after.phase, "pending")
        self.assertEqual(after.database, old.database)
        self.assertNotEqual(after.generation, old.generation)
        self.connect.assert_not_called()
        self.plan.assert_not_called()

    def test_manual_apply_can_repair_confirmed_drift_after_unknown(self):
        old = replace(runtime.candidate(self.flow, self.snapshot.policy, demo_route(self.flow)), phase="unknown")
        responses = [
            (project_db.GroupResult("analytics", "failed", (), (KEY,)),),
            (project_db.GroupResult("analytics", "committed", ()),),
            (project_db.GroupResult("analytics", "ok", (), confirmed={KEY: demo_route(self.flow)}),),
        ]
        with patch.object(project_db, "run_groups", side_effect=responses) as actions:
            self.assertTrue(self.process(old, "apply").ok)
        self.assertEqual([c.args[0] for c in actions.call_args_list], ["check", "apply", "check"])
        new = self.transitions[-1][1]
        self.assertEqual(new.phase, "ready")
        self.assertNotEqual(old.generation, new.generation)

    def test_failed_uncertain_check_keeps_original_generation(self):
        flow = next(f for f in self.snapshot.flows if f.table.id == "crm__export_results")
        uncertain = runtime.candidate(flow, self.snapshot.policy, demo_route(flow))
        failure = project_db.GroupResult("dwh", "failed", ())
        for phase in ("unknown", "applying"):
            held = replace(uncertain, phase=phase)
            for response in ((failure,), OSError()):
                with (self.subTest(phase=phase, response=response),
                      patch.object(project_db, "run_groups", side_effect=[response]) as actions,
                      patch.object(runtime, "transition") as transition):
                    if isinstance(response, Exception):
                        with self.assertRaises(OSError):
                            sync._process(self.snapshot, flow, held, project_db, self.connect, "apply")
                    else:
                        result = sync._process(self.snapshot, flow, held, project_db, self.connect, "apply")
                        self.assertEqual(result, failure)
                    self.assertEqual([(c.args[0], c.kwargs["ids"]) for c in actions.call_args_list], [
                        ("check", {held.flow_id})])
                    transition.assert_not_called()

    def test_wrong_mode_revokes_only_existing_approval(self):
        old = replace(runtime.candidate(self.flow, self.snapshot.policy, demo_route(self.flow)), phase="ready")
        wrong, cur = _single()
        cur.fetchall.side_effect = [[("split", LOGIN, "runner", LOGIN, True)]]
        self.connect.side_effect = [wrong]
        self.assertEqual(self.process(old, "check").status, "failed")
        self.assertEqual(self.transitions, [(old, replace(old, phase="blocked"))])
        self.plan.assert_not_called()

    def test_single_admin_reads_held_attempt_in_read_only_session(self):
        record = replace(runtime.candidate(self.flow, self.snapshot.policy, demo_route(self.flow)), phase="blocked")
        conn, cursor = _single(("on",), (None, []))
        conf = dict(operation="reconcile_status", project="billing", flow_id=KEY)
        with patch.object(runtime, "records", return_value={KEY: record}):
            names = self.snapshot.binding.labels("admin")
        marker = dict(env="STAGE", flow_id=KEY, attempt_id="a" * 32, run_id="test", try_number=1,
                      started_at="2026-01-01T01:00:00+00:00", reason="COMMIT не подтверждён")
        with (patch.object(runtime, "_metadata", return_value=(runtime.Run("run", "manual", conf), names)),
              patch.object(runtime, "records", return_value={KEY: record}),
              patch.object(admin, "_connect", return_value=conn) as connect,
              patch.object(reconcile, "marker", return_value=marker) as held,
              redirect_stdout(StringIO()) as log):
            admin._run(DAGS, "run")
        connect.assert_called_once_with("pg_analytics_stage")
        held.assert_called_once_with("STAGE", KEY)
        self.assertIn('"status": "pending"', log.getvalue())
        conn.set_session.assert_called_once_with(isolation_level="READ COMMITTED", readonly=True, autocommit=False)
        self.assertNotIn("SET LOCAL ROLE", str(cursor.execute.call_args_list))
        self.assertIn("FROM etl.run_log", cursor.execute.call_args.args[0])
        conn.close.assert_called_once_with()
