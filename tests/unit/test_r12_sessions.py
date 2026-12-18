"""Р12.6. Реальные пути регистрации и сверки на имитациях ответов PostgreSQL."""

from contextlib import redirect_stdout
from dataclasses import replace
from importlib import import_module
from io import StringIO
from pathlib import Path
import sqlite3
import unittest
from unittest.mock import MagicMock, Mock, call, patch

from psycopg2 import sql

from etl.airflow_dags.ora_pg_etl.core import admin, reconcile, runtime, sync
from etl.airflow_dags.ora_pg_etl.core.scripts import apply_config, config_db, project_db


DAGS = Path(__file__).resolve().parents[2] / "etl/airflow_dags"
KEY = "billing__payments"
LOGIN = "airflow_fdw"
SINGLE = ("single", LOGIN, LOGIN, LOGIN, True)
OWNER = 'Р12 "Владелец"'
RUNNER = "Р12 Исполнитель"
SPLIT = ("split", OWNER, RUNNER, OWNER, True)
POLICY = runtime.config.read_policy(DAGS)


def _analytics(env):
    return next(rule for rule in POLICY if rule.env == env and rule.postgres == "analytics")


def _session(rule, login, *rows):
    connection = MagicMock()
    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.fetchone.side_effect = [(*rule.identity, login, login), *rows]
    return connection, cursor


def _single(*extra, allowed=True):
    conn, cur = _session(_analytics("STAGE"), LOGIN, (LOGIN, True), (allowed,), *extra)
    cur.fetchall.side_effect = [[SINGLE], [(True,)]]
    return conn, cur


class Registration(unittest.TestCase):
    def test_split_login_and_group_owner(self):
        rule = _analytics("DEV")
        for owner in (OWNER, "r10_analytics_admin"):
            with self.subTest(owner=owner):
                first, runner = _session(rule, "r10_analytics")
                second, cursor = _session(rule, "r10_analytics_admin", (owner, True), (True,))
                cursor.fetchall.side_effect = [[("split", owner, RUNNER, owner, True)], [(True,)]]
                connect = Mock(side_effect=[first, second])
                with config_db.transaction(connect=connect, rule=rule) as active:
                    self.assertIs(active, cursor)
                    first.close.assert_called_once_with()
                self.assertEqual(connect.call_args_list, [call(rule.conn_id), call(rule.admin_conn_id)])
                self.assertEqual(runner.execute.call_args_list, [
                    call("SET LOCAL search_path = pg_catalog, pg_temp"), call(runtime.access.SESSION_SQL)])
                first.rollback.assert_called_once_with()
                first.commit.assert_not_called()
                calls = cursor.execute.call_args_list
                self.assertEqual(calls[1], call(runtime.access.SESSION_SQL))
                self.assertIn("pg_has_role(session_user", calls[2].args[0])
                self.assertEqual(calls[3], call(sql.SQL("SET LOCAL ROLE {}").format(sql.Identifier(owner))))
                self.assertIn("FROM etl.core_version", calls[4].args[0])
                self.assertEqual(calls[5].args[1], ("r10_analytics", RUNNER, "split"))
                second.commit.assert_called_once_with()
                second.close.assert_called_once_with()

    def test_substituted_connections_stop_before_owner(self):
        for which in ("single", "runner", "admin"):
            rule = _analytics("STAGE" if which == "single" else "DEV")
            wrong, cur = _session(rule, "private")
            first, _ = _session(rule, "r10_analytics")
            connect = Mock(side_effect=[first, wrong] if which == "admin" else [wrong])
            with self.subTest(which=which), self.assertRaises(config_db.DatabaseError) as exc:
                with config_db.transaction(connect=connect, rule=rule):
                    self.fail("Открыта регистрация с подменой подключения")
            self.assertNotIn("private", str(exc.exception))
            self.assertEqual(connect.call_count, 2 if which == "admin" else 1)
            self.assertEqual(cur.execute.call_count, 2)
            cur.execute.assert_called_with(runtime.access.SESSION_SQL)
            wrong.commit.assert_not_called()
            wrong.close.assert_called_once_with()

    def test_single_never_assumes_another_role(self):
        rule = _analytics("STAGE")
        for owner in (None, ("other", True), ("other", False)):
            conn, cur = _session(rule, LOGIN, owner)
            connect = Mock(return_value=conn)
            with self.subTest(owner=owner), self.assertRaises(config_db.RolledBack):
                with config_db.transaction(connect=connect, rule=rule, readonly=False):
                    self.fail("Не проверено владение объектами")
            connect.assert_called_once_with(rule.conn_id)
            self.assertEqual(cur.execute.call_count, 3)
            self.assertNotIn("SET LOCAL ROLE", str(cur.execute.call_args_list))
            cur.fetchall.assert_not_called()
            conn.rollback.assert_called_once_with()
            conn.close.assert_called_once_with()

    def test_split_set_and_runner_permissions_required(self):
        rule = _analytics("DEV")
        for can_set, rights in ((False, True), (True, False), (True, None)):
            first, _ = _session(rule, "r10_analytics")
            second, cur = _session(rule, "r10_analytics_admin", (OWNER, can_set), (rights,))
            cur.fetchall.side_effect = [[SPLIT], [(True,)]]
            with self.subTest(can_set=can_set, rights=rights), self.assertRaises(config_db.DatabaseError):
                with config_db.transaction(connect=Mock(side_effect=[first, second]), rule=rule):
                    self.fail("Пропущено отсутствие перехода или нарушение прав исполнителя")
            if not can_set:
                self.assertNotIn("SET LOCAL ROLE", str(cur.execute.call_args_list))
                cur.fetchall.assert_not_called()
            else:
                self.assertEqual(cur.execute.call_args.args[1], ("r10_analytics", RUNNER, "split"))
            second.rollback.assert_called_once_with()
            second.commit.assert_not_called()

    def test_single_owner_without_execution_rights_stops_before_apply(self):
        conn, cur = _single(allowed=False)
        with self.assertRaisesRegex(config_db.RolledBack, "права роли исполнителя"):
            with config_db.transaction(connect=Mock(return_value=conn), rule=_analytics("STAGE"), readonly=False):
                self.fail("Не проверены права владельца на вызовы ядра")
        self.assertEqual(cur.execute.call_args.args[1], (LOGIN, LOGIN, "single"))
        self.assertNotIn("SET LOCAL ROLE", str(cur.execute.call_args_list))
        conn.rollback.assert_called_once_with()
        conn.commit.assert_not_called()

    def test_inconsistent_version_blocks_before_registration(self):
        for mode, valid in (("single", SINGLE), ("split", SPLIT)):
            wrong_mode = "split" if mode == "single" else "single"
            wrong_runner = "other" if mode == "single" else OWNER
            for rows in ([], [valid, valid], [(wrong_mode, *valid[1:])], [(mode, "other", *valid[2:])],
                         [(*valid[:2], wrong_runner, *valid[3:])], [(*valid[:3], "other", True)],
                         [(*valid[:4], False)]):
                if mode == "single":
                    rule = _analytics("STAGE")
                    conn, cur = _single()
                    connect = Mock(return_value=conn)
                else:
                    rule = _analytics("DEV")
                    runner, _ = _session(rule, "r10_analytics")
                    conn, cur = _session(rule, "r10_analytics_admin", (OWNER, True))
                    connect = Mock(side_effect=[runner, conn])
                cur.fetchall.side_effect = [rows]
                with self.subTest(mode=mode, rows=rows), self.assertRaises(config_db.RolledBack):
                    with config_db.transaction(connect=connect, rule=rule, readonly=False):
                        self.fail("Получен допуск при ошибке версии")
                self.assertIn("FROM etl.core_version", cur.execute.call_args.args[0])
                conn.rollback.assert_called_once_with()
                conn.commit.assert_not_called()


class ExecutionRights(unittest.TestCase):
    """Выполняем запрос с рекурсией на имитации каталога и функций прав."""

    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.executescript("""
            CREATE TABLE pg_roles(oid, rolname, rolsuper);
            INSERT INTO pg_roles VALUES (1,'owner',0), (2,'runner',0), (3,'login',0),
                                        (4,'delegated',0), (5,'pg_read_all_data',0);
            CREATE TABLE pg_auth_members(member, roleid, set_option, admin_option);
            CREATE TABLE pg_namespace(oid, nspname, nspowner);
            INSERT INTO pg_namespace VALUES (10,'etl',1);
            CREATE TABLE pg_type(oid, typnamespace);
            CREATE TABLE pg_class(oid, relnamespace, relkind);
            CREATE TABLE pg_proc(oid, pronamespace);
        """)
        self.inherited = {(3, 2)}
        self.revoked = None
        self.db.create_function("pg_has_role", 3, lambda role, other, right:
                                right == "USAGE" and (role == other or (role, other) in self.inherited))
        self.db.create_function("has_schema_privilege", 3, lambda role, schema, right:
                                right == "USAGE" and (role, schema) != self.revoked)
        self.db.create_function("has_function_privilege", 3, lambda role, proc, right:
                                right == "EXECUTE" and (role, proc) != self.revoked)
        for obj in ("type", "sequence", "table", "any_column"):
            self.db.create_function(f"has_{obj}_privilege", 3, lambda *_: False)

    def check(self, mode="split"):
        cursor = Mock()

        def execute(query, args):
            # SQLite выполняет сам обход. Адаптируем синтаксис PostgreSQL,
            # оставляем условия и входные параметры проверяемого запроса.
            query = query.replace("::regprocedure", "").replace("::text", "")
            query = query.replace("%s", "?").replace("SELECT FROM", "SELECT 1 FROM")
            cursor.fetchone.return_value = self.db.execute(query, args).fetchone()

        cursor.execute.side_effect = execute
        login, runner = ("login", "runner") if mode == "split" else ("owner", "owner")
        config_db._check_runner(cursor, login, runner, mode)

    def test_schema_and_each_routine_required_in_both_modes(self):
        self.check("single")
        self.check("split")
        for mode, role in (("single", 1), ("split", 2), ("split", 3)):
            for obj in (10, "etl.load(text,text,text,text)", "etl.retention(text)",
                        "etl.retention_batch(text,timestamptz,text)",
                        "etl.log_load_error(text,timestamptz,text,text,text,text)"):
                self.revoked = (role, obj)
                with self.subTest(revoked=self.revoked), self.assertRaises(config_db.DatabaseError):
                    self.check(mode)

    def test_admin_then_set_and_inherited_admin_rejected(self):
        for actor in (2, 3):
            for target in (1, 5):
                for inherited in (False, True):
                    with self.subTest(actor=actor, target=target, inherited=inherited):
                        self.db.execute("DELETE FROM pg_auth_members")
                        self.inherited = {(3, 2)}
                        if inherited:
                            self.inherited.add((actor, 4))
                        self.db.executemany("INSERT INTO pg_auth_members VALUES (?,?,?,?)", [
                            (actor, 4, False, not inherited), (4, target, not inherited, inherited)])
                        with self.assertRaises(config_db.DatabaseError):
                            self.check()

    def test_inheriting_set_alone_does_not_allow_set(self):
        self.inherited.add((3, 4))
        self.db.executemany("INSERT INTO pg_auth_members VALUES (?,?,?,?)", [
            (3, 4, False, False), (4, 1, True, False)])
        self.check()
        self.inherited.remove((3, 2))
        with self.assertRaises(config_db.DatabaseError):
            self.check()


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
        return sync._process(self.snapshot, [self.flow], {KEY: old}, project_db, self.connect, operation)

    def test_sync_and_check_single_connection(self):
        first, writer = _single()
        second, reader = _single()
        self.connect.side_effect = [first, second]
        # Оставляем настоящий путь открытия транзакций в apply и check.
        check = import_module(project_db.__package__ + ".check_db")
        with (patch.object(check, "check_objects", return_value=({}, {})),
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
        old = replace(runtime.candidate(self.flow, self.snapshot.policy), phase="ready", registration="1" * 64)
        self.assertEqual(self.process(old).status, "busy")
        (before, after), = self.transitions
        self.assertEqual(before, old)
        self.assertEqual(after.phase, "pending")
        self.assertEqual(after.database, old.database)
        self.assertNotEqual(after.generation, old.generation)
        self.connect.assert_not_called()
        self.plan.assert_not_called()

    def test_manual_apply_can_repair_confirmed_drift_after_unknown(self):
        old = replace(runtime.candidate(self.flow, self.snapshot.policy), phase="unknown")
        responses = [
            (project_db.GroupResult("analytics", "failed", (), (KEY,)),),
            (project_db.GroupResult("analytics", "committed", ()),),
            (project_db.GroupResult("analytics", "ok", ()),),
        ]
        with patch.object(project_db, "run_groups", side_effect=responses) as actions:
            self.assertTrue(self.process(old, "apply").ok)
        self.assertEqual([c.args[0] for c in actions.call_args_list], ["check", "apply", "check"])
        new = self.transitions[-1][1]
        self.assertEqual(new.phase, "ready")
        self.assertNotEqual(old.generation, new.generation)

    def test_failed_uncertain_check_blocks_only_drifted_ready_before_apply(self):
        flows = [f for f in self.snapshot.flows if f.project == "crm"]
        drifted, uncertain, healthy = (runtime.candidate(f, self.snapshot.policy) for f in flows)
        drifted = replace(drifted, phase="ready")
        healthy = replace(healthy, phase="ready")
        mismatch = project_db.GroupResult("dwh", "failed", (), (drifted.flow_id,))
        failure = project_db.GroupResult("dwh", "failed", ())
        for phase in ("unknown", "applying"):
            held = replace(uncertain, phase=phase)
            known = {r.flow_id: r for r in (drifted, held, healthy)}
            for response in ((failure,), OSError()):
                with (self.subTest(phase=phase, response=response),
                      patch.object(project_db, "run_groups", side_effect=[(mismatch,), response]) as actions,
                      patch.object(runtime, "transition") as transition):
                    if isinstance(response, Exception):
                        with self.assertRaises(OSError):
                            sync._process(self.snapshot, flows, known, project_db, self.connect, "apply")
                    else:
                        result = sync._process(self.snapshot, flows, known, project_db, self.connect, "apply")
                        self.assertEqual(result, failure)
                    self.assertEqual([(c.args[0], c.kwargs["ids"]) for c in actions.call_args_list], [
                        ("check", {drifted.flow_id, healthy.flow_id}), ("check", {held.flow_id})])
                    transition.assert_called_once_with([(drifted, replace(drifted, phase="blocked"))])

    def test_wrong_mode_revokes_only_existing_approval(self):
        old = replace(runtime.candidate(self.flow, self.snapshot.policy), phase="ready")
        wrong, cur = _single()
        cur.fetchall.side_effect = [[SPLIT]]
        self.connect.side_effect = [wrong]
        self.assertEqual(self.process(old, "check").status, "failed")
        self.assertEqual(self.transitions, [(old, replace(old, phase="blocked"))])
        self.plan.assert_not_called()

    def test_single_admin_reads_held_attempt_in_read_only_session(self):
        record = replace(runtime.candidate(self.flow, self.snapshot.policy), phase="blocked")
        conn, cursor = _single(("on",), (None, []))
        conf = dict(operation="reconcile_status", project="billing", flow_id=KEY)
        names = {"admin": self.snapshot.binding.task_display_name("admin")}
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
