"""Структурированные отказы регистрации и граница вывода служебных DAG."""

from route_fixture import demo_route

from contextlib import nullcontext, redirect_stderr, redirect_stdout
from dataclasses import replace
from io import StringIO
import json
import logging
import sys
import warnings
from pathlib import Path
from types import SimpleNamespace
import traceback
import unittest
from unittest.mock import MagicMock, Mock, patch

import psycopg2
from psycopg2 import sql

from etl.airflow_dags.ora_pg_etl.core import admin, runtime, sync
from etl.airflow_dags.ora_pg_etl.core.scripts import apply_config, check_db, config_db, generate_ddl, project_db
from etl.airflow_dags.ora_pg_etl.core.scripts.access_policy import PolicyError
from etl.airflow_dags.ora_pg_etl.core.scripts.config import TableConfig
from etl.airflow_dags.ora_pg_etl.core.scripts.diagnostics import Issue, message, sql_issue


ROOT = Path(__file__).resolve().parents[2] / "etl/airflow_dags"
MARKER = "SD_PRIVATE_MARKER"
KEY = "crm__clients"


class DriverFailure(psycopg2.Error):
    def __init__(self, code=None, constraint=MARKER, context=MARKER):
        super().__init__(MARKER)
        self.pgcode_value = code
        self.diagnostics = SimpleNamespace(constraint_name=constraint, context=context, message_detail=MARKER,
                                           message_hint=MARKER, statement_position=MARKER, internal_query=MARKER)

    @property
    def pgcode(self):
        return self.pgcode_value

    @property
    def diag(self):
        return self.diagnostics


class Causes(unittest.TestCase):
    def test_rejected_view_stops_before_parse_and_preserves_sql_diagnostics(self):
        table = TableConfig("crm__export", "crm.export", "oracle_crm.results", "State-full",
                            "full", "upsert", "none", "pg2oracle", key_cols=("id",))
        grant = SimpleNamespace(rule=SimpleNamespace(project="crm"))
        identifier = sql.Identifier("crm", "export")
        for kind in ("v", "m"):
            for failure, expected in (
                (DriverFailure("P0001", "etl_source_kind"), Issue("source", "source_kind", "source", "P0001")),
                (DriverFailure("42501"), Issue("relations", "db_error", None, "42501")),
                (None, Issue("source", "object_changed", "source")),
            ):
                with self.subTest(kind=kind, issue=expected):
                    def execute(query, params):
                        # При прежнем порядке проверок VIEW без ONLY скрывал запрет по типу.
                        if "etl.validate_local_view" in query:
                            raise DriverFailure("P0001", "etl_view_select")
                        self.assertIn("etl.validate_pg2oracle", query)
                        self.assertIn("WHERE c.source = to_regclass(%s)", " ".join(query.split()))
                        self.assertEqual((params[0].adapted["source"], params[1]), (42, table.source))
                        if failure:
                            raise failure

                    cur = MagicMock()
                    cur.execute.side_effect = execute
                    # При подмене OID между поиском и валидацией нет строки и SQLSTATE.
                    cur.fetchone.return_value = None
                    with (patch.object(config_db, "_lookup", return_value=(42, identifier, kind, True)),
                          self.assertRaises(config_db.DatabaseError) as caught):
                        config_db._project(cur, table, [table.id], grant)
                    self.assertEqual(caught.exception.issue, expected)
                    cur.execute.assert_called_once()

    def test_same_state_has_distinct_stage_parameter_and_action(self):
        for origin, tag, stage, field, action in (
            ("relations", "view_schema", "source", "source", "filter_schemas"),
            ("relations", "view_binding", "source", "source", "повторите регистрацию"),
            ("relations", "view_select", "source", "source", "SELECT"),
            ("relations", "view_unpopulated", "source", "source", "REFRESH"),
            ("relations", "source_rls", "source", "source", "RLS источника"),
            ("load_cols", "source_rls", "source", "source", "RLS источника"),
            ("relations", "object_changed", "source", "source", "DDL"),
            ("relations", "oracle_key", "target", "target", "key"),
            ("load_cols", "key_unique", "key_cols", "key_cols", "PK или UNIQUE"),
            ("load_cols", "delete_privilege", "target", "target", "DELETE"),
            ("load_cols", "delete_interval", "delete_check", "delete_check_interval", "положительный"),
            ("load_cols", "delete_plan", "delete_check", "key_cols", "Oracle query"),
            ("load_cols", "watermark_col", "watermark_col", "watermark_col", "timestamp without time zone"),
            ("retention", "retention_calendar", "retention", "retention_interval", "месяцев"),
            ("binding", "oracle_binding", "target", "target", "маршрут"),
        ):
            with self.subTest(tag=tag):
                issue = sql_issue(DriverFailure("P0001", "etl_" + tag), origin,
                                  "target" if origin == "binding" else None)
                self.assertEqual(issue, Issue(stage, tag, field, "P0001"))
                line = message("apply", issue, KEY)
                self.assertIn(action, line)
                self.assertIn("SQLSTATE P0001", line)
                self.assertNotIn(MARKER, line)

    def test_obsolete_bulk_error_uses_remote_diagnostic(self):
        failure = DriverFailure("HV00L")
        failure.diag.message_detail = f"ORA-20903: {MARKER}"
        issue = sql_issue(failure, "oracle_bulk_delete", "target")
        self.assertEqual(issue, Issue("oracle_bulk_delete", "bulk_remote", "target", "HV00L"))
        self.assertNotIn(MARKER, message("apply", issue, KEY))

    def test_only_nested_execute_marks_plan_failure(self):
        for signature in ("etl.check_oracle_key_plan(text,integer)", '"etl"."check_oracle_key_plan"(text,integer)'):
            for name in ("etl_key_unique", "etl_delete_plan"):
                context = f"{MARKER}\nPL/pgSQL function {signature} line 6 at EXECUTE\n{MARKER}"
                failure = DriverFailure("P0001", name, context)
                self.assertEqual(sql_issue(failure, "load_cols"),
                                 Issue("delete_check", "delete_explain", "key_cols", "P0001"))
                own = DriverFailure("P0001", "etl_delete_plan", context.replace("EXECUTE", "RAISE"))
                self.assertEqual(sql_issue(own, "load_cols").reason, "delete_plan")

    def test_unknown_issue_and_fake_metadata_never_supply_message_text(self):
        for failure, stage, field in (
            (DriverFailure(), "source", None),
            (DriverFailure(MARKER), "target", None),
            (DriverFailure("P0001", "etl_key_unique"), "registration", "target"),
            (DriverFailure("P0001", "etl_key_unique"), "load_cols", "load_cols"),
            (DriverFailure("P0001", "etl_" + MARKER), "relations", "source"),
            (DriverFailure("23505", "etl_key_unique"), "load_cols", None),
        ):
            issue = sql_issue(failure, stage, field)
            line = message("preview", issue, KEY)
            self.assertTrue(line.startswith(f"{KEY} — preview / {stage} — "))
            self.assertIn("причина не установлена", line)
            self.assertNotIn(MARKER, line)
            self.assertEqual("SQLSTATE" in line, failure.pgcode in ("23505", "P0001"))
        for issue in (Issue(MARKER, MARKER, MARKER, MARKER), Issue("registration", "registration_mismatch", MARKER)):
            self.assertNotIn(MARKER, message("check", issue))

    def test_object_and_state_errors_do_not_overwrite_each_other(self):
        row = dict(source=1, target=2, direction="oracle2pg", profile="State-full", watermark_col=None,
                   key_cols=["id"])
        cursor = MagicMock()
        cursor.fetchall.return_value = [(KEY,)]
        cursor.fetchone.return_value = None
        grant = SimpleNamespace(rule=SimpleNamespace(current_fdw=False), direction="oracle2pg", flow_id=KEY)
        project = config_db.Project(row, ["id"])
        group = Issue("retention", "retention_shared")
        with (patch.object(apply_config, "check_objects", return_value=({KEY: project}, {KEY: group})),
              patch.object(apply_config, "registered", return_value={KEY: dict(row, source=3, key_cols=[MARKER])}),
              self.assertRaises(config_db.DatabaseError) as caught):
            apply_config._plan(cursor, [], {KEY: grant}, dry_run=False)
        self.assertEqual(caught.exception.failures[KEY], [
            group, Issue("state", "state_change", "source"), Issue("state", "state_change", "key_cols")])
        self.assertNotIn(MARKER, str(caught.exception))

    def test_write_mismatch_reports_only_known_field_names(self):
        cur = MagicMock(rowcount=1)
        row = {"id": KEY, "enabled": True, "load_cols": ["a"], "profile": "State-full", MARKER: 1}
        project = config_db.Project(row, ["a"])
        changed = dict(row, enabled=False, load_cols=[MARKER], **{MARKER: 2})
        with (patch.object(apply_config, "registered", return_value={KEY: changed}),
              self.assertRaises(config_db.DatabaseError) as caught):
            apply_config._write(cur, [project])
        issues = caught.exception.failures[KEY]
        self.assertCountEqual(issues, [Issue("registration", "write_mismatch", name)
                                       for name in ("enabled", "load_cols")])
        for issue in issues:
            line = message("apply", issue, KEY)
            self.assertIn(f"{KEY} — apply / registration — {issue.field} — ", line)
            self.assertNotIn(MARKER, line)
            self.assertNotIn("False", line)
        self.assertNotIn(MARKER, str(caught.exception))

    def test_absent_row_after_write_does_not_claim_all_fields_changed(self):
        cur = MagicMock(rowcount=1)
        project = config_db.Project({"id": KEY, "load_cols": [MARKER]}, [])
        with (patch.object(apply_config, "registered", return_value={}),
              self.assertRaises(config_db.DatabaseError) as caught):
            apply_config._write(cur, [project])
        self.assertEqual(caught.exception.failures, {KEY: [Issue("registration", "registration_missing")]})

    def test_binding_tag_is_only_valid_for_confirmation(self):
        project = config_db.Project({"target": 123}, [])
        for direction, expected in (("oracle2pg", Issue("binding", "db_error", sqlstate="P0001")),
                                    ("pg2oracle", Issue("target", "oracle_binding", "target", "P0001"))):
            with self.subTest(direction=direction):
                cur = MagicMock()
                cur.execute.side_effect = DriverFailure("P0001", "etl_oracle_binding")
                grant = SimpleNamespace(rule=SimpleNamespace(current_fdw=False), direction=direction)
                with (patch.object(apply_config, "expected_binding", return_value=(123, MARKER, MARKER, MARKER)),
                      self.assertRaises(config_db.DatabaseError) as caught):
                    apply_config._confirm(cur, {KEY: project}, {KEY: grant})
                issue, = caught.exception.failures[KEY]
                self.assertEqual(issue, expected)
                confirmation = direction == "pg2oracle"
                self.assertEqual("confirm_oracle_target" in cur.execute.call_args.args[0], confirmation)
                line = message("apply", issue, KEY)
                self.assertEqual("подтвердить приёмник Oracle" in line, confirmation)
                self.assertIn("SQLSTATE P0001", line)
                self.assertNotIn(MARKER, line)

    def test_savepoint_for_each_object_and_abort_for_broken_session(self):
        tables = [SimpleNamespace(id=key, direction="oracle2pg") for key in (KEY, "crm__other")]
        grants = {table.id: Mock() for table in tables}
        for failures in ((PolicyError(MARKER), DriverFailure()), (DriverFailure(), PolicyError(MARKER))):
            cur = MagicMock()
            with patch.object(config_db, "_project", side_effect=failures):
                projects, issues = config_db.check_objects(cur, tables, grants=grants)
            self.assertFalse(projects)
            self.assertEqual(set(issues), set(grants))
            self.assertEqual({issue.reason for issue in issues.values()}, {"catalog_binding", "db_error"})
            self.assertEqual([call.args[0] for call in cur.execute.call_args_list[:-1]],
                             ["SAVEPOINT etl_check", "ROLLBACK TO SAVEPOINT etl_check",
                              "RELEASE SAVEPOINT etl_check"] * 2)
        with (patch.object(config_db, "_project", side_effect=DriverFailure("08006")) as project,
              self.assertRaises(DriverFailure)):
            config_db.check_objects(MagicMock(), tables, grants=grants)
        self.assertEqual(project.call_count, 1)


class SchedulerProbe(unittest.TestCase):
    def test_connection_marker_fails_even_if_only_in_stderr_on_success(self):
        with patch.object(sys, "path", [str(Path(__file__).resolve().parents[1] / "integration"), *sys.path]):
            import sync_scheduler

        def execute(*args, sql, stderr_log):
            stderr_log.write(error)
            return "BACKEND VERIFIED" + output

        with patch.object(sync_scheduler, "execute", side_effect=execute):
            output, error = "", ""
            sync_scheduler._check_backend()
            for output, error in (("", "sd_marker_port"), ("SD_MARKER_PORT", ""), ("", "pg_dwh_dev")):
                with self.subTest(stderr=bool(error)), self.assertRaisesRegex(AssertionError, "В журнал"):
                    sync_scheduler._check_backend()


class Tasks(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.object(runtime, "_environment", return_value="DEV"))
        self.snapshot = runtime.parse_projects(ROOT)
        self.flow = next(flow for flow in self.snapshot.flows if flow.table.id == KEY)
        self.snapshot = replace(self.snapshot, projects=(replace(self.snapshot.projects[1], flows=(self.flow,)),))
        self.enterContext(patch.object(runtime, "parse_projects", return_value=self.snapshot))
        self.run = Mock()
        self.enterContext(patch.object(runtime, "queued", side_effect=lambda snap, *args: (snap, self.run.return_value)))
        self.enterContext(patch.object(sync, "_writer", nullcontext))
        self.enterContext(patch.object(sync, "_running", return_value=False))
        self.enterContext(patch.object(sync, "marker", return_value=None))
        self.memory = {}
        self.enterContext(patch.object(runtime, "records", side_effect=lambda env, **kw:
                                       self.memory if env == "DEV" else {}))
        self.transition = self.enterContext(patch.object(runtime, "transition", side_effect=self.transition_rows))
        self.enterContext(patch.object(admin, "_database", return_value=project_db))

    def transition_rows(self, pairs, **kwargs):
        for old, new in pairs:
            self.assertEqual(self.memory.get(new.flow_id), old)
            self.memory[new.flow_id] = new

    def failure(self, operation, **scope):
        output = StringIO()
        if operation == "sync":
            func, expected = sync._run, runtime.ConfigError
        else:
            func, expected = admin._run, admin._Rejected
            self.run.return_value = runtime.Run("run", "manual", dict(operation=operation, project="crm", **scope))
        with redirect_stdout(output), redirect_stderr(output):
            try:
                func(ROOT, "run")
            except expected:
                traceback.print_exc()
            else:
                self.fail("Задача не сообщила об отказе")
        log = output.getvalue()
        self.assertIn("Traceback", log)
        self.assertNotIn(MARKER, log)
        prefix = "ETL_SYNC " if operation == "sync" else "ETL_ADMIN "
        line, = [row for row in log.splitlines() if row.startswith(prefix)]
        data = json.loads(line.removeprefix(prefix))
        self.assertEqual((data["project"], data["postgres"]), ("crm", "dwh"))
        self.assertTrue(all(isinstance(m, str) for m in data["messages"]))
        return data

    def test_history_ddl_counts_service_columns_and_reports_the_validated_id(self):
        for profile, write, delete, limit in (("History-diff", "diff_append", "by_hash", 1597),
                                              ("History-generation", "generation", "generation", 1598)):
            table = TableConfig(KEY, "oracle_crm.clients", "crm.clients", profile, "full", write, delete,
                                "oracle2pg", row_hash=profile == "History-diff")
            flow = replace(self.flow, table=table)
            project = replace(self.snapshot.projects[0], flows=(flow,))
            target = sql.Identifier("crm", "clients")
            columns = {f"c{i}": "integer" for i in range(limit)}
            with (self.subTest(profile=profile),
                  patch.object(runtime, "parse_projects", return_value=replace(self.snapshot, projects=(project,))),
                  patch.object(generate_ddl, "transaction", return_value=nullcontext()),
                  patch.object(generate_ddl, "ddl_columns", return_value=(target, columns)) as projection,
                  patch.object(sql.Identifier, "as_string", lambda ident, cur: ".".join(ident.strings))):
                self.run.return_value = runtime.Run("run", "manual", dict(
                    operation="generate_ddl", project="crm", flow_id=KEY))
                with redirect_stdout(StringIO()) as stream:
                    admin._run(ROOT, "run")
                report = json.loads(stream.getvalue().removeprefix("ETL_ADMIN "))
                self.assertEqual(report["status"], "ok")
                ddl, = report["messages"]
                self.assertTrue(ddl.startswith("CREATE TABLE crm.clients ("))
                self.assertEqual(ddl.count(" integer"), limit)
                self.assertIn('"load_id" bigint', ddl)
                self.assertIn('"loaded_at" timestamptz', ddl)
                self.assertEqual('"row_hash" text' in ddl, profile == "History-diff")

                columns[MARKER] = "integer"
                line, = self.failure("generate_ddl", flow_id=KEY)["messages"]
                self.assertTrue(line.startswith(f"{KEY} — generate_ddl / load_cols — "), line)
                self.assertIn("1600", line)
                result, = project_db.run_groups("generate_ddl", [flow], self.snapshot.policy, Mock(),
                                                project="crm", flow_id=KEY)
                self.assertEqual((result.status, result.failed_ids), ("failed", (KEY,)))
                # Прямой вызов может получить запись в обход парсера YAML.
                invalid = replace(table, id=f"crm__{MARKER} !")
                rejected, = project_db.run_groups("generate_ddl", [replace(flow, table=invalid)],
                                                  self.snapshot.policy, Mock(), project="crm", flow_id=invalid.id)
                self.assertNotIn(MARKER, repr(rejected))
                self.assertEqual((rejected.status, rejected.failed_ids), ("failed", ()))
                self.assertTrue(rejected.messages[0].startswith("группа — generate_ddl / load_cols — "))
                projection.side_effect = config_db.DatabaseError(MARKER)
                unknown, = self.failure("generate_ddl", flow_id=KEY)["messages"]
                self.assertIn(f"{KEY} — generate_ddl / objects — причина не установлена", unknown)
                self.assertNotIn("1600", unknown)
                self.transition.assert_not_called()

    def test_backend_log_traceback_and_warnings_stay_private(self):
        previous = logging.root.manager.disable
        sink = StringIO()
        handler = logging.StreamHandler(sink)
        logger = logging.getLogger(__name__)
        logger.addHandler(handler)
        self.addCleanup(logger.removeHandler, handler)

        def backend(fail):
            try:
                raise ValueError(MARKER)
            except ValueError:
                logger.exception("Ошибка первого backend")
                warnings.warn(MARKER, UserWarning)
            if fail:
                raise DriverFailure("08001")
            return object()

        for fail in (False, True):
            hook = Mock()
            hook.return_value.get_conn.side_effect = lambda: backend(fail)
            module = "airflow.providers.postgres.hooks.postgres"
            with patch.dict(sys.modules, {module: SimpleNamespace(PostgresHook=hook)}), warnings.catch_warnings(
                    record=True) as caught:
                warnings.simplefilter("always")
                if fail:
                    result = self.failure("preview")
                    self.assertIn("session", result["messages"][0])
                else:
                    self.assertIsNotNone(admin._connect("test"))
                self.assertEqual(caught, [])
                hook.return_value.get_conn.assert_called_once_with()
            self.assertEqual(logging.root.manager.disable, previous)
            self.assertNotIn(MARKER, sink.getvalue())

    def test_connection_error_including_traceback_has_group_scope(self):
        with patch.object(admin, "_connect", side_effect=DriverFailure("08001")):
            for operation in ("preview", "apply", "check", "sync"):
                with self.subTest(operation=operation):
                    result = self.failure(operation)
                    line, = result["messages"]
                    self.assertTrue(line.startswith(f"{KEY} — "))
                    self.assertIn("/ session", line)
                    self.assertIn("SQLSTATE 08001", line)
                    self.assertIn(KEY, line)
                    if operation == "preview":
                        self.transition.assert_not_called()

    def test_rollback_and_unsafe_internal_error_hidden_in_both_tasks(self):
        for op in ("preview", "apply", "sync"):
            for exc in (config_db.DatabaseError(MARKER), DriverFailure("P0001"), DriverFailure()):
                with self.subTest(op=op, error=type(exc)):
                    conn = MagicMock()
                    cur = conn.cursor.return_value.__enter__.return_value
                    cur.fetchall.side_effect = [[(True,)], []]
                    with (patch.object(admin, "_connect", return_value=conn), patch.object(config_db, "_verify"),
                          patch.object(apply_config, "_lock"), patch.object(config_db, "_project", side_effect=exc)):
                        result = self.failure(op)
                    conn.rollback.assert_called_once_with()
                    conn.commit.assert_not_called()
                    expected = "preview" if op == "preview" else "apply"
                    self.assertEqual(result["status"], "failed" if op == "preview" else "rolled_back")
                    line, = result["messages"]
                    self.assertTrue(line.startswith(f"{KEY} — {expected} / objects"))
                    self.assertNotIn("COMMIT", line)
                    if op != "preview":
                        self.assertEqual(self.memory[KEY].phase, "pending")

    def test_verify_retry_and_manual_check_differ(self):
        failure = project_db.GroupResult("dwh", "failed", (f"{KEY} — check / pushdown — WITH",), (KEY,))
        committed = project_db.GroupResult("dwh", "committed", ())
        for first in ("sync", "apply"):
            self.memory.clear()
            with patch.object(project_db, "run_groups", side_effect=[(committed,), (failure,), (failure,), (failure,)]) as db:
                result = self.failure(first)
                held = self.memory[KEY]
                self.assertEqual(held.phase, "verify")
                self.assertIn("COMMIT", str(result["messages"]))
                self.assertIn("COMMIT", str(self.failure("sync")["messages"]))
                self.assertNotIn("COMMIT", str(self.failure("check")["messages"]))
                self.assertEqual(self.memory[KEY], held)
                self.assertEqual([c.args[0] for c in db.call_args_list], ["apply", "check", "check", "check"])

    def test_unconfirmed_read_does_not_call_registration_commit_into_question(self):
        for op in ("preview", "check", "apply", "sync"):
            for end in ("commit", "rollback"):
                with self.subTest(operation=op, end=end):
                    self.memory.clear()
                    writing = op in ("apply", "sync")
                    writer, reader = MagicMock(), MagicMock()
                    for conn in (writer, reader):
                        conn.cursor.return_value.__enter__.return_value.fetchall.return_value = [(True,)]
                    if end == "commit":
                        reader.commit.side_effect = ConnectionError(MARKER)
                    else:
                        reader.cursor.return_value.__enter__.return_value.fetchall.side_effect = DriverFailure()
                        reader.rollback.side_effect = DriverFailure("08006")
                    connections = [writer, reader, reader] if writing else [reader]
                    with (patch.object(admin, "_connect", side_effect=connections), patch.object(config_db, "_verify"),
                          patch.object(apply_config, "_lock"),
                          patch.object(apply_config, "_plan", return_value=({}, [], [])) as plan,
                          patch.object(check_db, "check_objects", return_value=({}, {})),
                          patch.object(check_db, "registered", return_value={})):
                        result = self.failure(op)
                        self.assertEqual(result["status"], "unknown")
                        lines = result["messages"]
                        self.assertIn("транзакции чтения", lines[-1])
                        self.assertEqual("откат" in lines[-1], end == "rollback")
                        self.assertEqual("SQLSTATE 08006" in lines[-1], end == "rollback")
                        self.assertNotIn("COMMIT", lines[-1])
                        self.assertEqual("регистрация уже зафиксирована (COMMIT)" in lines[0], writing)
                        if writing:
                            held = self.memory[KEY]
                            self.assertEqual(held.phase, "verify")
                            self.assertEqual(self.failure("sync"), result | {"flow_id": KEY})
                            self.assertEqual(self.memory[KEY], held)
                            writer.commit.assert_called_once_with()
                            plan.assert_called_once()

    def test_failed_group_check_blocks_every_ready_id(self):
        other = replace(self.flow, dag_id="crm_load_other", table=replace(self.flow.table, id="crm__other"))
        rows = (self.flow, other)
        snapshot = replace(self.snapshot, projects=(replace(self.snapshot.projects[0], flows=rows),))
        self.memory.update({f.table.id: replace(runtime.candidate(f, snapshot.policy, demo_route(f)), phase="ready") for f in rows})
        rejected = project_db.GroupResult("dwh", "failed", ("группа — check / session",))
        with patch.object(project_db, "run_groups", return_value=(rejected,)):
            for flow in rows:
                sync._process(snapshot, flow, self.memory[flow.table.id], project_db, Mock(), "check")
        self.assertEqual([r.phase for r in self.memory.values()], ["blocked", "blocked"])

    def test_sync_outer_exception_is_not_reprinted(self):
        with patch.object(sync, "manage", side_effect=DriverFailure("P0001")), redirect_stderr(StringIO()) as captured:
            try:
                sync._run(ROOT, "run")
            except runtime.ConfigError:
                traceback.print_exc()
        self.assertIn("Traceback", captured.getvalue())
        self.assertNotIn(MARKER, captured.getvalue())
