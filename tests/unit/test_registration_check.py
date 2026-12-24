"""Диагностика ручной и автоматической сверки без подключения к БД."""

from contextlib import nullcontext
from dataclasses import asdict
from pathlib import Path
import traceback
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import psycopg2

from etl.airflow_dags.ora_pg_etl.core.scripts import check_db
from etl.airflow_dags.ora_pg_etl.core.scripts.access_policy import load_policy
from etl.airflow_dags.ora_pg_etl.core.scripts.config_db import Project, expected_binding
from etl.airflow_dags.ora_pg_etl.core.scripts.diagnostics import Issue, message
from etl.airflow_dags.ora_pg_etl.core.scripts.project_config import grant_for, load_project
from etl.airflow_dags.ora_pg_etl.core.scripts.pushdown import Source, Unconfirmed, verify_pushdown


FIXTURES = Path(__file__).resolve().parents[1] / "fixtures/r10"
POLICY = load_policy(FIXTURES / "03/policy.json")
FLOWS = load_project("crm", "DEV", FIXTURES / "02/shared/crm/etl/config")
READ, WRITE = (flow.table for flow in FLOWS)
GRANTS = {flow.table.id: grant_for(POLICY, flow) for flow in FLOWS}
MARKER = "test_private_value"
CUTOFF = "2025-02-03 01:02:03.456789"
FILTER = f"\"LABEL\" = '{MARKER}'"
WATERMARK = f"updated_at > TIMESTAMP '{CUTOFF}'"
VIEW = f"SELECT id, updated_at FROM oracle_crm.clients WHERE label = '{MARKER}'"
SOURCE = ("oracle_crm", "clients", "R10_CRM", "CLIENTS",
          {"id": "int4", "label": "text", "updated_at": "timestamp"}, VIEW)
SELECT = 'SELECT "ID" FROM "R10_CRM"."CLIENTS"'


def _plan(*conditions):
    query = SELECT + (" WHERE " + " AND ".join(conditions) if conditions else "")
    return [{"Plan": {"Node Type": "Foreign Scan", "Relation Name": "clients", "Oracle query": query}}]


class SqlFailure(psycopg2.Error):
    pgcode = "P0001"


class TaggedFailure(SqlFailure):
    diag = SimpleNamespace(constraint_name="etl_delete_plan")


class LostConnection(psycopg2.OperationalError):
    pgcode = "08006"


class CheckRegistered(unittest.TestCase):
    def setUp(self):
        self.projects, self.actual, self.failures = {}, {}, {}
        for number, table in enumerate((READ, WRITE), 1):
            row = asdict(table) | {"source": number, "target": number + 10, "key_cols": ["id"]}
            self.projects[table.id] = Project(row, ["id", "updated_at"])
            self.actual[table.id] = row.copy()
        self.binding = (*expected_binding(GRANTS[WRITE.id], self.actual[WRITE.id]["target"]),
                        "r", *GRANTS[WRITE.id].source, None, None, None)
        self.cur = Mock()
        self.cur.fetchall.return_value = [SOURCE]
        self.projection = ("id, updated_at", READ.source, " WHERE " + WATERMARK)

    def check(self, *rows):
        self.cur.reset_mock()
        self.cur.fetchone.side_effect = rows
        with (patch.object(check_db, "transaction", return_value=nullcontext(self.cur)),
              patch.object(check_db, "check_objects", return_value=(self.projects, self.failures)),
              patch.object(check_db, "registered", return_value=self.actual)):
            results = check_db.check_registered([READ, WRITE], connect=Mock(), grants=GRANTS)
        for key, issues in results.items():
            for issue in issues:
                line = message("check", issue, key)
                self.assertIn(f"{key} — check / {issue.stage} — ", line)
                for value in (MARKER, CUTOFF, SELECT):
                    self.assertNotIn(value, repr(issue) + line)
        return results

    def count(self, prefix):
        return sum(call.args[0].lstrip().startswith(prefix) for call in self.cur.execute.call_args_list)

    def test_exactly_one_plan_for_read_and_none_for_write(self):
        result = self.check(None, self.projection, (_plan(FILTER, WATERMARK),), self.binding)
        self.assertEqual(result, {READ.id: [], WRITE.id: []})
        self.assertEqual(self.count("EXPLAIN"), 1)
        self.cur.fetchall.assert_called_once_with()
        self.assertEqual(self.count("ROLLBACK TO"), 0)

    def test_missing_predicates_and_extra_condition_without_repeated_explain(self):
        for plan, reason, field in (
            (_plan(FILTER), "pushdown_watermark", "watermark_col"),
            (_plan(WATERMARK), "pushdown_filter", "source"),
            (_plan(), "pushdown_watermark_filter", "source"),
            (_plan(FILTER, WATERMARK, "id > 1"), "pushdown_extra", "source"),
        ):
            with self.subTest(reason=reason):
                result = self.check(None, self.projection, (plan,), self.binding)
                self.assertEqual(result, {READ.id: [Issue("pushdown", reason, field)], WRITE.id: []})
                self.assertEqual(self.count("EXPLAIN"), 1)
                self.assertEqual(self.count("ROLLBACK TO"), 1)
                self.assertEqual(self.count("RELEASE"), 1)

    def test_with_in_view_and_malformed_plan_are_distinct(self):
        for view, plan, reason in (
            (f"WITH {MARKER} AS (SELECT 1) {VIEW}", _plan(FILTER, WATERMARK), "pushdown_view_with"),
            (VIEW, [{"Plan": {"Node Type": MARKER}}], "pushdown_scan_count"),
            (VIEW, [{"Plan": {MARKER: "unknown"}}], "pushdown_plan"),
        ):
            with self.subTest(reason=reason):
                self.cur.fetchall.return_value = [(*SOURCE[:-1], view)]
                result = self.check(None, self.projection, (plan,), self.binding)
                self.assertEqual(result, {READ.id: [Issue("pushdown", reason, "source")], WRITE.id: []})
                if reason == "pushdown_view_with":
                    self.assertIn("WITH", message("check", result[READ.id][0], READ.id))
                self.assertEqual(self.count("EXPLAIN"), 1)

    def test_unconfirmed_traceback_has_no_predicate_or_parser_input(self):
        for plan in (_plan(FILTER), _plan(f"={MARKER}")):
            try:
                verify_pushdown(plan, Source(*SOURCE), " WHERE " + WATERMARK)
            except Unconfirmed as exc:
                trace = "".join(traceback.format_exception(exc))
                self.assertNotIn(MARKER, trace)
                self.assertNotIn(CUTOFF, trace)
            else:
                self.fail("Недоказанный план принят")

    def test_unknown_validator_error_does_not_pass_through_untrusted_names(self):
        error = Unconfirmed(MARKER, MARKER)
        self.assertNotIn(MARKER, str(error))
        with patch.object(check_db, "verify_pushdown", side_effect=error):
            result = self.check(None, self.projection, (_plan(FILTER, WATERMARK),), self.binding)
        self.assertEqual(result, {READ.id: [Issue("pushdown", "pushdown_unknown")], WRITE.id: []})
        self.assertEqual(self.count("EXPLAIN"), 1)

    def test_unknown_dependency_skips_explain(self):
        self.cur.fetchall.return_value = []
        result = self.check(None, self.binding)
        self.assertEqual(result, {READ.id: [Issue("pushdown", "pushdown_dependency", "source")], WRITE.id: []})
        self.assertEqual(self.count("EXPLAIN"), 0)

    def test_missing_object_does_not_hide_independent_mismatch(self):
        del self.projects[READ.id]
        failure = self.failures[READ.id] = Issue("source", "object_missing", "source")
        self.actual[READ.id]["retention_interval"] = MARKER
        result = self.check((None,), (11,), (READ.safety_lag,), (READ.retention_interval,), (None,), self.binding)
        mismatch = Issue("registration", "registration_mismatch", "retention_interval")
        self.assertEqual(result, {
            READ.id: [failure, mismatch, Issue("pushdown", "pushdown_skipped", "source")],
            WRITE.id: [],
        })
        self.assertIn("retention_interval", message("check", mismatch, READ.id))
        self.assertEqual(self.count("EXPLAIN"), 0)
        self.cur.fetchall.assert_not_called()

    def test_missing_registration_and_skipped_check_only_for_oracle_read(self):
        self.projects.clear()
        self.actual.clear()
        self.failures = {t.id: Issue("source", "schema_usage", "source") for t in (READ, WRITE)}
        missing = Issue("registration", "registration_missing")
        self.assertEqual(self.check(), {
            READ.id: [self.failures[READ.id], missing, Issue("pushdown", "pushdown_skipped", "source")],
            WRITE.id: [self.failures[WRITE.id], missing],
        })
        self.cur.fetchone.assert_not_called()
        self.assertEqual(self.count("EXPLAIN"), 0)

    def test_validated_objects_still_allow_plan_check_for_shared_target(self):
        failure = self.failures[READ.id] = Issue("retention", "retention_shared", "target")
        result = self.check(None, self.projection, (_plan(WATERMARK),), self.binding)
        self.assertEqual(result, {
            READ.id: [failure, Issue("pushdown", "pushdown_filter", "source")], WRITE.id: [],
        })
        self.assertEqual(self.count("EXPLAIN"), 1)

    def test_table_rejects_stale_view_binding(self):
        for fields in ((0, None, None), (None, MARKER, None), (None, None, MARKER)):
            result = self.check(None, self.projection, (_plan(FILTER, WATERMARK),), self.binding[:7] + fields)
            self.assertEqual(result[WRITE.id], [Issue("source", "view_binding", "source")])

    def test_binding_and_row_differences_without_catalog_values(self):
        self.actual[WRITE.id]["key_cols"] = [MARKER]
        result = self.check((MARKER,), self.projection, (_plan(FILTER, WATERMARK),), None)
        self.assertEqual(result, {
            READ.id: [Issue("registration", "binding_unexpected")],
            WRITE.id: [Issue("registration", "registration_mismatch", "key_cols"),
                       Issue("registration", "binding_mismatch", "target")],
        })

    def test_driver_failure_is_local_after_rollback(self):
        for error, state in ((SqlFailure(MARKER), "P0001"), (psycopg2.Error(MARKER), None)):
            with self.subTest(sqlstate=state):
                result = self.check(None, self.projection, error, self.binding)
                self.assertEqual(result, {
                    READ.id: [Issue("pushdown", "db_error", "source", state)], WRITE.id: [],
                })
                self.assertEqual(self.count("EXPLAIN"), 1)
                self.assertEqual(self.count("ROLLBACK TO"), 1)
                self.assertEqual(self.count("RELEASE"), 1)

    def test_same_constraint_in_explain_does_not_identify_a_core_failure(self):
        result = self.check(None, TaggedFailure(MARKER), self.binding)
        self.assertEqual(result, {
            READ.id: [Issue("delete_check", "delete_plan", "key_cols", "P0001")], WRITE.id: [],
        })
        self.assertEqual(self.count("EXPLAIN"), 0)
        result = self.check(None, self.projection, TaggedFailure(MARKER), self.binding)
        self.assertEqual(result, {
            READ.id: [Issue("pushdown", "db_error", "source", "P0001")], WRITE.id: [],
        })
        self.assertEqual(self.count("EXPLAIN"), 1)

    def test_unavailable_field_cannot_be_reported_as_different(self):
        del self.projects[READ.id]
        failure = self.failures[READ.id] = Issue("source", "schema_usage", "source")
        result = self.check(SqlFailure(MARKER), (11,), (READ.safety_lag,), (READ.retention_interval,),
                            (None,), self.binding)
        self.assertEqual(result, {
            READ.id: [failure, Issue("registration", "db_error", "source", "P0001"),
                      Issue("pushdown", "pushdown_skipped", "source")],
            WRITE.id: [],
        })
        self.assertEqual(self.count("EXPLAIN"), 0)

    def test_failed_session_or_savepoint_never_becomes_a_local_issue(self):
        for rows in ((psycopg2.InterfaceError(MARKER),), (None, self.projection, LostConnection(MARKER))):
            with self.assertRaises(psycopg2.Error):
                self.check(*rows)
            self.assertEqual(self.count("ROLLBACK TO"), 0)

        def fail_rollback(sql, *args):
            if sql.startswith("ROLLBACK TO"):
                raise LostConnection(MARKER)

        self.cur.execute.side_effect = fail_rollback
        with self.assertRaises(LostConnection):
            self.check(None, self.projection, SqlFailure(MARKER))
        self.assertEqual(self.count("RELEASE"), 0)
