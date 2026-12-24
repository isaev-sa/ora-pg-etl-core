"""Контракт административных групп без Docker, Airflow и подключений к БД."""

from dataclasses import replace
from pathlib import Path
import re
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, Mock, patch

import psycopg2

from etl.airflow_dags.ora_pg_etl.core.scripts.access_policy import PolicyError, load_policy
from etl.airflow_dags.ora_pg_etl.core.scripts.apply_config import apply
from etl.airflow_dags.ora_pg_etl.core.scripts.config_db import DatabaseError, transaction
from etl.airflow_dags.ora_pg_etl.core.scripts.diagnostics import Issue, message
from etl.airflow_dags.ora_pg_etl.core.scripts.generate_ddl import generate_ddl
from etl.airflow_dags.ora_pg_etl.core.scripts.project_config import grant_for, load_project
from etl.airflow_dags.ora_pg_etl.core.scripts.project_db import GroupResult, read_session, run_groups

ROOT = Path(__file__).resolve().parents[2]
FIXTURES = ROOT / "tests/fixtures/r10"
POLICY = load_policy(FIXTURES / "03/policy.json")
FLOWS = tuple(f for name in ("crm", "billing")
              for f in load_project(name, "DEV", FIXTURES / "02/shared" / name / "etl/config"))
CRM, RESULTS, BILLING, BALANCES, PAYMENTS = FLOWS


class DdlFailure(psycopg2.Error):
    pgcode = diag = None

    def __init__(self, state, constraint=None):
        super().__init__("private SQL")
        self.pgcode = state
        self.diag = SimpleNamespace(constraint_name=constraint, context="private context")


class TestDdlColumns(unittest.TestCase):
    def _run(self, query=None, failure=None, occurrence=1, *, flow_id=CRM.table.id,
             end=None, lag=True, columns=("id", "updated_at"), watermark=CRM.table.watermark_col):
        from etl.airflow_dags.ora_pg_etl.core.scripts import config_db

        table = replace(CRM.table, id=flow_id, watermark_col=watermark, delete_check_mode="by_key_period",
                        delete_check_col="updated_at", delete_check_interval="2 months")
        connection = MagicMock()
        cur = connection.cursor.return_value.__enter__.return_value
        source = (1, "oracle_crm", "clients", "f", True)
        target = (2, "crm", "clients", "r", True)
        cur.fetchone.side_effect = [source, (1,), (True,), target, (dict(oid=1, relation=["oracle_crm", "clients"], server="crm_read",
                                                     schema="R10_CRM", table="CLIENTS", system="xe_dev", pdb="XEPDB1", endpoint="e"*64),), target, (32,), (lag,)]
        cur.fetchall.side_effect = [[(True,)]]
        cur.__iter__.side_effect = [iter((name,) for name in columns),
                                    iter([("id", "integer", True, False, False),
                                          ("updated_at", "timestamp", True, True, True)])]

        def execute(statement, params=None):
            nonlocal occurrence
            if query and query in str(statement):
                occurrence -= 1
                if not occurrence:
                    raise failure

        cur.execute.side_effect = execute
        if end:
            getattr(connection, end).side_effect = DdlFailure("08006")
        with (patch.object(config_db, "_verify"),
              patch.object(config_db.sql.Identifier, "as_string", lambda name, cur: ".".join(name.strings))):
            result, = run_groups("generate_ddl", [replace(CRM, table=table)], POLICY, Mock(return_value=connection),
                                 project="crm", flow_id=table.id)
        if query:
            self.assertEqual(occurrence, 0, query)
            state = failure.pgcode
            if isinstance(state, str) and re.fullmatch("[0-9A-Z]{5}", state):
                self.assertTrue(result.messages[0].endswith(f" (SQLSTATE {state})."), result)
            else:
                self.assertNotIn("SQLSTATE", repr(result))
        self.assertNotIn("private", repr(result))
        connection.close.assert_called_once_with()
        if end == "commit":
            connection.commit.assert_called_once_with()
            connection.rollback.assert_not_called()
        else:
            connection.rollback.assert_called_once_with()
            connection.commit.assert_not_called()
        return result

    def _expected(self, issue, *, group=False, status="failed"):
        key = CRM.table.id
        return GroupResult("dwh", status, (message("generate_ddl", issue, key),), () if group else (key,))

    def test_sql_failure_reports_only_the_confirmed_stage_and_id(self):
        for query, occurrence, stage in (
            ("parse_ident", 1, "source"), ("etl.oracle_sources", 1, "source"),
            ("parse_ident", 2, "target"), ("etl.flow_route", 1, "source"),
            ("etl.projected_attributes", 1, "load_cols"), ("parse_ident", 3, "target"),
            ("information_schema.columns", 1, "load_cols"), ("max_index_keys", 1, "key_cols"),
            ("PREPARE etl_ddl_key", 1, "key_cols"), ("isfinite(lag)", 1, "safety_lag"),
        ):
            with self.subTest(query=query, occurrence=occurrence):
                # Ни один из этих запросов не вызывает проверку уникальности ядра.
                result = self._run(query, DdlFailure("P0001", "etl_key_unique"), occurrence)
                self.assertEqual(result, self._expected(Issue(stage, "db_error", sqlstate="P0001")))

    def test_empty_projection_missing_key_and_negative_lag(self):
        for args, stage in ((dict(columns=()), "load_cols"), (dict(columns=("updated_at",)), "key_cols"),
                            (dict(lag=False), "safety_lag")):
            with self.subTest(stage=stage):
                self.assertEqual(self._run(**args), self._expected(Issue(stage, stage)))

    def test_integer_watermark_reports_flow_id(self):
        self.assertEqual(self._run(watermark="id"), self._expected(Issue("watermark_col", "watermark_col")))

    def test_period_failure_depends_on_the_caller(self):
        # Оба запроса вызывают retention_bound, в том числе для сверки удалений.
        for tag, field, deletion, delete_field in (
            ("retention_mode", "retention_mode", "delete_period_mode", "delete_check_period_mode"),
            ("retention_interval", "retention_interval", "delete_interval", "delete_check_interval"),
            ("retention_calendar", "retention_interval", "delete_interval", "delete_check_interval"),
        ):
            for occurrence, issue in (
                (1, Issue("delete_check", deletion, delete_field, "P0001")),
                (2, Issue("retention", tag, field, "P0001")),
            ):
                with self.subTest(tag=tag, occurrence=occurrence):
                    result = self._run("etl.retention_bound", DdlFailure("P0001", "etl_" + tag), occurrence)
                    self.assertEqual(result, self._expected(issue))

    def test_period_ignores_unrelated_tags_and_preserves_sqlstate(self):
        for occurrence, stage in ((1, "delete_check"), (2, "retention")):
            for state, tag in (("P0001", "etl_retention_select"), ("22015", "etl_retention_calendar")):
                with self.subTest(stage=stage, state=state):
                    result = self._run("etl.retention_bound", DdlFailure(state, tag), occurrence)
                    self.assertEqual(result, self._expected(Issue(stage, "db_error", sqlstate=state)))

    def test_lost_session_applies_to_group(self):
        for query in ("PREPARE etl_ddl_key", "etl.retention_bound"):
            with self.subTest(query=query):
                result = self._run(query, DdlFailure("08006"))
                self.assertEqual(result, self._expected(Issue("session", "session", sqlstate="08006"), group=True))

    def test_key_failure_without_valid_sqlstate_distinguishes_lost_session(self):
        for failure, lost in (
            (psycopg2.InterfaceError("private session"), True),
            (psycopg2.OperationalError("private session"), True),
            (DdlFailure(None), False),
            (DdlFailure("private-state"), False),
        ):
            with self.subTest(error=type(failure).__name__, has_code=failure.pgcode is not None):
                result = self._run("PREPARE etl_ddl_key", failure)
                issue = Issue("session", "session") if lost else Issue("key_cols", "db_error")
                self.assertEqual(result, self._expected(issue, group=lost))

    def test_unknown_end_supersedes_ddl_and_projection_failure(self):
        for end, reason, args in (
            ("commit", "unknown_read_end", {}),
            ("rollback", "unknown_read_rollback", dict(columns=())),
        ):
            with self.subTest(end=end):
                issue = Issue("transaction", reason, sqlstate="08006")
                self.assertEqual(self._run(end=end, **args), self._expected(issue, group=True, status="unknown"))

    def test_missing_policy_rejects_group_before_connection(self):
        connect = Mock()
        result, = run_groups("generate_ddl", [CRM], (), connect, project="crm", flow_id=CRM.table.id)
        line = message("generate_ddl", Issue("policy", "policy"))
        self.assertEqual(result, GroupResult("metadata", "rejected", (line,)))
        connect.assert_not_called()

    def test_source_failure_hides_invalid_id_passed_outside_yaml(self):
        result = self._run("parse_ident", DdlFailure("42501"), flow_id="crm__private !")
        self.assertEqual(result.messages, (message("generate_ddl", Issue("source", "db_error", sqlstate="42501")),))


class TestGroups(unittest.TestCase):
    def setUp(self):
        self.connect = Mock(side_effect=RuntimeError("hidden-credentials"))

    def test_denied_view_dependency_before_key_plan(self):
        from etl.airflow_dags.ora_pg_etl.core.scripts import config_db

        table = replace(CRM.table, delete_check_mode="by_key_period",
                        delete_check_col="updated_at", delete_check_interval="2 months")
        grant = grant_for(POLICY, CRM)
        cursor = MagicMock()
        cursor.fetchone.side_effect = [(dict(source=1, target=2, direction="oracle2pg"), True),
                                       (dict(oid=3, relation=["unknown", "orders"], server="other",
                                             schema="OTHER", table="ORDERS", system="xe_dev", pdb="XEPDB1", endpoint="e"*64),)]
        relations = [(1, config_db.sql.Identifier(*grant.source)), (2, config_db.sql.Identifier(*grant.target))]
        with patch.object(config_db, "_relation", side_effect=relations), self.assertRaises(config_db.DatabaseError) as rejected:
            config_db._project(cursor, table, [table.id], grant)
        self.assertEqual(rejected.exception.issue.reason, "catalog_binding")
        self.assertFalse(any("etl.load_columns" in call.args[0] for call in cursor.execute.call_args_list))

    def test_no_implicit_connection_or_unapproved_registration(self):
        from etl.airflow_dags.ora_pg_etl.core.scripts.check_db import check_registered

        grant = grant_for(POLICY, CRM)
        with patch("psycopg2.connect") as direct:
            for connect, rule in ((None, grant.rule), (self.connect, None), (None, None)):
                with self.assertRaises(DatabaseError), transaction(connect=connect, rule=rule):
                    self.fail("Открыт сеанс без явного маршрута")
            for grants in (None, {}, {CRM.table.id: grant_for(POLICY, PAYMENTS)}):
                with self.assertRaises(DatabaseError):
                    apply([CRM.table], dry_run=False, connect=self.connect, grants=grants)
                with self.assertRaises(DatabaseError):
                    check_registered([CRM.table], connect=self.connect, grants=grants)
                with self.assertRaises(DatabaseError):
                    generate_ddl(CRM.table, connect=self.connect, grant=(grants or {}).get(CRM.table.id))
            direct.assert_not_called()
        self.connect.assert_not_called()

    def test_reject_unmigrated_installation(self):
        from etl.airflow_dags.ora_pg_etl.core.scripts import config_db

        connection = MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        with (patch.object(config_db, "_verify")):
            for rows in ([], [(False,)], [(None,)]):
                cursor.fetchall.return_value = rows
                with (self.assertRaisesRegex(DatabaseError, "проектная установка"),
                      transaction(connect=Mock(return_value=connection), rule=grant_for(POLICY, CRM).rule)):
                    self.fail("Разрешена регистрация без обязательной привязки")
            connection.commit.assert_not_called()

    def test_registration_transaction_outcomes(self):
        from etl.airflow_dags.ora_pg_etl.core.scripts import apply_config, config_db

        for failure, status in (("commit", "unknown"), ("rollback", "unknown"),
                                ("write", "rolled_back"), (None, "committed")):
            connection = MagicMock()
            cursor = connection.cursor.return_value.__enter__.return_value
            cursor.fetchall.return_value = [(True,)]
            cursor.fetchone.return_value = (True,)
            if failure in ("commit", "rollback"):
                getattr(connection, failure).side_effect = ConnectionError("private")
            with (self.subTest(failure=failure),
                  patch.object(config_db, "_verify"),
                  patch.object(apply_config, "_plan", return_value=({}, [CRM], ["applied"])),
                  patch.object(apply_config, "_write") as write):
                if failure in ("write", "rollback"):
                    write.side_effect = RuntimeError("private")
                result, = run_groups("apply", FLOWS, POLICY, Mock(return_value=connection),
                                     project="crm", flow_id=CRM.table.id)
                self.assertEqual(result.status, status)
                self.assertEqual(result.ok, failure is None)
                self.assertNotIn("private", str(result))
                write.assert_called_once_with(cursor, [CRM])
                if failure in ("write", "rollback"):
                    connection.rollback.assert_called_once_with()
                    connection.commit.assert_not_called()
                else:
                    connection.commit.assert_called_once_with()
                    connection.rollback.assert_not_called()
                connection.close.assert_called_once_with()

    def test_scope_before_connect(self):
        for operation, scope in (
            ("apply", {"project": "missing"}),
            ("apply", {"project": "crm", "flow_id": BILLING.table.id}),
            ("preview", {"project": "crm", "postgres": "analytics"}),
            ("generate_ddl", {"project": "crm"}),
            ("generate_ddl", {"project": "crm", "flow_id": RESULTS.table.id}),
            ("sql", {"project": "billing"}),
        ):
            with self.subTest(operation=operation, scope=scope), self.assertRaises(PolicyError):
                run_groups(operation, FLOWS, POLICY, self.connect, **scope)
        self.connect.assert_not_called()

    def test_all_grants_checked_before_first_write(self):
        for wrong in (
            replace(PAYMENTS, planning=replace(PAYMENTS.planning, postgres_conn_id=CRM.planning.postgres_conn_id)),
            replace(PAYMENTS, table=replace(PAYMENTS.table, target="crm.clients")),
            replace(PAYMENTS, env="STAGE"),
            replace(PAYMENTS, table=replace(PAYMENTS.table, id=CRM.table.id)),
        ):
            flows = tuple(wrong if f is PAYMENTS else f for f in FLOWS)
            result = run_groups("apply", flows, POLICY, self.connect, project="billing")
            self.assertEqual([r.postgres for r in result], ["dwh", "dwh", "analytics"])
            self.assertEqual(result[-1].status, "rejected")
            self.assertEqual(self.connect.call_count, 0 if wrong.env != "DEV" else 2)
            self.connect.reset_mock()
            with self.assertRaises(PolicyError):
                read_session(wrong, POLICY, self.connect)
        self.connect.assert_not_called()

    def test_conflict_on_same_database_across_projects(self):
        # Разные Connections и разные проекты видят одну физическую БД.
        policy = tuple(replace(r, targets=r.targets + ("crm",))
                       if r.project == "billing" else r for r in POLICY)
        for changes in (dict(retention_col="updated_at", retention_interval="3 days"),
                        dict(profile="History-generation", write_mode="generation"),
                        dict(delete_check_mode="by_key_full"),
                        dict(profile="State-replace", write_mode="replace")):
            other = replace(BILLING, table=replace(BILLING.table, enabled=False, target='CRM."clients"', **changes))
            result, = run_groups("apply", (CRM, other), policy, self.connect, project="crm")
            self.assertEqual(result.status, "rejected")
        self.connect.assert_not_called()

    def test_unrelated_target_conflict(self):
        extra = replace(BILLING, dag_id="billing_load_extra", table=replace(
            BILLING.table, id="billing__extra", profile="History-generation",
            write_mode="generation", delete_check_mode="generation", key_cols=None,
        ))
        for operation in ("preview", "apply", "check", "generate_ddl"):
            with self.subTest(operation=operation):
                self.connect.reset_mock()
                result, = run_groups(operation, (*FLOWS, extra), POLICY, self.connect,
                                     project="crm", flow_id=CRM.table.id)
                self.assertNotEqual(result.status, "rejected")
                self.connect.assert_called_once_with(CRM.planning.postgres_conn_id)
                rejected, = run_groups(operation, (*FLOWS, extra), POLICY, self.connect,
                                       project="billing", flow_id=BILLING.table.id)
                self.assertEqual(rejected.status, "rejected")
                self.connect.assert_called_once()

    def test_retry_selects_only_one_group_including_disabled(self):
        for scope in (dict(postgres="analytics"), dict(flow_id=PAYMENTS.table.id)):
            self.connect.reset_mock()
            result, = run_groups("preview", FLOWS, POLICY, self.connect, project="billing", **scope)
            self.assertEqual((result.postgres, result.ok), ("analytics", False))
            self.assertNotIn("hidden-credentials", str(result))
            self.connect.assert_called_once_with(PAYMENTS.planning.postgres_conn_id)

    def test_missing_pglast(self):
        with patch.dict(sys.modules, {"pglast": None}):
            sys.modules.pop("etl.airflow_dags.ora_pg_etl.core.scripts.check_db", None)
            sys.modules.pop("etl.airflow_dags.ora_pg_etl.core.scripts.pushdown", None)
            result = run_groups("check", FLOWS, POLICY, self.connect, project="billing")
        self.assertEqual(len(result), 3)
        self.assertTrue(all(not r.ok and "pglast" in str(r.messages) for r in result))
        self.connect.assert_not_called()

    def test_import_release_without_source_or_airflow(self):
        with TemporaryDirectory() as tmp:
            scripts = Path(tmp) / "ora_pg_etl/core/scripts"
            scripts.mkdir(parents=True)
            for source in (ROOT / "etl/airflow_dags/ora_pg_etl/core/scripts").glob("*.py"):
                shutil.copyfile(source, scripts / source.name)
            subprocess.run([sys.executable, "-I", "-c", """
import sys
sys.path.insert(0, sys.argv[1])
sys.modules['etl'] = None
sys.modules['airflow'] = None
from ora_pg_etl.core.scripts import project_db, check_db, generate_ddl, apply_config, check
assert project_db.apply is apply_config.apply
""", tmp], cwd=tmp, check=True)
