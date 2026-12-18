"""Контракт административных групп без Docker, Airflow и подключений к БД."""

from dataclasses import replace
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import MagicMock, Mock, patch

from etl.airflow_dags.ora_pg_etl.core.scripts.access_policy import PolicyError, load_policy
from etl.airflow_dags.ora_pg_etl.core.scripts.apply_config import apply
from etl.airflow_dags.ora_pg_etl.core.scripts.config_db import DatabaseError, transaction
from etl.airflow_dags.ora_pg_etl.core.scripts.generate_ddl import generate_ddl
from etl.airflow_dags.ora_pg_etl.core.scripts.project_config import grant_for, load_project
from etl.airflow_dags.ora_pg_etl.core.scripts.project_db import read_session, run_groups

ROOT = Path(__file__).resolve().parents[2]
FIXTURES = ROOT / "tests/fixtures/r10"
POLICY = load_policy(FIXTURES / "03/policy.json")
FLOWS = tuple(f for name in ("crm", "billing")
              for f in load_project(name, "DEV", FIXTURES / "02/shared" / name / "etl/config"))
CRM, RESULTS, BILLING, PAYMENTS, BALANCES = FLOWS


class TestGroups(unittest.TestCase):
    def setUp(self):
        self.connect = Mock(side_effect=RuntimeError("hidden-credentials"))

    def test_denied_view_dependency_before_key_plan(self):
        from etl.airflow_dags.ora_pg_etl.core.scripts import config_db

        table = replace(CRM.table, delete_check_mode="by_key_period",
                        delete_check_col="updated_at", delete_check_interval="2 months")
        grant = grant_for(POLICY, CRM)
        cursor = MagicMock()
        cursor.fetchone.return_value = (dict(source=1, target=2, direction="oracle2pg"), True)
        cursor.fetchall.return_value = [(3, "unknown", "orders", "other", "OTHER", "ORDERS")]
        relations = [(1, config_db.sql.Identifier(*grant.source)), (2, config_db.sql.Identifier(*grant.target))]
        with patch.object(config_db, "_relation", side_effect=relations), self.assertRaises(PolicyError):
            config_db._project(cursor, table, [table.id], grant)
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
        with (patch.object(config_db, "_open_registration", return_value=(connection, "runner")),
              patch.object(config_db, "_verify"), patch.object(config_db, "assume_owner")):
            for rows in ([], [(False,)], [(None,)]):
                cursor.fetchall.return_value = rows
                with (self.assertRaisesRegex(DatabaseError, "проектная установка"),
                      transaction(connect=self.connect, rule=grant_for(POLICY, CRM).rule)):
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
                  patch.object(config_db, "_open_registration", return_value=(connection, "runner")),
                  patch.object(config_db, "_verify"), patch.object(config_db, "assume_owner"),
                  patch.object(apply_config, "_plan", return_value=({}, [CRM], ["applied"])),
                  patch.object(apply_config, "_write") as write):
                if failure in ("write", "rollback"):
                    write.side_effect = RuntimeError("private")
                result, = run_groups("apply", FLOWS, POLICY, self.connect,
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
            replace(PAYMENTS, admin_conn_id=CRM.admin_conn_id),
            replace(PAYMENTS, table=replace(PAYMENTS.table, target="crm.clients")),
            replace(PAYMENTS, env="STAGE"),
            replace(PAYMENTS, table=replace(PAYMENTS.table, id=CRM.table.id)),
        ):
            flows = tuple(wrong if f is PAYMENTS else f for f in FLOWS)
            result = run_groups("apply", flows, POLICY, self.connect, project="billing")
            self.assertEqual([(r.postgres, r.status) for r in result],
                             [("dwh", "rejected"), ("analytics", "rejected")])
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
        self.assertEqual(len(result), 2)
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
