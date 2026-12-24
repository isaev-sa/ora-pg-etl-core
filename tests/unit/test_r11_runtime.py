"""Раздельные версии регистрации и планирования, отказ при потере допуска."""

from route_fixture import demo_route

from dataclasses import asdict, replace
import json
from pathlib import Path
import unittest
from unittest.mock import Mock, patch

from etl.airflow_dags.ora_pg_etl.core import runtime


ROOT = Path(__file__).resolve().parents[2] / "etl/airflow_dags"


class Versions(unittest.TestCase):
    def setUp(self):
        with patch.object(runtime, "_environment", return_value="DEV"):
            self.snapshot = runtime.parse_projects(ROOT)
        self.flow = self.snapshot.flows[0]
        self.approved = replace(runtime.candidate(self.flow, self.snapshot.policy, demo_route(self.flow)), phase="ready")

    def test_schedule_only(self):
        flow = replace(self.flow, planning=replace(self.flow.planning, timezone="UTC"))
        new = runtime.candidate(flow, self.snapshot.policy, demo_route(flow))
        self.assertNotEqual(new.schedule, self.approved.schedule)
        self.assertEqual(new.registration, self.approved.registration)
        self.assertNotEqual(runtime.binding(self.snapshot, self.flow, self.approved),
                            runtime.binding(self.snapshot, flow, self.approved, require=True))

    def test_registration_or_generation(self):
        flow = replace(self.flow, table=replace(self.flow.table, safety_lag="6 minutes"))
        with self.assertRaises(runtime.ConfigError):
            runtime.binding(self.snapshot, flow, self.approved, require=True)
        for record in (None, replace(self.approved, phase="unknown")):
            with self.assertRaises(runtime.ConfigError):
                runtime.binding(self.snapshot, self.flow, record, require=True)
        new = replace(runtime.candidate(self.flow, self.snapshot.policy, demo_route(self.flow)), phase="ready")
        self.assertNotEqual(runtime.binding(self.snapshot, self.flow, self.approved),
                            runtime.binding(self.snapshot, self.flow, new))

    def test_change_period_strategy_requires_new_registration(self):
        flow = next(f for f in self.snapshot.flows if f.table.id == "crm__clients")
        table = replace(flow.table, key_cols=("id", "updated_at"), delete_check_mode="by_key_period",
                        delete_check_col="updated_at", delete_check_interval="1 month")
        batches = replace(flow, table=table)
        route = demo_route(flow)
        ready = replace(runtime.candidate(batches, self.snapshot.policy, route), phase="ready")
        ranged = replace(flow, table=replace(table, delete_check_strategy="range"))
        self.assertNotEqual(runtime.candidate(ranged, self.snapshot.policy, route).registration, ready.registration)
        with self.assertRaises(runtime.ConfigError):
            runtime.binding(self.snapshot, ranged, ready, require=True)

    def test_bulk_delete_changes_registration_and_default_preserves_legacy(self):
        flow = next(f for f in self.snapshot.flows if f.table.id == "crm__export_results")
        flow = replace(flow, table=replace(flow.table, profile="State-replace", write_mode="replace"))
        route = demo_route(flow)
        ready = replace(runtime.candidate(flow, self.snapshot.policy, route), phase="ready")
        with patch.object(runtime, "digest", wraps=runtime.digest) as digest:
            runtime.candidate(flow, self.snapshot.policy, route)
        serialized_table = digest.call_args_list[0].args[0][2]
        self.assertNotIn("oracle_bulk_delete", serialized_table)
        bulk = replace(flow, table=replace(flow.table, oracle_bulk_delete=True))
        self.assertNotEqual(runtime.candidate(bulk, self.snapshot.policy, route).registration, ready.registration)
        with self.assertRaises(runtime.ConfigError):
            runtime.binding(self.snapshot, bulk, ready, require=True)

    def test_change_remote_system_requires_new_confirmation(self):
        flow = next(f for f in self.snapshot.flows if f.table.id == "crm__export_results")
        before = runtime.candidate(flow, self.snapshot.policy, demo_route(flow))
        for field in ("system", "pdb"):
            raw = json.loads((ROOT / "ora_pg_etl/policy.json").read_bytes())
            crm = next(r for r in raw if r["project"] == "crm" and r["env"] == "DEV")
            crm["writes"][0][field] = "OTHER"
            policy = runtime.access.parse_policy(json.dumps(raw).encode())
            self.assertNotEqual(runtime.candidate(flow, policy, demo_route(flow)).registration, before.registration)
            self.assertEqual(runtime.candidate(self.flow, policy, demo_route(self.flow)).registration, self.approved.registration)

    def test_only_confirmed_permission_changes_registration(self):
        flow = next(f for f in self.snapshot.flows if f.table.id == "crm__clients")
        route = demo_route(flow)
        rule = runtime.config.grant_for(self.snapshot.policy, flow).rule
        approved = replace(runtime.candidate(flow, (rule,), route), phase="ready")
        snapshot = replace(self.snapshot, policy=(rule,))
        original = runtime.binding(snapshot, flow, approved, require=True)
        other = runtime.access.Binding(("oracle_crm", "other"), "crm_read", "R10_CRM", "OTHER")
        for changed in (replace(rule, reads=(other,), targets=rule.targets[::-1]),
                        replace(rule, read_schemas=(), reads=(other, runtime.access.Binding(
                            tuple(route["relation"]), route["server"], route["schema"], route["table"])))):
            self.assertEqual(runtime.binding(replace(snapshot, policy=(changed,)), flow, approved, require=True),
                             original)
        for changed in (replace(rule, read_schemas=(), reads=(other,)),
                        replace(rule, destinations=tuple((s, sys, "OTHER") for s, sys, pdb in rule.destinations))):
            with self.assertRaises(runtime.ConfigError):
                runtime.binding(replace(snapshot, policy=(changed,)), flow, approved, require=True)
        for field in ("endpoint", "oid", "server_oid", "source_oid", "target_oid"):
            self.assertNotEqual(runtime.candidate(flow, (rule,), route | {field: "changed"}).registration,
                                approved.registration)

    def test_live_route_required_under_lock(self):
        cursor = Mock()
        route = runtime.Route(self.flow, None, None, self.approved.route)
        for result in (None, (None,), (False,)):
            cursor.fetchone.return_value = result
            with self.assertRaises(runtime.ConfigError):
                runtime.verify_registered_route(cursor, route)
        cursor.fetchone.return_value = (True,)
        runtime.verify_registered_route(cursor, route)
        query, (expected, key) = cursor.execute.call_args.args
        self.assertIn("etl.flow_route", query)
        self.assertEqual((expected.adapted, key), (self.approved.route, self.flow.table.id))

    def test_foreign_dag_does_not_prevent_revocation(self):
        model = Mock(fileloc="/other/dag.py", is_paused=False)
        for phase in ("blocked", "removed"):
            runtime._pause(model, replace(self.approved, phase=phase))
        with self.assertRaises(runtime.ConfigError):
            runtime._pause(model, self.approved)
        self.assertFalse(model.is_paused)
        project = self.approved.project
        model.fileloc = ROOT / project / "etl" / f"dag_{project}_etl.py"
        runtime._pause(model, self.approved)
        self.assertTrue(model.is_paused)

    def test_no_lock_no_call(self):
        cursor = Mock()
        cursor.fetchone.return_value = (False,)
        with self.assertRaises(runtime.ConfigError):
            runtime.lock_runner(cursor, "crm__clients")
        self.assertIn("pg_try_advisory_lock_shared", cursor.execute.call_args.args[0])

    def test_damaged_confirmation(self):
        for field in ("phase", "generation", "database", "schedule", "registration"):
            damaged = replace(self.approved, **{field: "invalid"})
            row = Mock(key=damaged.key, val=json.dumps(asdict(damaged)))
            with self.subTest(field=field), self.assertRaises(runtime.ConfigError):
                runtime._decode(row, damaged.env)
