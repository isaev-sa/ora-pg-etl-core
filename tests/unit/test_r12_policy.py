"""Р12.5. Форматы подключений, физическая БД и совместимость регистрации."""

from dataclasses import replace
from hashlib import sha256
import json
from pathlib import Path
from shutil import copytree
from tempfile import TemporaryDirectory
import unittest

import yaml

from etl.airflow_dags.ora_pg_etl.core import runtime
from etl.airflow_dags.ora_pg_etl.core.scripts import access_policy as access, project_config as config


DAGS = Path(__file__).resolve().parents[2] / "etl/airflow_dags"
LOGIN = "Р12 Оператор@STAGE"
DIGEST = sha256(LOGIN.encode("utf-8")).hexdigest()
def _parse(*rows):
    return access.parse_policy(json.dumps(rows).encode())


class Settings(unittest.TestCase):
    def setUp(self):
        temp = self.enterContext(TemporaryDirectory())
        self.root = copytree(DAGS, Path(temp) / "dags")
        self.directory = self.root / "billing/etl/config"
        self.path = self.directory / "envs/dev.yaml"
        self.dev = yaml.safe_load(self.path.read_bytes())
        self.policy = config.read_policy(self.root)

    def payments(self, settings):
        self.dev["postgres"]["analytics"] = settings
        self.path.write_text(yaml.safe_dump(self.dev), encoding="utf-8")
        rows = config.load_project("billing", "DEV", self.directory)
        return next(f for f in rows if f.table.id == "billing__payments")

    def test_strict_yaml(self):
        current = self.dev["postgres"]["analytics"]
        for field, value in (("role_mode", "single"), ("role_mode", "split"),
                             ("role_mode", "secret_marker"), ("admin_conn_id", "secret_marker"),
                             ("login_sha256", DIGEST), ("conn_id", "postgres://secret_marker")):
            with self.subTest(field=field), self.assertRaises(config.ConfigError) as exc:
                self.payments(dict(current, **{field: value}))
            for label in ("dev.yaml", field):
                self.assertIn(label, str(exc.exception))
            self.assertNotIn("secret_marker", str(exc.exception))

    def test_policy_mismatch_including_unused_alias(self):
        wrong = dict(conn_id="pg_wrong")
        flow = self.payments(wrong)
        with self.assertRaisesRegex(access.PolicyError, "подключение"):
            config.grant_for(self.policy, flow)
        billing, crm = config.projects(self.root, "DEV", self.policy)
        self.assertIn("подключение", str(billing.errors))
        self.assertEqual(len(billing.flows), 2)
        self.assertEqual(len(crm.flows), 3)
        self.path.write_text(yaml.safe_dump({"postgres": {"analytics": wrong}}))
        for path in (self.directory / "flows").glob("*.yaml"):
            path.unlink()
        billing, _ = config.projects(self.root, "DEV", self.policy)
        self.assertTrue(billing.errors)

    def test_connection_and_login_change_registration(self):
        rows = json.loads((DAGS / "ora_pg_etl/policy.json").read_bytes())
        rule = next(r for r in rows if r["env"] == "DEV" and r["postgres"] == "analytics")
        registrations = set()
        for row in (rule, dict(rule, login_sha256=DIGEST), dict(rule, conn_id="pg_other")):
            flow = self.payments(dict(conn_id=row["conn_id"]))
            registrations.add(runtime.candidate(flow, _parse(row)).registration)
        self.assertEqual(len(registrations), 3)


class Policy(unittest.TestCase):
    def setUp(self):
        rows = json.loads((DAGS / "ora_pg_etl/policy.json").read_bytes())
        self.crm, self.billing = (r for r in rows if r["env"] == "DEV" and r["postgres"] == "dwh")

    def test_omitted_routes_use_yaml_names(self):
        row = {k: v for k, v in self.crm.items() if k not in ("reads", "writes")}
        kwargs = dict(project="crm", postgres="dwh", env="DEV", conn_id=row["conn_id"],
                      flow_id="crm__export", direction="pg2oracle",
                      source="crm.results", target="oracle_crm.results")
        grant = access.authorize(_parse(row), **kwargs)
        self.assertEqual(grant.local_route(), {
            "mode": "current_fdw", "direction": "pg2oracle",
            "source": ["crm", "results"], "target": ["oracle_crm", "results"]})
        with self.assertRaises(access.PolicyError):
            access.authorize(_parse(dict(row, reads=[], writes=[])), **kwargs)
        with self.assertRaises(access.PolicyError):
            access.authorize(_parse(row), **dict(kwargs, target="billing.results"))

    def test_strict_fields_and_hash(self):
        for field in self.crm:
            with self.subTest(missing=field), self.assertRaises(access.PolicyError):
                _parse({k: v for k, v in self.crm.items() if k != field})
        for value in (DIGEST.upper(), "f" * 63, "g" * 64, 1, None):
            with self.subTest(value=value), self.assertRaisesRegex(access.PolicyError, "login_sha256"):
                _parse(dict(self.crm, login_sha256=value))

    def test_legacy_fields_identify_file_without_values(self):
        for field, value in (("role_mode", "single"), ("role_mode", "split"),
                             ("role_mode", "secret_marker"), ("admin_conn_id", "secret_marker"),
                             ("admin_sha256", "secret_marker"), ("runner_sha256", "secret_marker")):
            with TemporaryDirectory() as tmp:
                path = Path(tmp) / "policy.json"
                path.write_text(json.dumps([dict(self.crm, **{field: value})]))
                with self.subTest(field=field), self.assertRaisesRegex(access.PolicyError, "policy.json.*" + field) as exc:
                    access.load_policy(path)
                self.assertNotIn("secret_marker", str(exc.exception))

    def test_exact_login(self):
        rule, = _parse(dict(self.crm, login_sha256=DIGEST))
        facts = (*rule.identity, LOGIN, LOGIN)
        access.verify_session(rule, facts)
        for index in range(4):
            wrong = (*facts[:index], "other", *facts[index + 1:])
            with self.assertRaises(access.PolicyError):
                access.verify_session(rule, wrong)
        with self.assertRaises(access.PolicyError):
            access.verify_session(rule, (*rule.identity, LOGIN.lower(), LOGIN.lower()))

    def test_shared_database_and_aliases(self):
        for other in (self.billing, dict(self.crm, postgres="alias")):
            _parse(self.crm, other)
            for row in (dict(other, conn_id="pg_other"), dict(other, login_sha256=DIGEST),
                        dict(other, env="STAGE"), dict(other, database="other")):
                with self.subTest(project=row["project"]), self.assertRaises(access.PolicyError):
                    _parse(self.crm, row)
        _parse(self.crm, dict(self.billing, database="other", conn_id="pg_other", login_sha256=DIGEST))

    def test_schema_permissions_require_concrete_tables_and_exact_writes(self):
        broad, = self.crm["reads"]
        for invalid in (dict(self.crm, writes=[broad]), dict(self.crm, reads=[broad, broad]),
                        dict(self.crm, reads=[dict(broad, table="*")]),
                        dict(self.crm, reads=[dict(broad, schema="R10%")])):
            with self.assertRaises(access.PolicyError):
                _parse(invalid)
        rule, = _parse(self.crm)
        fact = access.Binding(("oracle_crm", "new"), "crm_read", "R10_CRM", "NEW")
        self.assertTrue(access.read_allowed(rule, fact))
        for change in (dict(relation=("foreign", "new")), dict(server="other"),
                       dict(schema="OTHER"), dict(table="(SELECT 1 FROM dual)")):
            self.assertFalse(access.read_allowed(rule, replace(fact, **change)))

    def test_shared_login_does_not_merge_permissions(self):
        policy = _parse(self.crm, self.billing)
        flow = config.load_project("crm", "DEV", DAGS / "crm/etl/config")[0]
        flow = replace(flow, table=replace(flow.table, source="filter_crm.clients"))
        grant = config.grant_for(policy, flow)
        with self.assertRaises(access.PolicyError):
            config.grant_for(policy, replace(flow, table=replace(flow.table, target="billing.clients")))
        with self.assertRaises(access.PolicyError):
            config.grant_for(policy, flow, "pg2oracle")
        crm = (access.Binding(("oracle_crm", "clients"), "crm_read", "R10_CRM", "CLIENTS"),)
        access.verify_catalog(grant, source=grant.source, target=grant.target, bindings=crm, view=True)
        for bindings in (policy[1].reads, crm + policy[1].reads):
            with self.assertRaisesRegex(access.PolicyError, "источник FDW"):
                access.verify_catalog(grant, source=grant.source, target=grant.target, bindings=bindings, view=True)
        output, = self.crm["writes"]
        for field in ("system", "pdb"):
            bad = dict(output, server=self.crm["reads"][0]["server"], **{field: "other"})
            with self.assertRaisesRegex(access.PolicyError, "назначение сервера"):
                _parse(dict(self.crm, writes=[bad]))
        alias = dict(self.crm, postgres="alias", writes=[dict(output, relation="oracle_crm.alias")])
        with self.assertRaisesRegex(access.PolicyError, "второй маршрут записи"):
            _parse(self.crm, alias)
