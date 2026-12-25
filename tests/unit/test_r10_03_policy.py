"""Автономные проверки двух этапов допуска к объектам проекта."""

from dataclasses import replace
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from etl.airflow_dags.ora_pg_etl.core.scripts.access_policy import (
    SESSION_SQL, PolicyError, authorize, load_policy, policy_destination, relation,
    verify_catalog, verify_retention, verify_session,
)


FILE = Path(__file__).resolve().parents[1] / "fixtures/r10/03/policy.json"


class PolicyTest(unittest.TestCase):
    def setUp(self):
        self.rules = load_policy(FILE)
        self.rows = json.loads(FILE.read_text())
        self.params = dict(project="crm", env="DEV", postgres="dwh", conn_id="pg_dwh_dev",
                           flow_id="crm__clients",
                           direction="oracle2pg", source="oracle_crm.clients", target="CRM.clients")

    def grant(self, **kwargs):
        return authorize(self.rules, **(self.params | kwargs))

    def parse(self, content=None):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "policy.json"
            path.write_text(json.dumps(self.rows) if content is None else content)
            return load_policy(path)

    def test_qualified(self):
        self.assertEqual(relation('"a.b"."c""D"'), ("a.b", 'c"D'))
        self.assertEqual(relation('ABCЯ.t'), ("abcЯ", "t"))
        for invalid in ("public", "a..b", '"".b', "a.b.c", "pg_temp.t", "etl.run_log"):
            with self.assertRaises(PolicyError):
                relation(invalid)

    def test_pair(self):
        crm, billing = self.rules[:2]
        self.assertEqual(crm.identity, billing.identity)
        self.assertEqual(crm.installation, self.rules[2].installation)
        self.assertNotEqual(crm.identity, self.rules[2].identity)
        self.assertNotEqual(crm.identity, self.rules[3].identity)
        self.assertEqual(crm.conn_id, billing.conn_id)
        facts = (*crm.identity, "airflow_fdw", "airflow_fdw")
        verify_session(crm, facts)
        for i in range(4):
            with self.assertRaises(PolicyError):
                verify_session(crm, (*facts[:i], "wrong", *facts[i+1:]))
        with self.assertRaises(PolicyError):
            verify_session(crm, None)

    def test_installation_is_postgres_system_identifier(self):
        self.assertIn("pg_catalog.pg_control_system()", SESSION_SQL)
        self.assertNotIn("shobj_description", SESSION_SQL)
        for value in (None, True, 7400000000000000001, "r10-dev-dwh", "0", "0123", "+123",
                      " 123", "123\n", "１２３", "9223372036854775808", "-9223372036854775809"):
            self.rows[0]["installation"] = value
            with self.subTest(value=value), self.assertRaisesRegex(PolicyError, "installation"):
                self.parse()

    def test_same_database_and_login_on_wrong_cluster(self):
        rule = self.rules[0]
        for cluster in (self.rules[3].installation, None, int(rule.installation)):
            with self.subTest(cluster=cluster), self.assertRaises(PolicyError):
                verify_session(rule, (cluster, rule.database, "airflow_fdw", "airflow_fdw"))

    def test_project_changes(self):
        for field, value in dict(conn_id="pg_analytics_dev",
                                 project="billing", flow_id="billing__clients", postgres="other",
                                 env="STAGE", source="billing.clients", target="billing.clients",
                                 direction="pg2oracle").items():
            with self.subTest(field=field), self.assertRaises(PolicyError):
                self.grant(**{field: value})

    def test_view(self):
        g = self.grant()
        verify_catalog(g, source=g.source, target=g.target, bindings=g.rule.reads)
        view = self.grant(source="filter_crm.clients")
        with self.assertRaises(PolicyError):
            verify_catalog(view, source=view.source, target=g.target, view=True,
                           bindings=g.rule.reads + self.rules[1].reads)
        self.rows[0]["sources"].append("oracle_billing")
        self.rows[0]["reads"].extend(self.rows[1]["reads"])
        allowed = self.parse()
        view = authorize(allowed, **(self.params | {"source": "filter_crm.clients"}))
        verify_catalog(view, source=view.source, target=g.target, view=True,
                       bindings=view.rule.reads)
        with self.assertRaises(PolicyError):
            verify_catalog(view, source=view.source, target=g.target, bindings=view.rule.reads)

    def test_write(self):
        g = self.grant(direction="pg2oracle", source="crm.results", target="oracle_crm.results")
        b, = g.rule.writes
        verify_catalog(g, source=g.source, target=g.target, bindings=[b])
        for facts in ([], [replace(b, table="OTHER")], [replace(b, server="other")],
                      [replace(b, schema="OTHER")], [*g.rule.reads, b]):
            with self.assertRaises(PolicyError):
                verify_catalog(g, source=g.source, target=g.target, bindings=facts)
        with self.assertRaises(PolicyError):
            verify_catalog(g, source=g.source, target=("other", "results"), bindings=[b])

    def test_alias(self):
        self.rows.append(dict(self.rows[0], postgres="alias"))
        self.parse()
        self.rows[-1]["writes"] = [dict(self.rows[0]["writes"][0], relation="oracle_crm.other")]
        with self.assertRaises(PolicyError):
            self.parse()

    def test_shared_server_permissions(self):
        crm = self.rows[0]
        crm["writes"][0]["server"] = "crm_read"
        policy = self.parse()
        read = authorize(policy, **self.params)
        write = dict(self.params, direction="pg2oracle", source="crm.results", target="oracle_crm.results")
        output = authorize(policy, **write)
        for grant, facts in ((read, read.rule.reads), (output, output.rule.writes)):
            verify_catalog(grant, source=grant.source, target=grant.target, bindings=facts)

        # SELECT на приёмнике для upsert сам по себе не разрешает импорт из него.
        back = dict(self.params, source="oracle_crm.results", target="crm.imported")
        source = authorize(policy, **back)
        with self.assertRaisesRegex(PolicyError, "источник FDW"):
            verify_catalog(source, source=source.source, target=source.target, bindings=source.rule.writes)
        with self.assertRaisesRegex(PolicyError, "направление"):
            authorize(policy, **dict(write, target="oracle_crm.clients"))

        crm["reads"].append(crm["writes"][0].copy())
        policy = self.parse()
        for params in (back, write):
            grant = authorize(policy, **params)
            verify_catalog(grant, source=grant.source, target=grant.target, bindings=grant.rule.writes)
        self.assertEqual(policy[0].destinations, (("crm_read", "xe_dev", "XEPDB1"),))
        crm["reads"][-1]["table"] = "OTHER"
        with self.assertRaisesRegex(PolicyError, "назначение foreign table"):
            self.parse()

    def test_shared_server_across_projects(self):
        output = self.rows[1]["writes"][0]
        output["server"] = "crm_read"
        self.parse()
        for key in ("pdb", "system"):
            with self.subTest(key=key), self.assertRaisesRegex(PolicyError, "назначение сервера"):
                self.rows[1]["writes"][0] = dict(output, **{key: "other"})
                self.parse()

    def test_unlabelled_permission_does_not_inherit_another_flows_labels(self):
        read = self.rows[0]["reads"][0]
        for key in ("system", "pdb"):
            del read[key]
        for other in (self.rows[1]["reads"][0], self.rows[0]["writes"][0]):
            other["server"] = read["server"]
            grant = authorize(self.parse(), **self.params)
            self.assertEqual(policy_destination(grant, grant.rule.reads[0]), ("crm_read", None, None))

    def test_unlabelled_second_write_route_is_ambiguous(self):
        first = self.rows[0]["writes"][0]
        other = self.rows[1]["writes"][0]
        other.update(schema=first["schema"], table=first["table"])
        for key in ("system", "pdb"):
            del other[key]
        with self.assertRaisesRegex(PolicyError, "второй маршрут записи"):
            self.parse()

    def test_shared_server_single_write_route(self):
        crm = self.rows[0]
        crm["writes"][0]["server"] = "crm_read"
        crm["writes"].append(dict(crm["writes"][0], relation="oracle_crm.other"))
        with self.assertRaisesRegex(PolicyError, "второй маршрут"):
            self.parse()

    def test_other_cluster(self):
        self.rows[3]["writes"][0]["system"] = "xe_dev"
        with self.assertRaisesRegex(PolicyError, "второй маршрут"):
            self.parse()

    def test_single_login_per_database(self):
        self.rows[1]["login_sha256"] = "0" * 64
        with self.assertRaisesRegex(PolicyError, "логин одной БД"):
            self.parse()

    def test_duplicate_key(self):
        text = json.dumps(self.rows).replace('"env": "DEV"', '"env": "PROD", "env": "DEV"', 1)
        with self.assertRaises(PolicyError):
            self.parse(text)

    def test_policy_errors(self):
        for text in ('[{"x":1,"x":2}]', "[]", "null", '[{"secret":"do-not-print"}]'):
            with self.assertRaises(PolicyError) as err:
                self.parse(text)
            self.assertNotIn("do-not-print", str(err.exception))
        del self.rows[0]["writes"][0]["system"]
        with self.assertRaises(PolicyError):
            self.parse()

    def test_retention(self):
        g = self.grant(retention=True)
        other = replace(g, rule=self.rules[1], flow_id="billing__clients")
        verify_retention([g, replace(other, retention=False)])
        verify_retention([g, replace(other, rule=self.rules[3])])
        with self.assertRaises(PolicyError):
            verify_retention([g, other])
