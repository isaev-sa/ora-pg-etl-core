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
SPLIT_ONLY = ("admin_conn_id", "runner_sha256", "admin_sha256")


def _single(row):
    return {k: v for k, v in row.items() if k not in SPLIT_ONLY} | {
        "role_mode": "single", "conn_id": "pg_shared", "login_sha256": DIGEST,
    }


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
        split = self.dev["postgres"]["analytics"]
        single = dict(role_mode="single", conn_id=split["conn_id"])
        for row in (
            {"conn_id": "runner"}, {"role_mode": "single"}, dict(split, role_mode="single"),
            dict(split, admin_conn_id=split["conn_id"]), dict(single, admin_conn_id=None),
            dict(single, admin_conn_id=single["conn_id"]), dict(single, login_sha256=DIGEST),
            dict(single, conn_id="postgres://secret_marker"),
            *(dict(split, role_mode=value) for value in (None, False, [], {}, "single ", "SPLIT", "secret_marker")),
        ):
            with self.subTest(fields=list(row)), self.assertRaises(config.ConfigError) as exc:
                self.payments(row)
            self.assertIn("billing__payments", str(exc.exception))
            self.assertNotIn("secret_marker", str(exc.exception))

    def test_policy_mismatch_including_unused_alias(self):
        single = dict(role_mode="single", conn_id="pg_analytics_dev")
        flow = self.payments(single)
        with self.assertRaisesRegex(access.PolicyError, "role_mode"):
            config.grant_for(self.policy, flow)
        billing, crm = config.projects(self.root, "DEV", self.policy)
        self.assertIn("role_mode", str(billing.errors))
        self.assertFalse(billing.flows)
        self.assertEqual(len(crm.flows), 3)
        # Без потоков и с тем же conn_id БД всё равно должна совпадать с политикой.
        self.path.write_text(yaml.safe_dump({"postgres": {"analytics": single}, "integrations": []}))
        (self.directory / "integrations.base.yaml").write_text("[]")
        billing, crm = config.projects(self.root, "DEV", self.policy)
        self.assertIn("role_mode", str(billing.errors))

    def test_split_030_fingerprint_and_single_changes(self):
        split = self.dev["postgres"]["analytics"]
        # Фактическое значение 0.3.0 до добавления role_mode в модель правила.
        old = "2629e511a364149fcf7bd449f64ad3976e8b7bb9768d74828d7b68c8a8e8d71f"
        rows = json.loads((DAGS / "ora_pg_etl/policy.json").read_bytes())
        rule = next(r for r in rows if r["env"] == "DEV" and r["postgres"] == "analytics")
        registrations = set()
        for settings in (split, dict(split, role_mode="split")):
            flow = self.payments(settings)
            for row in (rule, dict(rule, role_mode="split")):
                policy = _parse(row)
                # Восстанавливаем объект старого выпуска только для сравнения отпечатков.
                legacy = replace(policy[0], installation="r10-dev-analytics")
                self.assertEqual(runtime.candidate(flow, (legacy,)).registration, old)
                registrations.add(runtime.candidate(flow, policy).registration)
        self.assertEqual(len(registrations), 1)
        self.assertNotIn(old, registrations)
        single = _single(rule)
        with self.assertRaisesRegex(access.PolicyError, "role_mode"):
            config.grant_for(_parse(single), flow)
        for row in (single, dict(single, login_sha256="1" * 64), dict(single, conn_id="pg_other")):
            flow = self.payments(dict(role_mode="single", conn_id=row["conn_id"]))
            registrations.add(runtime.candidate(flow, _parse(row)).registration)
        self.assertEqual(len(registrations), 4)
        with self.assertRaises(access.PolicyError):
            config.grant_for(_parse(single), flow)


class Policy(unittest.TestCase):
    def setUp(self):
        rows = json.loads((DAGS / "ora_pg_etl/policy.json").read_bytes())
        self.crm, self.billing = (r for r in rows if r["env"] == "DEV" and r["postgres"] == "dwh")
        self.single = _single(self.crm)

    def test_strict_fields_and_hash(self):
        for row in (self.crm, self.single):
            for field in row:
                with self.subTest(missing=field), self.assertRaises(access.PolicyError):
                    _parse({k: v for k, v in row.items() if k != field})
        for row in (
            dict(self.crm, login_sha256=DIGEST), dict(self.crm, role_mode="single"),
            *(dict(self.single, **{k: None}) for k in SPLIT_ONLY),
            *(dict(self.single, role_mode=v) for v in ("split", "single ", [], None, True)),
            *(dict(self.single, login_sha256=v) for v in (DIGEST.upper(), "f" * 63, "g" * 64, 1, None)),
        ):
            with self.subTest(fields=list(row)), self.assertRaises(access.PolicyError):
                _parse(row)

    def test_exact_login_for_both_operations(self):
        rule, = _parse(self.single)
        self.assertEqual(rule.role_mode, "single")
        self.assertEqual(rule.admin_conn_id, rule.conn_id)
        for admin in (True, False):
            facts = (*rule.identity, LOGIN, LOGIN)
            access.verify_session(rule, facts, admin=admin)
            for index in range(4):
                wrong = (*facts[:index], "other", *facts[index + 1:])
                with self.assertRaises(access.PolicyError):
                    access.verify_session(rule, wrong, admin=admin)
            with self.assertRaises(access.PolicyError):
                access.verify_session(rule, (*rule.identity, LOGIN.lower(), LOGIN.lower()), admin=admin)

    def test_shared_database_and_aliases(self):
        self.assertNotEqual(self.crm["conn_id"], self.billing["conn_id"])
        _parse(self.crm, self.billing)
        for other in (self.billing, dict(self.crm, postgres="alias")):
            shared = _single(other)
            _parse(self.single, shared)
            for row in (other, dict(shared, conn_id="pg_other"), dict(shared, login_sha256="0" * 64),
                        dict(shared, env="STAGE"), dict(shared, database="other")):
                with self.subTest(project=row["project"]), self.assertRaises(access.PolicyError):
                    _parse(self.single, row)
        sibling = dict(self.billing, database="other")
        self.assertEqual(self.single["installation"], sibling["installation"])
        _parse(self.single, sibling)

    def test_split_rejects_same_login_even_with_distinct_connection_ids(self):
        pair = dict(self.crm, conn_id="pg_one", admin_conn_id="pg_two",
                    runner_sha256=DIGEST, admin_sha256=DIGEST)
        with self.assertRaisesRegex(access.PolicyError, "разделение ролей"):
            _parse(pair)
        with self.assertRaisesRegex(access.PolicyError, "назначение Connection"):
            _parse(dict(self.crm, conn_id=self.crm["admin_conn_id"]))

    def test_shared_login_does_not_merge_permissions(self):
        policy = _parse(self.single, _single(self.billing))
        flow = config.load_project("crm", "DEV", DAGS / "crm/etl/config")[0]
        flow = replace(flow, role_mode="single", admin_conn_id="pg_shared",
                       table=replace(flow.table, source="filter_crm.clients"),
                       planning=replace(flow.planning, postgres_conn_id="pg_shared"))
        grant = config.grant_for(policy, flow)
        with self.assertRaises(access.PolicyError):
            config.grant_for(policy, replace(flow, table=replace(flow.table, target="billing.clients")))
        with self.assertRaises(access.PolicyError):
            config.grant_for(policy, flow, "pg2oracle")
        crm = tuple(b for b in grant.rule.reads if b.relation == ("oracle_crm", "clients"))
        access.verify_catalog(grant, source=grant.source, target=grant.target, bindings=crm, view=True)
        for bindings in (policy[1].reads, crm + policy[1].reads):
            with self.assertRaisesRegex(access.PolicyError, "источник FDW"):
                access.verify_catalog(grant, source=grant.source, target=grant.target, bindings=bindings, view=True)
        output, = self.single["writes"]
        for field in ("system", "pdb"):
            bad = dict(output, server=self.single["reads"][0]["server"], **{field: "other"})
            with self.assertRaisesRegex(access.PolicyError, "назначение сервера"):
                _parse(dict(self.single, writes=[bad]))
        alias = dict(self.single, postgres="alias", writes=[dict(output, relation="oracle_crm.alias")])
        with self.assertRaisesRegex(access.PolicyError, "второй маршрут записи"):
            _parse(self.single, alias)
