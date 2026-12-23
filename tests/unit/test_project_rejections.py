"""Отказы до сеанса ETL. Разбор настоящего YAML и оба служебных журнала."""

from contextlib import nullcontext, redirect_stderr, redirect_stdout
from dataclasses import replace
from io import StringIO
import json
from pathlib import Path
from shutil import copytree
from tempfile import TemporaryDirectory
import traceback
import unittest
from unittest.mock import patch

import yaml

from etl.airflow_dags.ora_pg_etl.core import admin, runtime, sync
from etl.airflow_dags.ora_pg_etl.core.scripts import access_policy, check_db, project_config, project_db


DAGS = Path(__file__).resolve().parents[2] / "etl/airflow_dags"
MARKER = "PRIVATE_TEST_VALUE"


class ProjectRejections(unittest.TestCase):
    def setUp(self):
        self.root = copytree(DAGS, Path(self.enterContext(TemporaryDirectory())) / "dags")
        self.enterContext(patch.object(runtime, "__file__", str(self.root / "ora_pg_etl/core/runtime.py")))
        self.enterContext(patch.object(runtime, "_environment", return_value="DEV"))
        self.enterContext(patch.object(sync, "_writer", nullcontext))
        self.enterContext(patch.object(sync, "marker", return_value=None))
        self.enterContext(patch.object(sync, "_running", return_value=False))
        self.connect = self.enterContext(patch.object(admin, "_connect", side_effect=RuntimeError(MARKER)))
        self.metadata = self.enterContext(patch.object(runtime, "_metadata"))
        self.original = runtime.parse_projects(self.root)
        self.ready = {f.table.id: replace(runtime.candidate(f, self.original.policy), phase="ready")
                      for f in self.original.flows}
        self.records = self.ready.copy()
        self.enterContext(patch.object(runtime, "records", side_effect=lambda env, **kw:
                                       self.records if env == "DEV" else {}))
        self.enterContext(patch.object(runtime, "transition", self.transition))
        self.crm = self.root / "crm/etl/config/integrations.base.yaml"
        self.billing = self.root / "billing/etl/config/integrations.base.yaml"

    def transition(self, pairs, *, pause=True):
        for old, new in pairs:
            self.assertTrue(pause)
            self.assertEqual(old, self.records[new.flow_id])
            self.records[new.flow_id] = new

    def invoke(self, operation, project="crm", *, success=False):
        automatic = operation == "sync"
        task = "sync" if automatic else "admin"
        prefix = f"ETL_{task.upper()} "
        run = runtime.Run("run", "scheduled", {}) if automatic else runtime.Run(
            "run", "manual", dict(operation=operation, project=project))
        output = StringIO()
        with redirect_stdout(output), redirect_stderr(output):
            snapshot = runtime.parse_projects(self.root)
            self.metadata.return_value = run, {task: snapshot.binding.task_display_name(task)}
            try:
                (sync if automatic else admin)._run(self.root, "run")
            except (runtime.ConfigError if automatic else admin._Rejected):
                if success:
                    raise
                traceback.print_exc()
            else:
                self.assertTrue(success, "Задача не сообщила об отказе")
        self.connect.assert_not_called()
        text = output.getvalue()
        for forbidden in (MARKER, "pg_crm_dev", "pg_analytics_dev", "oracle_crm.", "crm_read"):
            self.assertNotIn(forbidden, text)
        return [json.loads(line.removeprefix(prefix)) for line in text.splitlines() if line.startswith(prefix)]

    def test_conflicts_and_denied_flow(self):
        rows = yaml.safe_load(self.crm.read_text())
        clients, _, products = rows
        for base, changes, stage, advice in (
            (clients, {}, "retention", "Оставьте одного владельца"),
            (products, dict(target=clients["target"], profile="State-replace", key_cols=None),
             "retention", "несовместимая цель retention"),
            (products, dict(delete_check_mode="by_key_full"), "delete_check", "для сверки удалений выделите"),
            (products, dict(profile="History-generation", key_cols=None), "target", "для History-generation выделите"),
            (products, dict(target=f"{MARKER}.demo"), "policy", "Сверьте направление"),
        ):
            with self.subTest(advice=advice):
                self.records = self.ready.copy()
                other = dict(base, id="crm__other", enabled=False, **changes)
                self.crm.write_text(yaml.safe_dump(rows + [other]))
                billing, crm = runtime.parse_projects(self.root).projects
                self.assertEqual((billing, crm.flows), (self.original.projects[0], ()))
                self.assertTrue(crm.errors)
                expected = ["crm__other"]
                if stage != "policy":
                    expected.insert(0, "crm__clients" if stage == "retention" else "crm__products")
                flows = project_config.load_project("crm", "DEV", self.crm.parent)
                for operation in ("preview", "apply", "check", "sync"):
                    report, *rest = self.invoke(operation)
                    status = "failed" if operation == "sync" else "unavailable"
                    self.assertEqual((report["project"], report["postgres"], report["status"]), ("crm", "dwh", status))
                    messages = report["messages"]
                    self.assertEqual([m.split(" — ")[0] for m in messages], expected)
                    for line in messages:
                        self.assertIn(f" — {operation} / {stage} — ", line)
                        self.assertIn(advice, line)
                    if operation == "sync":
                        self.assertEqual([(r["project"], r["postgres"], r["status"]) for r in rest],
                                         [("billing", "dwh", "ok"), ("billing", "analytics", "ok")])
                    else:
                        self.assertFalse(rest)
                        self.assertEqual(self.records, self.ready)
                        result, = project_db.run_groups(operation, flows, self.original.policy, self.connect,
                                                        project="crm")
                        self.assertEqual(result, project_db.GroupResult("dwh", "rejected", tuple(messages)))
                for key, previous in self.ready.items():
                    self.assertEqual(self.records[key], replace(previous, phase="blocked")
                                     if previous.project == "crm" else previous)

    def test_policy_exception_and_recovery(self):
        authorize = access_policy.authorize

        def deny(policy, **kwargs):
            if kwargs["flow_id"] == "crm__products":
                raise access_policy.PolicyError(MARKER)
            return authorize(policy, **kwargs)

        with patch.object(access_policy, "authorize", side_effect=deny):
            rejected, ok = self.invoke("validate", "billing", success=True)
            self.assertEqual((ok["project"], ok["status"]), ("billing", "ok"))
            self.assertIn("crm__products — validate / policy", rejected["messages"][0])
            self.invoke("sync")
            self.assertEqual(self.records["crm__products"].phase, "blocked")
        ids = {key for key in self.ready if key.startswith("crm__")}
        with (patch.object(project_db, "apply", return_value=()) as apply,
              patch.object(check_db, "check_registered", return_value={key: () for key in ids}) as check):
            reports = self.invoke("sync", success=True)
        self.assertEqual([r["status"] for r in reports], ["ok", "ok", "committed"])
        for operation in (apply, check):
            operation.assert_called_once()
            self.assertEqual({t.id for t in operation.call_args.args[0]}, ids)
        for key in ids:
            self.assertEqual(self.records[key].phase, "ready")
            self.assertNotEqual(self.records[key].generation, self.ready[key].generation)

    def test_multiple_groups_and_independent_project(self):
        rows = yaml.safe_load(self.billing.read_text())
        rows[0]["target"] = f"{MARKER}.a"
        rows[1]["target"] = f"{MARKER}.b"
        self.billing.write_text(yaml.safe_dump(rows))
        for op in ("preview", "sync"):
            dwh, analytics, *rest = self.invoke(op, "billing")
            for report, db, key in ((dwh, "dwh", "billing__clients"), (analytics, "analytics", "billing__payments")):
                self.assertEqual((report["project"], report["postgres"]), ("billing", db))
                line, = report["messages"]
                self.assertTrue(line.startswith(f"{key} — {op} / policy — "))
            if op == "sync":
                crm, = rest
                self.assertEqual((crm["project"], crm["status"]), ("crm", "ok"))
                self.assertNotIn("policy", str(crm))

    def test_connection_policy_and_untrusted_alias(self):
        path = self.billing.parent / "envs/dev.yaml"
        document = yaml.safe_load(path.read_text())
        document["postgres"]["analytics"]["admin_conn_id"] = MARKER
        for db in ("analytics", "metadata"):
            if db == "metadata":
                document["postgres"][MARKER] = document["postgres"].pop("analytics")
                payments, = [r for r in document["integrations"] if r["id"] == "billing__payments"]
                payments["postgres"] = MARKER
            path.write_text(yaml.safe_dump(document))
            flows = project_config.load_project("billing", "DEV", self.billing.parent)
            for op in ("preview", "apply", "check", "sync"):
                error, *_ = self.invoke(op, "billing")
                self.assertEqual(error["postgres"], db)
                message, = error["messages"]
                self.assertIn(f"billing__payments — {op} / policy — политика не подтверждает подключение", message)
                if op != "sync":
                    dwh, rejected = project_db.run_groups(op, flows, self.original.policy, self.connect,
                                                          project="billing")
                    self.assertEqual(rejected, project_db.GroupResult(db, "rejected", (message,)))
                    self.assertEqual((dwh.postgres, dwh.status, dwh.failed_ids), ("dwh", "rejected", ()))
                    line, = dwh.messages
                    self.assertTrue(line.startswith(f"группа — {op} / policy — операция отклонена"))
                    self.assertNotIn(MARKER, repr((dwh, rejected)))
                    self.connect.assert_not_called()

    def test_same_target_across_project_aliases(self):
        path = self.root / "ora_pg_etl/policy.json"
        rules = json.loads(path.read_text())
        rule, = [r for r in rules if (r["project"], r["env"], r["postgres"]) == ("billing", "DEV", "dwh")]
        rule["postgres"] = "warehouse"
        rule["targets"].extend(["crm", MARKER])
        path.write_text(json.dumps(rules))
        env = self.billing.parent / "envs/dev.yaml"
        env.write_text(env.read_text().replace("dwh:", "warehouse:"))
        rows = yaml.safe_load(self.billing.read_text().replace("postgres: dwh", "postgres: warehouse"))
        rows[0].update(target='CRM."products"', delete_check_mode="by_key_period",
                       delete_check_col="updated_at", delete_check_interval="3 days")
        self.billing.write_text(yaml.safe_dump(rows))
        for operation in ("preview", "sync"):
            billing, crm = self.invoke(operation)
            for report, name, db, key in ((billing, "billing", "warehouse", "billing__clients"),
                                          (crm, "crm", "dwh", "crm__products")):
                self.assertEqual((report["project"], report["postgres"]), (name, db))
                line, = report["messages"]
                self.assertTrue(line.startswith(f"{key} — {operation} / delete_check — "))
                self.assertIn("выделите отдельный приёмник", line)

    def test_unknown_yaml_error_is_group_only(self):
        self.crm.write_text(f"- id: crm__clients\n  {MARKER}: 'несколько владельцев retention'\n")
        for op in ("check", "sync"):
            report, *_ = self.invoke(op)
            self.assertEqual(report["postgres"], "metadata")
            line, = report["messages"]
            self.assertTrue(line.startswith(f"группа — {op} / policy — "))
            self.assertNotIn("retention", line)

    def test_run_groups_does_not_blame_an_unrelated_database(self):
        clients, payments, export = self.original.projects[0].flows
        other = replace(clients, dag_id="billing_load_new", table=replace(
            clients.table, id="billing__new", delete_check_mode="by_key_full"))
        for wrong, expected in ((other, "delete_check"),
                                (replace(other, table=replace(other.table, target=f"{MARKER}.t")), "policy")):
            dwh, analytics = project_db.run_groups("check", (clients, payments, export, wrong),
                                                  self.original.policy, self.connect, project="billing")
            self.assertTrue(all(r.status == "rejected" and not r.failed_ids for r in (dwh, analytics)))
            self.assertIn(f"billing__new — check / {expected}", str(dwh.messages))
            self.assertNotIn(export.table.id, str(dwh.messages))
            self.assertNotIn(MARKER, str(dwh))
            line, = analytics.messages
            self.assertTrue(line.startswith("группа — check / policy — операция отклонена"))
            self.assertNotIn("billing__", line)
        invalid = replace(clients, postgres=MARKER, table=replace(clients.table, id=f"billing__{MARKER} !"))
        rejected, = project_db.run_groups("apply", [invalid], self.original.policy, self.connect, project="billing")
        self.assertNotIn(MARKER, str(rejected))
        self.assertEqual(rejected.postgres, "metadata")
        self.assertTrue(rejected.messages[0].startswith("группа — apply / policy"))
        self.connect.assert_not_called()

    def test_mixed_environments_confirm_only_the_selected_group(self):
        clients, _, _ = self.original.projects[0].flows
        _, _, export = project_config.load_project("billing", "STAGE", self.billing.parent)
        rule, = [r for r in self.original.policy
                 if (r.project, r.env, r.postgres) == ("billing", "STAGE", "dwh")]
        policy = (replace(rule, postgres="stage_only"),)
        dev = replace(clients, postgres="stage_only")
        stage = replace(export, postgres="stage_only")
        for flows in ((dev, stage), (stage, dev)):
            for selection, expected in ((dict(flow_id=dev.table.id), "metadata"),
                                        (dict(ids={stage.table.id}), "stage_only"),
                                        ({}, "metadata")):
                with self.subTest(first=flows[0].env, selection=selection):
                    report, = project_db.run_groups("check", flows, policy, self.connect,
                                                    project="billing", **selection)
                    line, = report.messages
                    self.assertTrue(line.startswith("группа — check / policy — проверьте правила"))
                    self.assertEqual(report, project_db.GroupResult(expected, "rejected", (line,)))
        self.connect.assert_not_called()

    def test_names_and_empty_policy_before_opening_sessions(self):
        clients, payments, _ = self.original.projects[0].flows
        flows = [replace(f, dag_id=MARKER) for f in (clients, payments)]
        results = project_db.run_groups("preview", flows, self.original.policy, self.connect, project="billing")
        self.assertNotIn(MARKER, str(results))
        self.assertEqual(len(results), 2)
        for flow, report in zip(flows, results):
            line, = report.messages
            self.assertTrue(line.startswith(f"{flow.table.id} — preview / policy — совпадение имён"))
            self.assertEqual(report, project_db.GroupResult(flow.postgres, "rejected", (line,)))
        report, = project_db.run_groups("apply", [clients], (), self.connect, project="billing")
        line, = report.messages
        self.assertTrue(line.startswith("группа — apply / policy — проверьте правила"))
        self.assertEqual(report, project_db.GroupResult("metadata", "rejected", (line,)))
        self.connect.assert_not_called()
