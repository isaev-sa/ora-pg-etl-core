"""Проверка сверки Р10 без импортов Airflow, драйвера БД и сети."""

from contextlib import nullcontext
from datetime import datetime
from hashlib import sha256
import json
import unittest
from unittest.mock import Mock, call, patch

from etl.airflow_dags.ora_pg_etl.core import reconcile as api


ENV = "DEV"
FLOW = "crm__export_results"
ATTEMPT = "a" * 32
START = "2026-12-16T08:00:00+00:00"
FLAG = dict(env=ENV, flow_id=FLOW, attempt_id=ATTEMPT, started_at=START,
            run_id="scheduled__" + START, try_number=2, reason="COMMIT не подтверждён")


class Reconcile(unittest.TestCase):
    def setUp(self):
        self.marker = self.enterContext(patch.object(api, "marker", return_value=FLAG))
        self.cursor = Mock()
        self.cursor.fetchone.side_effect = [("on",), (None, None)]
        self.session = Mock(return_value=nullcontext(self.cursor))

    def status(self):
        return api.reconcile_status(ENV, FLOW, read_session=self.session)

    def release(self, **kwargs):
        return api.reconcile_release(ENV, FLOW, **(dict(attempt_id=ATTEMPT, confirmed=True) | kwargs))

    def test_absent(self):
        self.marker.return_value = None
        self.assertEqual(self.status(), dict(status="absent", env=ENV, flow_id=FLOW))
        with self.assertRaisesRegex(api.ReconcileError, "absent"):
            self.release()
        self.session.assert_not_called()
        self.assertEqual(self.marker.call_args_list, [call(ENV, FLOW)] * 2)

    def test_unavailable(self):
        self.marker.side_effect = RuntimeError("private")
        for action in (self.status, self.release):
            with self.assertRaisesRegex(api.ReconcileError, "^metastore_unavailable$") as exc:
                action()
            self.assertTrue(exc.exception.__suppress_context__)
        self.session.assert_not_called()

    def test_corrupt(self):
        for field, value in (("started_at", "bad"), ("started_at", "2026-12-16"),
                             ("try_number", True), ("try_number", 0), ("env", "STAGE"),
                             ("run_id", None), ("run_id", "\ud800"), ("flow_id", "billing__clients"),
                             ("reason", "private"), ("attempt_id", 123), ("attempt_id", "")):
            self.marker.return_value = FLAG | {field: value}
            for action in (self.status, self.release):
                with self.subTest(field=field), self.assertRaisesRegex(api.ReconcileError, "^invalid_marker$"):
                    action()
        self.marker.side_effect = json.JSONDecodeError("bad", "private", 0)
        with self.assertRaisesRegex(api.ReconcileError, "^invalid_marker$"):
            self.status()
        self.session.assert_not_called()
        self.assertTrue(all(not item.kwargs for item in self.marker.call_args_list))

    def test_scope(self):
        for env, flow in (("dev", FLOW), ("OTHER", FLOW), (ENV, "__"), (ENV, "clients")):
            with self.assertRaisesRegex(api.ReconcileError, "invalid_scope"):
                api.reconcile_status(env, flow, read_session=self.session)
        self.marker.assert_not_called()

    def test_confirmation(self):
        for value in (None, False, 1, "true", [], {}):
            with self.assertRaisesRegex(api.ReconcileError, "confirmation_required"):
                self.release(confirmed=value)
        for value in (None, 1, "", ATTEMPT.upper(), ATTEMPT + " ", ATTEMPT + "\n"):
            with self.assertRaisesRegex(api.ReconcileError, "invalid_attempt"):
                self.release(attempt_id=value)
        self.marker.assert_not_called()

    def test_release(self):
        with self.assertRaisesRegex(api.ReconcileError, "attempt_mismatch"):
            self.release(attempt_id="b" * 32)
        self.marker.assert_called_once_with(ENV, FLOW)
        self.assertEqual(self.release(), dict(env=ENV, flow_id=FLOW, status="released", attempt_id=ATTEMPT))
        self.marker.assert_called_with(ENV, FLOW, release_attempt=ATTEMPT)

    def test_release_race_and_failure(self):
        for error, code in ((ValueError, "marker_changed"), (RuntimeError, "release_unconfirmed")):
            self.marker.side_effect = [FLAG, error("private")]
            with self.assertRaisesRegex(api.ReconcileError, "^" + code + "$"):
                self.release()
            self.marker.assert_called_with(ENV, FLOW, release_attempt=ATTEMPT)

    def test_read_only(self):
        self.cursor.fetchone.side_effect = [("off",)]
        with self.assertRaisesRegex(api.ReconcileError, "read_only_required"):
            self.status()
        self.cursor.execute.assert_called_once_with("SHOW transaction_read_only")
        self.session.side_effect = RuntimeError("private")
        with self.assertRaisesRegex(api.ReconcileError, "^diagnostics_unavailable$"):
            self.status()

    def test_no_confirmation_of_logging(self):
        records = [dict(status="unknown", pg_run_id=1, same_start=False),
                   dict(status="error", pg_run_id=2, same_start=True)]
        self.cursor.fetchone.side_effect = [("on",), (None, records)]
        result = self.status()
        self.assertEqual(result["airflow_run_id"], FLAG["run_id"])
        self.assertEqual(result["journal"], list(reversed(records)))
        self.assertIs(result["unknown_recorded"], False)
        start = datetime.fromisoformat(START)
        self.assertEqual(self.cursor.execute.call_args.args[1], (FLOW, start, FLOW, start, 21))
        self.marker.assert_called_once_with(ENV, FLOW)

    def test_redaction(self):
        self.marker.return_value = FLAG | dict(run_id="manual__private", text="private")
        result = self.status()
        self.assertEqual(result["airflow_run_id_sha256"], sha256(b"manual__private").hexdigest())
        self.assertIsNone(result["airflow_run_id"])
        self.assertEqual(result["journal"], [])
        self.assertNotIn("private", json.dumps(result))
