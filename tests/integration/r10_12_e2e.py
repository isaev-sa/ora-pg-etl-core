"""Р10.12. Серии в порядке протокола, только выделенный multi-стенд на новых томах."""

from contextlib import contextmanager
import json
import sys

from r10_04_lab import execute, oracle, pg, snapshot
from r10_12_lab import (ADMIN, BALANCES, BILL, CLEAN, CRM, OUT, PAYMENTS, PEER, REMOTE, RESULTS,
                        check_context, meta, mount, wait)
from r10_12_runs import admin, fault, finish, logs, manual, markers, output, pause, queue, state


def _variable(value):
    if value:
        execute("airflow", "airflow", "variables", "set", "environment", value)
    else:
        execute("airflow", "airflow", "variables", "delete", "environment")


def _serialized(env="DEV", *, extended=False, partial=False):
    times = {
        ADMIN: None, CLEAN: "0 3 * * *", RESULTS: "0 6 * * *", BALANCES: "0 6 * * *",
        CRM: {"DEV": "0 9 * * *", "STAGE": "0 */3 * * *", "PROD": "*/15 * * * *"}[env],
        BILL: "0 10 * * *" if env == "DEV" else "0 2 * * *",
    }
    if env != "DEV" or extended or partial:
        times[PAYMENTS] = "*/5 * * * *" if env == "PROD" else "0 * * * *"
    if extended:
        times[PEER] = "0 * * * *"
    if partial:
        del times[CRM], times[RESULTS]
    start = meta("SELECT clock_timestamp()")

    def ready():
        rows = meta(f"""
            SELECT json_build_array(d.dag_id, d.is_paused,
                       s.data->'dag'->'timetable'->'__var'->>'expression',
                       s.data->'dag'->'timetable'->'__var'->>'timezone',
                       s.data->'dag'->'tasks'->0->>'_task_display_property_value',
                       d.last_parsed_time > '{start}')
            FROM dag d LEFT JOIN serialized_dag s USING(dag_id)
            WHERE d.is_active AND d.fileloc LIKE '{REMOTE}/%' ORDER BY d.dag_id
        """)
        records = [json.loads(line) for line in rows.splitlines()]
        return (records and {r[0]: r[2] for r in records} == times
                and all(pause and fresh and (name == ADMIN or zone == "Europe/Moscow")
                        and label and f"[{env} " in label for name, pause, _, zone, label, fresh in records)
                and not meta("SELECT filename FROM import_error"))

    wait(ready, 210)
    print(env, times, "paused, 0 errors")


def _reject(dag, run):
    old = meta(f"SELECT task_display_name FROM task_instance WHERE dag_id='{dag}' AND run_id='{run}'")
    before = snapshot(), markers()
    pause([dag], False)
    trace, = finish(dag, run, "failed")
    assert old.startswith("load [DEV ") and trace["display"] != old and not trace["events"]
    assert before == (snapshot(), markers())
    _message(dag, run, "load", "не совпадает с исходным DagRun")


def _message(dag, run, task, text):
    path = f"logs/dag_id={dag}/run_id={run}/task_id={task}/attempt=1.log"
    execute("airflow", "grep", "-Fq", text, path)


def environments():
    """Проверяет среду, отказы импорта и первоначальную привязку DagRun."""
    assert not meta("SELECT dag_id FROM dag_run")
    _serialized()
    _variable("STAGE")
    _serialized("STAGE")
    _variable("PROD")
    _serialized("PROD")
    for value, expected in (("INVALID", "должна быть"), (None, "недоступна")):
        _variable(value)
        wait(lambda: meta(f"SELECT count(*) FROM import_error WHERE stacktrace LIKE '%{expected}%'") == "7")
        print("7 import errors", value)
    _variable("DEV")
    _serialized()
    dev = OUT / "shared/dags/crm/etl/config/envs/dev.yaml"
    backup = dev.with_suffix(".missing")
    dev.rename(backup)
    try:
        wait(lambda: meta("SELECT count(*) FROM import_error WHERE stacktrace LIKE '%dev.yaml%'") == "2")
        print("2 import errors, missing selected dev.yaml")
    finally:
        backup.rename(dev)
    _serialized()
    run = queue(CRM)
    _variable("PROD")
    _serialized("PROD")
    _reject(CRM, run)
    _variable("DEV")
    _serialized()
    run = queue(CRM)
    mount("changed")
    _serialized()
    _reject(CRM, run)
    mount("shared")
    _serialized()


@contextmanager
def temporary(db, start, end):
    """Устанавливает и убирает временную фикстуру отдельными транзакциями."""
    pg(db, "BEGIN; " + start + " COMMIT;")
    try:
        yield
    finally:
        pg(db, "BEGIN; " + end + " COMMIT;")


def _identity():
    code = """
import sys
from importlib.metadata import version
from contextlib import closing
from airflow.configuration import conf
from airflow.models import Variable
from airflow.providers.postgres.hooks.postgres import PostgresHook
from ora_pg_etl.core.scripts import access_policy
from ora_pg_etl.core.scripts.catalog import Catalog
assert Variable.get("environment") == "DEV" and conf.get("core","executor") == "LocalExecutor"
assert version("apache-airflow") == "2.9.3" and sys.version_info[:2] == (3,11)
names = ["apache-airflow","apache-airflow-providers-postgres","psycopg2-binary","PyYAML","croniter"]
if "/admin/" in sys.executable:
    names.append("pglast")
print(sys.version.split()[0], "LocalExecutor", {name:version(name) for name in names})
for rule in Catalog.open("/opt/airflow/dags/release").verify():
    if rule.env == "DEV":
        for admin, name in enumerate((rule.conn_id, rule.admin_conn_id)):
            with closing(PostgresHook(postgres_conn_id=name).get_conn()) as conn, conn.cursor() as cur:
                cur.execute(access_policy.SESSION_SQL)
                facts = cur.fetchone()
                print(rule.project, facts)
                access_policy.verify_session(rule, facts, admin=bool(admin))
"""
    for python in ("python", "/opt/airflow/admin/bin/python"):
        print(execute("airflow", "env", "AIRFLOW__LOGGING__LOGGING_LEVEL=CRITICAL", python, "-B", "-", sql=code))


def _config(db):
    return pg(db, """SELECT id,enabled,xmin FROM etl.table_config ORDER BY id;
        SELECT id,server_name,remote_schema,remote_table,xmin FROM etl.oracle_bindings ORDER BY id;""")


def _alias():
    return temporary("dwh", """
        ALTER FOREIGN TABLE oracle_billing.balances OPTIONS (SET schema 'R10_CRM', SET table 'RESULTS');
    """, """
        ALTER FOREIGN TABLE oracle_billing.balances OPTIONS (SET schema 'R10_BILLING', SET table 'BALANCES');
    """)


def registration():
    """Проверяет операции администратора, частичный отказ и повтор одной группы."""
    _identity()
    before = snapshot()
    assert not _config("dwh") and not _config("analytics")
    admin("billing", "validate", ["ok"])
    ddl, = admin("billing", "generate_ddl", ["ok"], flow_id="billing__payments")
    assert ddl["messages"][0].startswith('CREATE TABLE "billing"."payments"')
    admin("crm", "preview", ["ok"])
    admin("billing", "preview", ["ok", "ok"])
    assert before == snapshot()
    with temporary("dwh", "ALTER ROLE r10_crm_admin IN DATABASE dwh SET role=etl_owner;",
                   "ALTER ROLE r10_crm_admin IN DATABASE dwh RESET role;"):
        admin("crm", "preview", ["failed"])
    assert before == snapshot()
    admin("crm", "apply", ["committed"])
    with temporary("analytics", "ALTER TABLE etl.table_config ADD CONSTRAINT stop12 CHECK(enabled);",
                   "ALTER TABLE etl.table_config DROP CONSTRAINT stop12;"):
        admin("billing", "apply", ["committed", "rolled_back"])
    first = _config("dwh")
    assert len(first.splitlines()) == 6 and not _config("analytics")
    print("partial", first)
    admin("billing", "check", ["failed"], postgres="analytics")
    admin("billing", "preview", ["ok"], postgres="analytics")
    admin("billing", "apply", ["committed"], postgres="analytics")
    other = _config("analytics")
    assert first == _config("dwh") and other.startswith("billing__payments|f|")
    for project, count in (("crm", 1), ("billing", 2)):
        groups = admin(project, "apply", ["committed"] * count)
        assert all("без изменений" in msg for group in groups for msg in group["messages"])
        for group in admin(project, "check", ["ok"] * count):
            assert any("pushdown подтверждён" in msg for msg in group["messages"])
    with _alias():
        admin("billing", "apply", ["rolled_back"], postgres="dwh")
    assert first == _config("dwh") and other == _config("analytics")
    print("unchanged", first, other)
    mount("shared", schedule=True)


def _pair(project, table, key="id"):
    local = pg("analytics" if table == "payments" else "dwh", f"""
        SELECT {key},label,to_char(updated_at,'YYYY-MM-DD HH24:MI:SS')
        FROM {project}.{table} ORDER BY {key}
    """)
    remote = oracle(f"""
        SELECT {key} || '|' || label || '|' || to_char(updated_at,'YYYY-MM-DD HH24:MI:SS')
        FROM r10_{project}.{table} ORDER BY {key};
    """)
    return local, remote


def _compare(project, table, ids, key="id"):
    local, remote = _pair(project, table, key)
    print(project, table, "matched", local)
    assert local == remote and [int(row.split("|")[0]) for row in local.splitlines()] == ids


def scheduled():
    """Ждёт плановые запуски двух именованных clients и перенос в обе стороны."""
    _serialized()
    assert not logs() and not logs("analytics") and not state()
    for project in ("crm", "billing"):
        assert not _pair(project, "clients")[0] and _pair(project, "clients")[1]
    for project, table in (("crm", "results"), ("billing", "balances")):
        assert _pair(project, table)[0] and not _pair(project, table)[1]
    # CronTriggerTimetable при первом включении может выбрать предыдущую точку.
    expected = meta(f"""
        SELECT dag_id,next_dagrun FROM dag WHERE dag_id IN ('{CRM}','{BILL}') ORDER BY 1
    """)
    print("slots UTC", expected)
    pause([CRM, BILL], False)
    for dag in (CRM, BILL):
        run = wait(lambda: meta(f"SELECT run_id FROM dag_run WHERE dag_id='{dag}' AND run_type='scheduled'"))
        rec, = finish(dag, run)
        assert rec["events"] == [["dwh", "r10_" + dag.split("_")[0]], "etl.load"]
    assert expected == meta("SELECT dag_id,execution_date FROM dag_run WHERE run_type='scheduled' ORDER BY 1")
    _compare("crm", "clients", [1, 2])
    _compare("billing", "clients", [11, 12])
    records = logs()
    assert sorted(r[1:] for r in records) == [
        [name, "ok", 2, 0, 0, 0] for name in ("billing__clients", "crm__clients")]
    assert "2026-01-02" in state()
    mount("shared")
    _serialized()
    for dag, project, table, ids in ((RESULTS, "crm", "results", [31, 32]),
                                     (BALANCES, "billing", "balances", [41, 42])):
        rec, = manual(dag, conf={"direction": "pg2oracle", "load_mode": "full", "delete_check": "none"})
        assert rec["events"] == [["dwh", "r10_" + project], "etl.load"]
        assert logs()[-1][1:] == [dag.replace("_load_", "__"), "ok", 2, 0, 0, 0]
        _compare(project, table, ids)
    assert pg("dwh", """SELECT count(*) FROM etl.table_state s
        JOIN etl.run_log l ON s.id=l.id AND s.last_run_id=l.run_id WHERE l.status='ok'""") == "4"


def _plan(db, flow):
    sql = pg(db, f"""
        SET ROLE etl_owner;
        SELECT 'EXPLAIN (FORMAT JSON) SELECT ' || etl.load_columns(c) || ' FROM ' ||
               c.source::text || etl.delta_predicate(c, s.last_watermark)
        FROM etl.table_config c JOIN etl.table_state s USING(id) WHERE c.id='{flow}'
    """)
    assert sql.startswith("EXPLAIN")
    plan = json.loads(pg(db, "SET ROLE etl_owner;" + sql))[0]["Plan"]
    query = plan["Oracle query"]
    assert " WHERE " in query and "UPDATED_AT" in query.split(" WHERE ")[1].upper()
    if flow == "crm__peer":
        assert '"ID"' in query.split(" WHERE ")[1].upper()
    print("pushdown", db, flow, query)


def extended():
    """Регистрирует YAML-соседа CRM и включает платежи. Сверяет дельту и фильтр."""
    before = _config("dwh")
    assert "crm__peer" not in before
    mount("extended")
    _serialized(extended=True)
    assert pg("analytics", "SELECT has_table_privilege('etl_owner','billing.payments','DELETE')") == "f"
    pg("analytics", "GRANT DELETE ON billing.payments TO etl_owner")
    for project, count in (("crm", 1), ("billing", 2)):
        admin(project, "apply", ["committed"] * count)
        admin(project, "check", ["ok"] * count)
    assert "crm__peer|t|" in _config("dwh")
    # Для нового ID оставляем общую цель пустой только в части его фильтра.
    pg("dwh", "DELETE FROM crm.clients WHERE id=2")
    assert pg("dwh", "SELECT id FROM crm.clients") == "1"
    previous = state()
    manual(PEER)
    _compare("crm", "clients", [1, 2])
    assert logs()[-1][1:] == ["crm__peer", "ok", 1, 0, 0, 0]
    assert all(row in state().splitlines() for row in previous.splitlines())
    manual(PAYMENTS)
    _compare("billing", "payments", [21, 22], "payment_id")
    assert logs("analytics")[-1][1:] == ["billing__payments", "ok", 2, 0, 0, 0]
    for db, flow in (("dwh", "crm__peer"), ("analytics", "billing__payments")):
        _plan(db, flow)


def _ordinary(dag, name):
    old = logs()
    trace = manual(dag, expected="failed", attempts=3)
    for row in trace:
        assert row["events"][1::2] == ["etl.load", "etl.log_load_error"]
    assert [r[1:] for r in logs()[len(old):]] == [[name, "error", 0, 0, 0, 0]] * 3
    assert not markers()


def drift():
    """Отклоняет другой Oracle-приёмник с прежним OID и другую БД с тем же id."""
    oid = pg("dwh", "SELECT 'oracle_billing.balances'::regclass::oid")
    before = state(), _pair("billing", "balances"), _pair("crm", "results")
    with _alias():
        assert pg("dwh", "SELECT 'oracle_billing.balances'::regclass::oid") == oid
        _ordinary(BALANCES, "billing__export_balances")
    assert before == (state(), _pair("billing", "balances"), _pair("crm", "results"))
    assert pg("dwh", """SELECT count(*) FROM etl.run_log WHERE id='billing__export_balances'
                        AND error LIKE '%назначение oracle_fdw не подтверждено или изменилось%'""") == "3"
    print("same OID", oid, "both targets unchanged")
    # Аналогичный ID с допустимыми объектами другой установки.
    with temporary("analytics", """
        INSERT INTO etl.table_config
        SELECT (jsonb_populate_record(NULL::etl.table_config,
            to_jsonb(c) || '{"id":"crm__clients","enabled":true,
                             "retention_col":"updated_at","retention_interval":"3 days"}'::jsonb)).*
        FROM etl.table_config c WHERE id='billing__payments';
    """, "DELETE FROM etl.table_config WHERE id='crm__clients';"):
        original = snapshot()
        with fault("swap"):
            for dag in (CRM, CLEAN):
                record, = manual(dag, expected="failed")
                assert record["events"] == [["analytics", "r10_analytics"]]
        assert original == snapshot() and not markers()
        restored, = manual(CRM)
        assert restored["events"] == [["dwh", "r10_crm"], "etl.load"]
        _unknown(CRM, "journal")
    assert "crm__clients" not in _config("analytics")


def _unknown(dag, mode):
    from hashlib import sha256

    flow = dag.replace("_load_", "__")
    before = mode == "before"
    if dag == CRM:
        key = 4 if before else 3
        oracle(f"INSERT INTO r10_crm.clients VALUES ({key}, 'leaf', timestamp '2026-01-0{key} 00:00:00');\nCOMMIT;")
        ids, table = list(range(1, key + 1)), "clients"
    else:
        pg("dwh", "INSERT INTO crm.results VALUES (33,'bark','2026-01-11')")
        ids, table = [31, 32, 33], "results"
    old = state(), _pair("crm", table)
    assert old[1][0] != old[1][1]
    other = state("analytics"), logs("analytics")
    start = len(logs())
    with fault(mode):
        trace, = manual(dag, expected="failed")
    events = trace["events"]
    assert events[:3] == [["dwh", "r10_crm"], "etl.load", mode]
    assert events[3:] == ([["analytics", "r10_analytics"]] if mode == "journal"
                          else [["dwh", "r10_crm"], "etl.log_load_error"])
    expected = [] if before else [[flow, "ok", 1, 0, 0, 0]]
    if mode != "journal":
        expected.append([flow, "unknown", None, None, None, None])
    assert [r[1:] for r in logs()[start:]] == expected
    assert (state("analytics"), logs("analytics")) == other
    if before:
        assert old == (state(), _pair("crm", table))
    else:
        _compare("crm", table, ids)
    saved = markers()
    assert saved
    if mode == "journal":
        mount("shared")
        _serialized()
    frozen = snapshot()
    blocked, = manual(dag, expected="failed")
    assert not blocked["events"] and saved == markers()
    status, = admin("crm", "reconcile_status", ["pending"], flow_id=flow)
    assert status["airflow_run_id_sha256"] == sha256(trace["run"].encode()).hexdigest()
    assert status["unknown_recorded"] == (mode != "journal") and status["try_number"] == 1
    print("pending", mode, status["state"], status["unknown_recorded"])
    if mode == "journal":
        admin("crm", "reconcile_release", [], flow_id=flow, attempt_id="0" * 32, confirmed=True)
        assert markers() == saved
    assert frozen == snapshot()
    admin("crm", "reconcile_release", ["released"], flow_id=flow,
          attempt_id=status["attempt_id"], confirmed=True)
    assert not markers()
    manual(dag)
    assert logs()[-1][1:] == [flow, "ok", int(before), 0, 0, 0]
    _compare("crm", table, ids)


def _rollback_crm():
    before = state()
    previous = pg("dwh", "SELECT coalesce(max(run_id),0) FROM etl.run_log")
    oracle("INSERT INTO r10_crm.clients VALUES (5,'x',timestamp '2026-01-05 00:00:00');\nCOMMIT;")
    try:
        with temporary("dwh", "ALTER TABLE crm.clients ADD CONSTRAINT stop12 CHECK(id<>5);",
                       "ALTER TABLE crm.clients DROP CONSTRAINT stop12;"):
            _ordinary(CRM, "crm__clients")
            assert pg("dwh", f"""SELECT count(*) FROM etl.run_log
                                 WHERE id='crm__clients' AND status='error'
                                   AND run_id > {int(previous)} AND error LIKE '%stop12%'""") == "3"
    finally:
        oracle("DELETE FROM r10_crm.clients WHERE id=5;\nCOMMIT;")
    assert before == state()


def failures():
    """Проверяет обычные откаты, разрыв до отправки и потерю ответа после COMMIT."""
    before = state()
    _rollback_crm()
    with temporary("dwh", "INSERT INTO crm.results VALUES (34,'x','2026-01-12');",
                   "DELETE FROM crm.results WHERE id=34;"):
        oracle("ALTER TABLE r10_crm.results ADD CONSTRAINT stop12 CHECK(id<>34);")
        try:
            _ordinary(RESULTS, "crm__export_results")
            assert pg("dwh", """SELECT count(*) FROM etl.run_log
                                WHERE id='crm__export_results' AND status='error'
                                  AND error LIKE '%ORA-02290%' AND error LIKE '%STOP12%'""") == "3"
        finally:
            oracle("ALTER TABLE r10_crm.results DROP CONSTRAINT stop12;")
    assert before == state()
    _compare("crm", "clients", [1, 2, 3])
    _compare("crm", "results", [31, 32])
    _unknown(CRM, "before")
    _unknown(RESULTS, "lost")
    pg("dwh", "DELETE FROM crm.results WHERE id=33; DELETE FROM crm.clients WHERE id IN (3,4)")
    oracle("DELETE FROM r10_crm.results WHERE id=33;\nDELETE FROM r10_crm.clients WHERE id IN (3,4);\nCOMMIT;")


def partial():
    """В диагностической поставке CRM недоступен, реальные процессы Billing продолжаются."""
    mount("partial")
    _serialized(partial=True)
    assert meta(f"""SELECT data->'dag'->>'doc_md' LIKE '%dev.yaml%'
                    FROM serialized_dag WHERE dag_id='{ADMIN}'""") == "t"
    old = state(), logs(), pg("dwh", "TABLE crm.clients ORDER BY id")
    admin("crm", "apply", ["unavailable"], flow_id="crm__clients")
    admin("billing", "check", ["unavailable", "ok", "ok"])
    # Удалённые ранее строки не попадут в дельту, кроме перекрытия watermark.
    assert not pg("analytics", "TABLE billing.payments")
    manual(PAYMENTS)
    assert pg("analytics", "SELECT payment_id FROM billing.payments") == "22"
    assert logs("analytics")[-1][1:] == ["billing__payments", "ok", 1, 0, 0, 0]
    saved = state("analytics"), logs("analytics")
    manual(CLEAN, expected="failed", tasks={"clean_billing__payments": "success", "error_crm": "failed"})
    assert not pg("analytics", "TABLE billing.payments")
    assert saved == (state("analytics"), logs("analytics"))
    assert old == (state(), logs(), pg("dwh", "TABLE crm.clients ORDER BY id"))
    assert not markers()
    pg("analytics", "REVOKE DELETE ON billing.payments FROM etl_owner")
    assert pg("analytics", "SELECT has_table_privilege('etl_owner','billing.payments','DELETE')") == "f"


def repeat_rollback():
    """После скачка часов повторяет все три попытки отката CRM на той же цели."""
    mount("extended")
    _serialized(extended=True)
    saved = _pair("crm", "clients")
    _rollback_crm()
    assert saved == _pair("crm", "clients")


def repeat():
    """Повторяет потерю связи до отправки COMMIT при скачке системных часов в первой серии."""
    mount("extended")
    _serialized(extended=True)
    assert not markers() and pg("dwh", "SELECT id FROM crm.clients ORDER BY id") == "1\n2"
    pg("dwh", "INSERT INTO crm.clients VALUES (3,'leaf','2026-01-03')")
    oracle("INSERT INTO r10_crm.clients VALUES (3,'leaf',timestamp '2026-01-03 00:00:00');\nCOMMIT;")
    try:
        _unknown(CRM, "before")
    finally:
        pg("dwh", "DELETE FROM crm.clients WHERE id IN (3,4)")
        oracle("DELETE FROM r10_crm.clients WHERE id IN (3,4);\nCOMMIT;")


if __name__ == "__main__":
    check_context()
    cases = {action.__name__: action for action in (
        environments, registration, scheduled, drift, failures, extended, partial, repeat, repeat_rollback,
    )}
    for name in sys.argv[1:]:
        print("start", name)
        cases[name]()
        print("complete", name)
    output()
