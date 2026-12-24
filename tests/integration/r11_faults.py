"""Отказы на одноразовом стенде. Запуск только через r11_airflow.py --suite faults."""

from contextlib import contextmanager
from datetime import datetime, timezone
import json
from uuid import uuid4

from pglast import ast, parse_sql
import yaml

from fixtures import oracle_admin
from lab import execute, last_run_id, pg, state
from r11_airflow import (ADMIN, CRM, read_flows, SYNC, finished, log, meta, parsed, pause, probe,
                         record, scheduled, trigger, version, wait, write)

EXPORT = "crm__export_results"
EXPORT_DAG = "crm_load_export_results"
COUNTERS = ("inserted", "updated", "deleted", "new_versions")


def _journal(flow, after):
    rows = pg(f"""SELECT row_to_json(r) FROM etl.run_log r
                  WHERE id='{flow}' AND run_id>{after} ORDER BY run_id;""")
    return [json.loads(row) for row in rows.splitlines()]


def _results():
    # Проверка через отдельное подключение к PDB исключает снимок и кеш oracle_fdw.
    rows = oracle_admin("""
        set linesize 4000
        select json_array(id,label,to_char(updated_at,'YYYY-MM-DD HH24:MI:SS.FF6') null on null)
        from r10_crm.results order by id;
    """)
    return [json.loads(row) for row in rows.splitlines()]


def _local(table):
    rows = pg(f"""SELECT json_build_array(id,label,to_char(updated_at,'YYYY-MM-DD HH24:MI:SS.US'))
                  FROM crm.{table} ORDER BY id;""")
    return [json.loads(row) for row in rows.splitlines()]


def _attempts(dag, number):
    return int(meta(f"SELECT try_number FROM task_instance WHERE dag_id='{dag}' "
                    f"AND run_id='{number}' AND task_id='load'"))


def _task_log(dag, number, task):
    return execute("airflow", "bash", "-ec",
                   'cat /opt/airflow/logs/dag_id="$1"/run_id="$2"/task_id="$3"/*.log',
                   "--", dag, number, task)


def _admin(operation, flow, **options):
    number = trigger(ADMIN, dict(operation=operation, project="crm", flow_id=flow, **options))
    output = _task_log(ADMIN, number, "admin")
    reports = [json.JSONDecoder().raw_decode(line.split("ETL_ADMIN ", 1)[1])[0]
               for line in output.splitlines() if "ETL_ADMIN {" in line]
    # При успешном адресном apply допустима отдельная диагностика устаревшей метки соседа.
    if operation == "apply":
        reports = [r for r in reports if any(message.startswith(f"{flow} — apply /")
                                             for message in r.get("messages", ()))]
    report, = [r for r in reports if r["project"] == "crm"]
    return report


@contextmanager
def _fail_commit():
    # Только этот стенд. Пробное подключение идёт к тому же контейнеру по
    # TCP с паролем тестовой роли. Для split доступ получает только владелец.
    pg("""
        BEGIN;
        CREATE EXTENSION postgres_fdw;
        CREATE ROLE fault_writer LOGIN PASSWORD 'TestFaultWriter';
        GRANT CONNECT ON DATABASE dwh TO fault_writer;
        CREATE SCHEMA fault;
        GRANT USAGE ON SCHEMA fault TO fault_writer, :"owner";
        CREATE TABLE fault.control(id int CONSTRAINT fault_commit UNIQUE DEFERRABLE INITIALLY DEFERRED);
        INSERT INTO fault.control VALUES (1);
        GRANT INSERT ON fault.control TO fault_writer;
        CREATE SERVER fault_server FOREIGN DATA WRAPPER postgres_fdw
            OPTIONS (host 'postgres', port '5432', dbname 'dwh', connect_timeout '5');
        CREATE USER MAPPING FOR :"owner" SERVER fault_server
            OPTIONS (user 'fault_writer', password 'TestFaultWriter');
        GRANT USAGE ON FOREIGN SERVER fault_server TO :"owner";
        CREATE FOREIGN TABLE fault.remote_control(id int) SERVER fault_server
            OPTIONS (schema_name 'fault', table_name 'control');
        GRANT INSERT ON fault.remote_control TO :"owner";
        COMMIT;
    """)
    try:
        # Контрольная запись обязана дойти до COMMIT. Не принимаем за
        # ожидаемую ошибку отказ подключения, INSERT или выдачи прав.
        error = pg("""BEGIN;
            SET LOCAL ROLE :"owner";
            INSERT INTO fault.remote_control VALUES (1);
            SELECT 'INSERT accepted';
            COMMIT;""", failure=True)
        assert "INSERT accepted" in error and "fault_commit" in error and "COMMIT" in error, error
        assert pg("TABLE fault.control;") == "1"
        # После EXPLAIN в lock_relation соединение Oracle уже может быть открыто.
        # Закрываем его до DML. Обработчики PRE_COMMIT в PG 17.5 идут от
        # последнего зарегистрированного к первому. Новая сессия oracle_fdw
        # зафиксирует экспорт до нарушения UNIQUE на втором подключении.
        pg("""
            BEGIN;
            CREATE FUNCTION fault.conflict() RETURNS trigger LANGUAGE plpgsql
            SET search_path = pg_catalog, pg_temp AS $$
            BEGIN
                PERFORM public.oracle_close_connections();
                INSERT INTO fault.remote_control VALUES (1);
                RETURN NEW;
            END;
            $$;
            REVOKE EXECUTE ON FUNCTION fault.conflict() FROM PUBLIC;
            CREATE TRIGGER fault_commit BEFORE INSERT ON etl.run_log FOR EACH ROW
                WHEN (NEW.id='crm__export_results' AND NEW.direction='pg2oracle' AND NEW.status='running')
                EXECUTE FUNCTION fault.conflict();
            COMMIT;
        """)
        yield
    finally:
        # Откат транзакции загрузки не должен вернуть триггер перед повтором.
        pg("""
            BEGIN;
            DROP TRIGGER IF EXISTS fault_commit ON etl.run_log;
            DROP FUNCTION IF EXISTS fault.conflict();
            DROP FOREIGN TABLE fault.remote_control;
            DROP USER MAPPING FOR :"owner" SERVER fault_server;
            DROP SERVER fault_server;
            DROP TABLE fault.control;
            DROP SCHEMA fault;
            REVOKE CONNECT ON DATABASE dwh FROM fault_writer;
            DROP ROLE fault_writer;
            DROP EXTENSION postgres_fdw;
            COMMIT;
        """)


def _pending():
    value = meta("SELECT val FROM variable WHERE starts_with(key,'etl_reconcile_') "
                 f"AND val::json->>'env'='DEV' AND val::json->>'flow_id'='{EXPORT}'")
    return json.loads(value) if value else None


def _schedule():
    # Ставим ближайший cron примерно на 12 часов вперёд и допускаем
    # первоначальную загрузку за предыдущий интервал до снимка данных.
    hour = (datetime.now(timezone.utc).hour + 12) % 24
    return dict(schedule=f"0 {hour} * * *", timezone="UTC")


@contextmanager
def _export_window():
    # В общей серии экспорт уже выполнялся, а в отдельной возможен первый
    # плановый запуск. Убираем штатный cron из окна инъекции в обоих случаях.
    original = read_flows(CRM)
    rows = read_flows(CRM)
    export, = [row for row in rows if row["id"] == EXPORT]
    export.update(_schedule())
    try:
        write(CRM, rows)
        labels = probe("crm_labels")
        for dag in (ADMIN, EXPORT_DAG):
            parsed(dag, expected=labels[dag])
        yield
    finally:
        write(CRM, original)


def _split_export():
    version(EXPORT)
    assert not _pending()
    pause(EXPORT_DAG, False)
    try:
        wait("export idle", lambda: meta(f"""
            SELECT next_dagrun_create_after FROM dag WHERE dag_id='{EXPORT_DAG}'
              AND next_dagrun_create_after > now() + interval '1 hour'
              AND NOT EXISTS (SELECT FROM dag_run WHERE dag_id='{EXPORT_DAG}'
                              AND state IN ('queued','running'))"""))
        trigger(EXPORT_DAG)
        original, saved = _results(), state(EXPORT)
        assert original == _local("results") and saved
        label = "split_" + uuid4().hex[:8]
        pg(f"UPDATE crm.results SET label='{label}' WHERE id=31;")
        expected = _local("results")
        assert expected != original and any(row[:2] == [31, label] for row in expected)
        boundary = last_run_id()
        with _fail_commit():
            number = trigger(EXPORT_DAG, queued=True)
            finished(EXPORT_DAG, number, "failed")
            assert _attempts(EXPORT_DAG, number) == 1
            assert pg("TABLE fault.control;") == "1"

        attempt = _pending()
        assert attempt and attempt["run_id"] == number and attempt["reason"] == "COMMIT не подтверждён"
        row, = _journal(EXPORT, boundary)
        assert (row["status"], row["direction"], row["profile"]) == ("unknown", "pg2oracle", "State-full")
        assert datetime.fromisoformat(row["started_at"]) == datetime.fromisoformat(attempt["started_at"])
        assert "fault_commit" in row["error"] and all(row[key] is None for key in COUNTERS)
        assert _results() == expected and state(EXPORT) == saved
        log("split commit", dag_run=number, attempt_id=attempt["attempt_id"], oracle=expected,
            previous=original, state=saved, unknown=row["run_id"], counters=[row[key] for key in COUNTERS])

        blocked = trigger(EXPORT_DAG, queued=True)
        finished(EXPORT_DAG, blocked, "failed")
        assert _attempts(EXPORT_DAG, blocked) == 1
        assert "требуется сверка предыдущей попытки" in _task_log(EXPORT_DAG, blocked, "load")
        assert _pending() == attempt and _journal(EXPORT, boundary) == [row]
    finally:
        pause(EXPORT_DAG)

    report = _admin("reconcile_status", EXPORT)
    assert report["status"] == "pending" and report["unknown_recorded"]
    assert report["attempt_id"] == attempt["attempt_id"] and report["state"] == {
        k: v for k, v in saved.items() if k != "id"}
    assert _results() == _local("results") == expected and state(EXPORT) == saved
    release = _admin("reconcile_release", EXPORT, confirmed=True, attempt_id=attempt["attempt_id"])
    assert release["status"] == "released" and not _pending()
    assert meta(f"SELECT is_paused FROM dag WHERE dag_id='{EXPORT_DAG}'") == "t"
    pause(EXPORT_DAG, False)
    try:
        retry = trigger(EXPORT_DAG)
        unknown, success = _journal(EXPORT, boundary)
        assert unknown == row and success["status"] == "ok" and _results() == expected
        assert not _pending()
        assert all(success[k] == 0 for k in COUNTERS) and state(EXPORT)["last_run_id"] == success["run_id"]
        log("export recovered", blocked=blocked, retry=retry, run_id=success["run_id"],
            counters=[success[key] for key in COUNTERS])
    finally:
        pause(EXPORT_DAG)


def _ddl_cases():
    return [
        dict(id="crm__ddl_diff", target="crm.ddl_diff", profile="History-diff", load_cols=["label", "id"]),
        dict(id="crm__ddl_gen", target="crm.ddl_gen", profile="History-generation"),
        dict(id="crm__ddl_full", target="crm.ddl_full", profile="State-full", key_cols=["id"]),
    ]


def _check_ddl():
    # Сверяем результат штатной команды admin из журнала конкретного запуска.
    # Не создаём постоянных целей и не запускаем sync с отсутствующими таблицами.
    source = [["id", "integer", False], ["label", "text", False],
              ["updated_at", "timestamp without time zone", False]]
    history = [["load_id", "bigint", True], ["loaded_at", "timestamp with time zone", True]]
    expected = {
        "History-diff": ([source[1], source[0], *history, ["row_hash", "text", True]], []),
        "History-generation": (source + history, []),
        "State-full": ([["id", "integer", True], *source[1:]], ["id"]),
    }
    for case in _ddl_cases():
        target = case["target"]
        assert pg(f"SELECT to_regclass('{target}') IS NULL;") == "t"
        result = _admin("generate_ddl", case["id"])
        assert result["status"] == "ok" and result["postgres"] == "dwh"
        ddl, = result["messages"]
        statement, = parse_sql(ddl)
        assert isinstance(statement.stmt, ast.CreateStmt)
        relation = statement.stmt.relation
        assert (relation.schemaname, relation.relname) == tuple(target.split("."))
        columns, keys = pg(f"""
            BEGIN;
            SET LOCAL ROLE app_owner;
            {ddl}
            SELECT json_agg(json_build_array(attname,format_type(atttypid,atttypmod),attnotnull)
                            ORDER BY attnum)
              FROM pg_attribute WHERE attrelid='{target}'::regclass AND attnum>0 AND NOT attisdropped;
            SELECT coalesce(json_agg(a.attname ORDER BY k.position),'[]'::json)
              FROM pg_constraint c CROSS JOIN LATERAL unnest(c.conkey) WITH ORDINALITY k(num,position)
              JOIN pg_attribute a ON a.attrelid=c.conrelid AND a.attnum=k.num
              WHERE c.conrelid='{target}'::regclass AND c.contype='p';
            ROLLBACK;
        """).splitlines()
        assert (json.loads(columns), json.loads(keys)) == expected[case["profile"]], (columns, keys)
        assert pg(f"SELECT to_regclass('{target}') IS NULL;") == "t"
        log("DDL verified", profile=case["profile"], columns=json.loads(columns), keys=json.loads(keys))


def _registration():
    flow, dag = "crm__fault_in", "crm_load_fault_in"
    query = f"SELECT xmin FROM etl.table_config WHERE id='{flow}' AND target='crm.fault_in'::regclass;"
    assert not record(flow) and not pg(query)
    result = probe("registration")
    xmin = pg(query)
    assert xmin and record(flow)["phase"] == "unknown"
    assert meta(f"SELECT is_paused FROM dag WHERE dag_id='{dag}'") == "t"
    again = probe("verify_registration")
    assert again["generation"] == result["generation"] and pg(query) == xmin
    assert _admin("check", flow)["status"] == "ok"
    generation = version(flow)
    assert pg(query) == xmin and meta(f"SELECT is_paused FROM dag WHERE dag_id='{dag}'") == "t"
    log("registration recovered", flow=flow, xmin=xmin, generation=generation, paused=True)


def _replace_checks():
    # Два независимых запуска могут ждать штатные повторные попытки одновременно.
    flows = {"crm__fault_in": ("oracle2pg", "fault_in_check", lambda: _local("fault_in")),
             "crm__fault_out": ("pg2oracle", "FAULT_OUT_CHECK", _results)}
    dags = {flow: flow.replace("__", "_load_") for flow in flows}
    labels = probe("crm_labels")
    assert meta(f"SELECT is_paused FROM dag WHERE dag_id='{EXPORT_DAG}'") == "t"
    for dag in dags.values():
        parsed(dag, expected=labels[dag])
        assert meta(f"SELECT is_paused FROM dag WHERE dag_id='{dag}'") == "t"
    try:
        for dag in dags.values():
            pause(dag, False)
        for dag in dags.values():
            scheduled(dag)
        saved = {flow: (state(flow), read()) for flow, (_, _, read) in flows.items()}
        assert all(before and len(rows) == 2 for before, rows in saved.values())
        boundary = last_run_id()
        oracle_admin("update r10_crm.products set label='fault_violation' where id=51;\ncommit;")
        pg("UPDATE crm.fault_out SET label='fault_violation' WHERE id=31;")
        runs = {flow: trigger(dag, queued=True) for flow, dag in dags.items()}
        for flow, (direction, constraint, read) in flows.items():
            dag, number = dags[flow], runs[flow]
            finished(dag, number, "failed", timeout=1200)
            assert _attempts(dag, number) == 3
            assert meta(f"SELECT count(*) FROM dag_run WHERE dag_id='{dag}'") == "2"
            records = _journal(flow, boundary)
            assert len(records) == 3, records
            for row in records:
                assert (row["direction"], row["profile"], row["status"]) == (direction, "State-replace", "error")
                assert constraint in row["error"] and "INSERT INTO" in row["error"], row
                if direction == "pg2oracle":
                    assert "ORA-02290" in row["error"]
                assert all(row[k] == 0 for k in COUNTERS)
            assert (state(flow), read()) == saved[flow]
            log("rollback verified", flow=flow, dag_run=number, errors=[r["run_id"] for r in records],
                constraint=constraint, state=saved[flow][0], target=saved[flow][1])
    finally:
        for dag in dags.values():
            pause(dag)


def _projects():
    original = read_flows(CRM)
    base = read_flows(CRM)
    common = dict(postgres="dwh", direction="oracle2pg", source="oracle_crm.products",
                  enabled=True, **_schedule())
    incoming = dict(common, id="crm__fault_in", target="crm.fault_in", profile="State-replace")
    outgoing = dict(common, id="crm__fault_out", source="crm.fault_out", target="oracle_crm.results",
                    direction="pg2oracle", profile="State-replace")
    pg("""
        BEGIN;
        SET LOCAL ROLE app_owner;
        CREATE TABLE crm.fault_in (LIKE crm.products, CONSTRAINT fault_in_check CHECK (label <> 'fault_violation'));
        CREATE TABLE crm.fault_out AS TABLE crm.results;
        GRANT SELECT, INSERT, DELETE ON crm.fault_in TO :"owner";
        GRANT SELECT ON crm.fault_out TO :"owner";
        COMMIT;
    """)
    oracle_admin("alter table r10_crm.results add constraint fault_out_check check (label <> 'fault_violation');")
    try:
        write(CRM, base + [common | c for c in _ddl_cases()])
        parsed(ADMIN, expected=probe("crm_labels")[ADMIN])
        _check_ddl()
        write(CRM, base + [incoming, outgoing])
        labels = probe("crm_labels")
        for dag in (ADMIN, "crm_load_fault_in", "crm_load_fault_out"):
            parsed(dag, expected=labels[dag])
        _registration()
        assert _admin("apply", outgoing["id"])["status"] == "committed"
        version(outgoing["id"])
        _replace_checks()
    finally:
        write(CRM, original)
        oracle_admin("""
            update r10_crm.products set label='pen' where id=51 and label='fault_violation';
            commit;
            alter table r10_crm.results drop constraint fault_out_check;
        """)


def fault_suite():
    """Проверяет штатные DAG на изолированных данных и сохраняет незавершённую сверку при отказе."""
    pause(SYNC)
    wait("sync idle", lambda: meta(f"SELECT count(*) FROM dag_run WHERE dag_id='{SYNC}' "
                                  "AND state='running'") == "0")
    with _export_window():
        _split_export()
    _projects()
    parsed(ADMIN, expected=probe("crm_labels")[ADMIN])
    pause(SYNC, False)
    for flow in ("crm__fault_in", "crm__fault_out"):
        version(flow, "removed")
