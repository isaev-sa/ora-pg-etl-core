"""Диагностика служебных DAG на отдельной копии XE с запущенным scheduler."""

import argparse
from datetime import datetime
import inspect
from io import StringIO
import json
import os
from pathlib import Path

import yaml

from lab import execute, pg, verify_mounts
from r11_airflow import (
    ADMIN, CRM, ROOT, SYNC, fingerprint, finished, log, meta, parsed, pause, probe, record,
    trigger, version, wait, write,
)
from r11_faults import _registration, _schedule, _task_log


def _connection_probe():
    # Функция выполняется в отдельном Python контейнера Airflow. Первый
    # backend возвращает ошибочный порт, второй даёт штатное тестовое соединение.
    import io
    import logging
    import os
    from unittest.mock import patch

    import airflow.models.connection as model
    from airflow.secrets.environment_variables import EnvironmentVariablesBackend
    from lab_secrets import LabBackend
    from ora_pg_etl.core import admin, runtime

    snapshot = runtime.parse_projects("/opt/airflow/dags")
    database = admin._database("preview")
    os.environ["AIRFLOW_CONN_PG_CRM_DEV"] = '{"conn_type":"postgres","port":"sd_marker_port"}'
    bad, good = EnvironmentVariablesBackend(), LabBackend()
    sink = io.StringIO()
    model.log.handlers = [logging.StreamHandler(sink)]
    model.log.propagate = False
    with patch.object(model, "ensure_secrets_loaded", return_value=[bad, good]):
        model.Connection.get_connection_from_secrets("pg_crm_dev")
        assert "sd_marker_port" in sink.getvalue() and "Traceback" in sink.getvalue()
    sink.seek(0)
    sink.truncate()
    previous = logging.root.manager.disable
    for backends, expected in (([bad], "failed"), ([bad, good], "ok")):
        with patch.object(model, "ensure_secrets_loaded", return_value=backends):
            result, = database.run_groups("preview", snapshot.flows, snapshot.policy, admin._connect,
                                          project="crm", flow_id="crm__clients")
        assert result.status == expected and logging.root.manager.disable == previous
        assert "sd_marker" not in repr(result) + sink.getvalue()
    print("BACKEND VERIFIED")


def _assert_private(output):
    for marker in ("sd_marker", "pg_crm_dev", "pg_billing_dev", "pg_analytics_dev", "r10_crm_admin"):
        assert marker not in output.lower(), "В журнал попали данные проверки или подключения"


def _check_backend():
    # При успешном завершении execute возвращает только stdout. Предупреждение
    # или traceback первого backend могут остаться в stderr.
    stderr = StringIO()
    try:
        output = execute("airflow", "python", "-", sql=inspect.getsource(_connection_probe) + "\n_connection_probe()",
                         stderr_log=stderr)
    except AssertionError:
        raise AssertionError("Ошибка пробы подключения Airflow") from None
    _assert_private(output)
    _assert_private(stderr.getvalue())
    assert "BACKEND VERIFIED" in output


def _reports(dag, run, expected):
    # Проверяем весь журнал задачи, включая traceback внешнего Python и
    # повторную печать Airflow. В протокол сохраняем только проверенную запись.
    task = "admin" if dag == ADMIN else "sync"
    output = _task_log(dag, run, task)
    _assert_private(output)
    prefix = "ETL_" + task.upper() + " "
    entries = [line.split(prefix, 1)[1] for line in output.splitlines() if prefix in line]
    assert entries and all(line.startswith("{") for line in entries)
    reports = [json.JSONDecoder().raw_decode(line)[0] for line in entries]
    chosen = [r for r in reports if r["project"] == "crm" and r["postgres"] == "dwh"]
    assert chosen and all(r == chosen[0] for r in chosen)
    report = chosen[0]
    assert report["status"] == expected and all(isinstance(m, str) for m in report["messages"])
    log("diagnostics", dag=dag, copies=len(chosen), **report)
    return " ".join(report["messages"])


def _admin(operation, flow, status):
    conf = dict(project="crm", operation=operation, flow_id=flow)
    run = trigger(ADMIN, conf, queued=True)
    finished(ADMIN, run, "success" if status in ("ok", "committed") else "failed")
    return _reports(ADMIN, run, status)


def _idle():
    pause(SYNC)
    wait("sync idle", lambda: meta(f"SELECT count(*) FROM dag_run WHERE dag_id='{SYNC}' "
                                  "AND state='running'") == "0")


def _setup():
    pg("""
        BEGIN;
        SET LOCAL ROLE app_owner;
        CREATE TABLE crm.sd_keys (LIKE crm.clients INCLUDING ALL);
        CREATE TABLE crm.sd_filter (LIKE crm.clients INCLUDING ALL);
        CREATE TABLE crm.fault_in (LIKE crm.products INCLUDING ALL);
        GRANT SELECT, INSERT, UPDATE, DELETE ON crm.sd_keys, crm.sd_filter, crm.fault_in TO :"owner";
        SET LOCAL ROLE :"owner";
        CREATE VIEW filter_crm.sd_marker_key AS SELECT * FROM oracle_crm.clients OFFSET 0;
        CREATE VIEW filter_crm.sd_marker_filter AS
            WITH subset AS (SELECT * FROM oracle_crm.clients WHERE label <> 'sd_marker_literal')
            SELECT * FROM subset;
        CREATE FUNCTION etl.sd_marker_error() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            RAISE EXCEPTION 'sd_marker_exception' USING DETAIL = 'sd_marker_detail', HINT = 'sd_marker_hint';
        END;
        $$;
        REVOKE ALL ON FUNCTION etl.sd_marker_error() FROM PUBLIC;
        CREATE TRIGGER sd_marker_trigger BEFORE INSERT ON etl.table_config FOR EACH ROW
            WHEN (NEW.id = 'crm__sd_keys') EXECUTE FUNCTION etl.sd_marker_error();
        COMMIT;
    """)


def _key_failures():
    flow = "crm__sd_keys"
    query = "SELECT xmin FROM etl.table_config WHERE id='crm__sd_keys';"
    assert not record(flow) and not pg(query)
    for op, status in (("preview", "failed"), ("apply", "rolled_back")):
        message = _admin(op, flow, status)
        assert f"{flow} — {op} / delete_check" in message
        assert "Oracle query" in message and "SQLSTATE P0001" in message
        assert "COMMIT" not in message and "pushdown" not in message
        assert not pg(query)
        if op == "preview":
            assert not record(flow)
        else:
            assert record(flow)["phase"] == "pending"
    pg("""SET ROLE :"owner";
        CREATE OR REPLACE VIEW filter_crm.sd_marker_key AS SELECT * FROM oracle_crm.clients;""")
    message = _admin("apply", flow, "rolled_back")
    assert "apply / registration" in message and "SQLSTATE P0001" in message
    assert not pg(query) and record(flow)["phase"] == "pending"
    pg("""SET ROLE :"owner";
        DROP TRIGGER sd_marker_trigger ON etl.table_config;
        DROP FUNCTION etl.sd_marker_error();""")
    _admin("apply", flow, "committed")
    assert pg(query) and record(flow)["phase"] == "ready"
    assert meta("SELECT is_paused FROM dag WHERE dag_id='crm_load_sd_keys'") == "t"


def _stale_probe():
    # Отдельный процесс читает фактическую TI и вызывает только функцию
    # фабрики. Не запускаем TI повторно и не меняем её состояние.
    import sys
    from unittest.mock import patch

    from airflow.exceptions import AirflowFailException
    from airflow.models import TaskInstance
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    from airflow.utils.session import create_session
    from ora_pg_etl.core import factory

    dag, run, flow, reason = sys.argv[1:]
    with create_session() as session:
        ti = session.query(TaskInstance).filter_by(dag_id=dag, run_id=run, task_id="load", state="failed").one()
        # Логирование Hook может быть отключено. Даже попытка обращения к БД
        # должна провалить пробу независимо от текста журнала.
        with (patch.object(PostgresHook, "get_conn", side_effect=AssertionError) as hook,
              patch.object(factory, "run_load", side_effect=AssertionError) as load):
            try:
                factory._execute_load(project="crm", flow_id=flow, config_dir="/opt/airflow/dags/crm/etl/config", ti=ti)
            except AirflowFailException as exc:
                assert str(exc) == reason
            else:
                raise AssertionError("Ожидался отказ из-за смены привязки")
            hook.assert_not_called()
            load.assert_not_called()
    print("STALE VERIFIED")


def _stale_evidence(flow, dag, queued, original, current):
    reason = "Среда или версия поставки не совпадает с исходным DagRun"
    output = _task_log(dag, queued, "load")
    _assert_private(output)
    assert any(line.endswith(f"AirflowFailException: {reason}") for line in output.splitlines())
    assert "Using connection ID" not in output and "CALL" not in output
    assert "Недоступна подтверждённая версия потока" not in output
    label, start, end = json.loads(meta(f"""
        SELECT json_build_array(task_display_name, start_date, end_date)
        FROM task_instance WHERE dag_id='{dag}' AND run_id='{queued}' AND task_id='load'
          AND try_number=1 AND state='failed'"""))
    assert label == original != current
    start, end = datetime.fromisoformat(start), datetime.fromisoformat(end)
    assert start <= end
    assert not meta(f"""SELECT 1 FROM variable WHERE starts_with(key,'etl_reconcile_')
                        AND val::json->>'flow_id'='{flow}' AND val::json->>'run_id'='{queued}'""")

    # В etl.run_log нет идентификатора Airflow. На новом потоке с суточным
    # cron возможна только первая плановая загрузка. При max_active_runs=1
    # её интервал не должен пересекаться со старой попыткой даже частично.
    rows = pg(f"""SELECT json_build_array(run_id,started_at,finished_at,status,jsonb_array_length(steps))
                  FROM etl.run_log WHERE id='{flow}';""").splitlines()
    assert len(rows) <= 1
    if rows:
        number, first, last, status, steps = json.loads(rows[0])
        assert status == "ok" and steps > 0
        first, last = datetime.fromisoformat(first), datetime.fromisoformat(last)
        assert last < start or end < first
        # COMMIT виден в dwh чуть раньше, чем Airflow запишет успех задачи.
        scheduled_task = f"""
            SELECT json_build_array(t.run_id,t.task_display_name,t.start_date,t.end_date)
            FROM task_instance t JOIN dag_run d USING (dag_id,run_id)
            WHERE t.dag_id='{dag}' AND t.task_id='load' AND d.run_type='scheduled'
              AND t.state='success' AND t.try_number=1"""
        scheduled, name, before, after = json.loads(wait("scheduled task", lambda: meta(scheduled_task)))
        assert name == current and scheduled != queued
        assert datetime.fromisoformat(before) <= first <= last <= datetime.fromisoformat(after)
        log("scheduled load", run=scheduled, pg_run=number)

    stderr = StringIO()
    try:
        result = execute("airflow", "python", "-", dag, queued, flow, reason,
                         sql=inspect.getsource(_stale_probe) + "\n_stale_probe()", stderr_log=stderr)
    except AssertionError:
        raise AssertionError("Ошибка независимой проверки привязки") from None
    _assert_private(result)
    _assert_private(stderr.getvalue())
    assert "STALE VERIFIED" in result
    log("stale task blocked", run=queued, reason=reason, scheduled_loads=len(rows))


def _stale_run(rows):
    # Задача в очереди сохраняет поколение до изменения YAML. Проверяем её
    # отказ отдельно от возможного первого планового запуска после снятия паузы.
    flow, dag = "crm__sd_keys", "crm_load_sd_keys"
    generation = version(flow)
    original = parsed(dag, expected=probe("crm_labels")[dag])
    queued = trigger(dag, queued=True)
    assert meta(f"""SELECT t.task_display_name FROM task_instance t JOIN dag_run d USING (dag_id,run_id)
                    WHERE t.dag_id='{dag}' AND t.run_id='{queued}' AND t.task_id='load'
                      AND d.run_type='manual' AND d.state='queued'""") == original
    write(CRM, [row | {"safety_lag": "8 minutes"} if row["id"] == flow else row for row in rows])
    labels = probe("crm_labels")
    for service in (ADMIN, SYNC):
        parsed(service, expected=labels[service])
    _admin("apply", flow, "committed")
    registration = record(flow)
    assert registration["phase"] == "ready" and registration["generation"] != generation
    current = parsed(dag, expected=probe("crm_labels")[dag])
    assert current != original
    assert meta(f"SELECT is_paused FROM dag WHERE dag_id='{dag}'") == "t"
    pause(dag, False)
    try:
        finished(dag, queued, "failed")
    finally:
        pause(dag)
    _stale_evidence(flow, dag, queued, original, current)


def _post_commit():
    flow = "crm__sd_filter"
    query = "SELECT xmin FROM etl.table_config WHERE id='crm__sd_filter';"
    assert not record(flow) and not pg(query)
    assert "pushdown" not in _admin("preview", flow, "ok")
    assert not record(flow) and not pg(query)
    result = _admin("apply", flow, "failed")
    assert "COMMIT" in result and "check / pushdown" in result and "WITH" in result
    registration, xmin = record(flow), pg(query)
    assert registration["phase"] == "verify" and xmin
    assert meta("SELECT is_paused FROM dag WHERE dag_id='crm_load_sd_filter'") == "t"
    manual = _admin("check", flow, "failed")
    assert "COMMIT" not in manual and "WITH" in manual
    assert record(flow) == registration and pg(query) == xmin

    # В следующем плановом цикле требуется повторная сверка того же
    # поколения. Повторное применение выдало бы другое поколение.
    boundary = int(meta(f"SELECT coalesce(max(id),0) FROM dag_run WHERE dag_id='{SYNC}'"))
    pause(SYNC, False)
    run = wait("scheduled failure", lambda: meta(
        f"SELECT run_id FROM dag_run WHERE dag_id='{SYNC}' AND run_type='scheduled' AND id>{boundary} "
        "AND state='failed' ORDER BY id DESC LIMIT 1"))
    result = _reports(SYNC, run, "failed")
    assert "COMMIT" in result and "check / pushdown" in result and "WITH" in result
    assert record(flow) == registration and pg(query) == xmin
    pg("""SET ROLE :"owner";
        CREATE OR REPLACE VIEW filter_crm.sd_marker_filter AS SELECT * FROM oracle_crm.clients;""")
    assert version(flow) == registration["generation"] and pg(query) == xmin
    assert meta("SELECT is_paused FROM dag WHERE dag_id='crm_load_sd_filter'") == "t"
    log("verify recovered", same_generation=True, same_registration=True, paused=True)
    _idle()


def main():
    """Проверяет фактические журналы и фазы регистрации. Изменяет только одноразовые фикстуры."""
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--xe", action="store_true", required=True)
    parser.parse_args()
    if ((ROOT / ".git").exists() or os.getenv("R11_DISPOSABLE") != str(ROOT)
            or Path.cwd() != ROOT / "docker" or os.getenv("LAB_IMAGE") != "gvenzl/oracle-xe:21-slim-faststart"
            or os.getenv("R12_MODE")):
        raise SystemExit("Требуется отдельная копия split с Oracle XE")
    verify_mounts("/container-entrypoint-initdb.d")
    container = fingerprint()
    version("crm__clients")
    _check_backend()
    log("connection failure and fallback verified")
    _idle()
    _setup()
    base = CRM.read_text(encoding="utf-8")
    common = dict(postgres="dwh", direction="oracle2pg", enabled=True, **_schedule())
    keys = dict(common, id="crm__sd_keys", profile="State-incremental", source="filter_crm.sd_marker_key",
                target="crm.sd_keys", key_cols=["id"], watermark_col="updated_at",
                delete_check_mode="by_key_period", delete_check_col="updated_at", delete_check_interval="7 days")
    view = dict(common, id="crm__sd_filter", profile="State-full", source="filter_crm.sd_marker_filter",
                target="crm.sd_filter", key_cols=["id"])
    fault = dict(common, id="crm__fault_in", profile="State-replace", source="oracle_crm.products",
                 target="crm.fault_in")
    try:
        write(CRM, yaml.safe_load(base) + [keys, view, fault])
        labels = probe("crm_labels")
        for dag in (ADMIN, SYNC, "crm_load_sd_keys", "crm_load_sd_filter", "crm_load_fault_in"):
            parsed(dag, expected=labels[dag])
        _registration()
        _key_failures()
        _stale_run(yaml.safe_load(CRM.read_text(encoding="utf-8")))
        _post_commit()
        assert fingerprint() == container
        log("scheduler diagnostics verified", container=container)
    finally:
        write(CRM, base)
        pause(SYNC, False)


if __name__ == "__main__":
    main()
