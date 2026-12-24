"""Отказы до сеанса ETL на одноразовой копии XE с работающим scheduler."""

import argparse
from contextlib import contextmanager
import json
import os
from pathlib import Path
from select import select
import subprocess

import yaml

from lab import execute, pg, verify_mounts
from r11_airflow import (
    ADMIN, CRM, read_flows, ROOT, SYNC, fingerprint, finished, log, meta, parsed, pause, record, trigger, version, wait, write,
)
from r11_faults import _task_log
from sync_scheduler import _assert_private, _idle

_CLIENT = "crm__clients"
_ENV = CRM / "crm__clients.yaml"


def _labels():
    # При ошибке проекта фабрика загрузок недоступна. Служебные DAG
    # привязаны к снимку оставшихся проектов.
    output = execute("airflow", "python", "-", sql="""
# Airflow добавляет каталог dags в путь импорта отдельного Python.
import airflow
from ora_pg_etl.core import runtime
binding = runtime.parse_projects("/opt/airflow/dags").binding
for task in ("admin", "sync"):
    print("LABEL", binding.task_display_name(task))
""")
    labels = [s.removeprefix("LABEL ") for s in output.splitlines() if s.startswith("LABEL ")]
    assert len(labels) == 2
    for dag, label in zip((ADMIN, SYNC), labels):
        parsed(dag, expected=label)


def _reports(dag, run):
    task = "admin" if dag == ADMIN else "sync"
    output = _task_log(dag, run, task)
    _assert_private(output)
    assert "pg_dwh_dev" not in output.lower() and "airflow_fdw" not in output.lower()
    prefix = "ETL_" + task.upper() + " "
    reports = [json.JSONDecoder().raw_decode(line.split(prefix, 1)[1])[0]
               for line in output.splitlines() if prefix in line]
    assert reports
    log("registration reports", dag=dag, run=run, reports=reports)
    # Отдельные отчёты по ID. Проверяем, что исправные соседи дошли до конца.
    failed = [r for r in reports if r["status"] not in ("ok", "committed")]
    assert all(r["status"] in ("failed", "busy", "unavailable") for r in failed)
    result = {}
    for report in sorted(reports, key=lambda x: (x in failed, x["status"] == "committed")):
        result[report["project"], report["postgres"]] = report
    return result


def _scheduled():
    boundary = int(meta(f"SELECT coalesce(max(id),0) FROM dag_run WHERE dag_id='{SYNC}'"))
    pause(SYNC, False)
    return wait("scheduled writer", lambda: meta(f"""
        SELECT run_id FROM dag_run WHERE dag_id='{SYNC}' AND run_type='scheduled'
        AND id>{boundary} ORDER BY id LIMIT 1"""))


@contextmanager
def _hold_record():
    # Удерживаем одну строку на пути штатного transition. Первый DAG уже
    # владеет блокировкой писателя, когда второй пытается начать цикл.
    with subprocess.Popen(
        ["docker", "compose", "exec", "-T", "postgres", "psql", "-XqAt", "-v", "ON_ERROR_STOP=1",
         "-U", "postgres", "-d", "airflow"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
    ) as session:
        try:
            session.stdin.write(f"""
                BEGIN;
                SET LOCAL idle_in_transaction_session_timeout = '240s';
                SELECT pg_backend_pid() FROM variable WHERE starts_with(key,'ora_pg_etl_sync_DEV_')
                    AND val::json->>'flow_id'='{_CLIENT}' FOR UPDATE;
            """)
            session.stdin.flush()
            assert select([session.stdout], [], [], 30)[0], "Не удалось удержать Variable"
            pid = int(session.stdout.readline())
            yield pid
        finally:
            session.communicate("ROLLBACK;\n", timeout=20)
            assert session.returncode == 0


def _waiting(pid):
    return meta(f"""SELECT EXISTS(SELECT FROM pg_stat_activity WHERE {pid}=ANY(pg_blocking_pids(pid)))
                    AND EXISTS(SELECT FROM pg_locks WHERE locktype='advisory' AND classid=4543564
                               AND objid=(-11)::oid AND objsubid=2 AND granted)""") == "t"


def _busy(dag, run, operation):
    finished(dag, run, "failed")
    report, = _reports(dag, run).values()
    assert (report["project"], report["postgres"], report["status"]) == ("metadata", "metadata", "busy")
    line, = report["messages"]
    assert line.startswith(f"цикл — {operation} / registration — Уже выполняется сверка регистрации")
    assert "Дождитесь" in line


def _writers():
    original = _ENV.read_text(encoding="utf-8")
    dev = yaml.safe_load(original)
    client = dev["envs"]["DEV"]
    batch = client["retention_batch"]
    client["retention_batch"] += 1
    query = f"SELECT xmin,retention_batch FROM etl.table_config WHERE id='{_CLIENT}';"
    try:
        for winner in (ADMIN, SYNC):
            write(_ENV, dev if winner == ADMIN else original)
            _labels()
            before, saved = pg(query), record(_CLIENT)
            with _hold_record() as pid:
                owner = (trigger(ADMIN, dict(operation="apply", project="crm", flow_id=_CLIENT), queued=True)
                         if winner == ADMIN else _scheduled())
                wait("writer waiting for Variable", lambda: _waiting(pid))
                if winner == ADMIN:
                    _busy(SYNC, _scheduled(), "sync")
                    _idle()
                else:
                    for op in ("check", "apply"):
                        _busy(ADMIN, trigger(ADMIN, dict(operation=op, project="crm"), queued=True), op)
                assert _waiting(pid) and pg(query) == before and record(_CLIENT) == saved
            finished(winner, owner)
            assert _reports(winner, owner)["crm", "dwh"]["status"] == "committed"
            assert version(_CLIENT) != saved["generation"]
            assert pg(query).endswith("|" + str(batch + (winner == ADMIN)))
            if winner == SYNC:
                _idle()
        trigger(ADMIN, dict(operation="check", project="crm"))
        log("both writers recovered")
    finally:
        write(_ENV, original)


def _rejections():
    original = read_flows(CRM)
    base = read_flows(CRM)
    clients, products = [r for r in base if r["id"] in (_CLIENT, "crm__products")]
    # Три разные цели, в том числе конфликт отключённого соседа.
    history = products | dict(id="crm__history", target="crm.orders", profile="History-generation")
    del history["key_cols"]
    shared = base + [clients | dict(id="crm__older"),
                     products | dict(id="crm__keys", delete_check_mode="by_key_full"),
                     history, products | dict(id="crm__copy", target="crm.orders")]
    denied = base + [products | dict(id="crm__denied", target="sd_marker_private.target")]
    conflicts = {"retention": (_CLIENT, "crm__older"), "delete_check": ("crm__products", "crm__keys"),
                 "target": ("crm__history", "crm__copy")}
    query = "SELECT id,xmin FROM etl.table_config WHERE starts_with(id,'crm__') ORDER BY id;"
    before, neighbor = pg(query), record("billing__clients")
    try:
        for rows, reasons in ((shared, conflicts), (denied, {"policy": ("crm__denied",)})):
            write(CRM, rows)
            _labels()
            for operation in ("preview", "apply", "check", "sync"):
                if operation == "sync":
                    run = _scheduled()
                    finished(SYNC, run, "failed")
                    _idle()
                    reports = _reports(SYNC, run)
                    crm = reports.pop(("crm", "dwh"))
                    assert crm["status"] == "failed"
                    assert record(_CLIENT)["phase"] == ("blocked" if reasons == conflicts else "ready")
                    assert set(reports) == {("billing", "dwh"), ("billing", "analytics")}
                    assert all(r["status"] == "ok" and "crm__" not in str(r) for r in reports.values())
                else:
                    run = trigger(ADMIN, dict(operation=operation, project="crm"), queued=True)
                    finished(ADMIN, run, "failed")
                    reports = _reports(ADMIN, run)
                    assert set(reports) == {("crm", "dwh")}
                    crm = reports["crm", "dwh"]
                    assert crm["status"] == "unavailable"
                prefixes = [f"{fid} — {operation} / {stage} — " for stage in reasons for fid in reasons[stage]]
                assert len(crm["messages"]) == len(prefixes)
                assert all(any(m.startswith(prefix) for m in crm["messages"]) for prefix in prefixes)
                assert pg(query) == before and record("billing__clients") == neighbor
    finally:
        write(CRM, original)
    _labels()
    run = _scheduled()
    finished(SYNC, run)
    assert _reports(SYNC, run)["crm", "dwh"]["status"] == "ok"
    assert record(_CLIENT)["phase"] == "ready" and record("billing__clients") == neighbor
    assert meta("SELECT is_paused FROM dag WHERE dag_id='crm_load_clients'") == "t"
    log("project recovered on pause")


def main():
    """Проверяет реальные отказы обеих задач после набора admin. Сбой прерывает серию."""
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--xe", required=True, action="store_true")
    parser.parse_args()
    if (not __debug__ or (ROOT / ".git").exists() or os.getenv("R11_DISPOSABLE") != str(ROOT)
            or Path.cwd() != ROOT / "docker" or os.getenv("LAB_IMAGE") != "gvenzl/oracle-xe:21-slim-faststart"):
        raise SystemExit("Нужна одноразовая копия на XE")
    verify_mounts("/container-entrypoint-initdb.d")
    started = fingerprint()
    version(_CLIENT)
    _idle()
    try:
        _writers()
        _rejections()
        assert fingerprint() == started
        log("registration rejections verified", container=started)
    finally:
        pause(SYNC, False)


if __name__ == "__main__":
    main()
