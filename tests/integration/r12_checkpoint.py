"""Первый запуск 0.6.0 на одноразовой копии после r12_lab.py, без рабочих подключений."""

import argparse
from datetime import datetime, timezone
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys

import psycopg2
import yaml

from lab import check_log, execute, last_run_id, pg, state, verify_mounts
from r11_airflow import (ADMIN, DAGS, RETENTION, ROOT, SYNC, log, meta, parsed, pause,
                         probe, record, scheduled, trigger, version, wait, write)
from r12_lab import DWH, check_environment, login
from r12_snapshot import RIGHTS, compare, permitted, snapshot

SQL = ROOT / "etl/sql/install.sql"
ANALYTICS = dict(read_servers=["billing_read"], write_servers=[], filter_schemas=["filter_billing"])
CLIENTS = "crm__clients"
DAG = "crm_load_clients"
PAYMENTS = "billing__payments"
DWH_FLOWS = (CLIENTS, "crm__products", "crm__export_results", "billing__clients", "billing__export_balances")
CLIENT_ROWS = [(1, "oak"), (2, "fir")]


def guard():
    """Разрешает изменение политики только в явно выбранной одноразовой копии без Git."""
    if (ROOT / ".git").exists() or os.environ.get("R11_DISPOSABLE") != str(ROOT):
        raise SystemExit("Нужна отдельная копия из инструкции tests/README.md и R11_DISPOSABLE")


def single_config():
    """Выбирает один Connection dwh в обоих проектах DEV. Возвращает исходные файлы для возврата."""
    guard()
    policy_file = DAGS / "ora_pg_etl/policy.json"
    policy = json.loads(policy_file.read_text(encoding="utf-8"))
    selected = [rule for rule in policy if rule["env"] == "DEV" and rule["database"] == "dwh"]
    assert sorted(rule["project"] for rule in selected) == ["billing", "crm"]
    connection = dict(role_mode="single", conn_id="pg_dwh_dev")
    changes = {}
    for rule in selected:
        project = rule["project"]
        path = DAGS / project / "etl/config/envs/dev.yaml"
        dev = yaml.safe_load(path.read_text(encoding="utf-8"))
        if rule["postgres"] != "dwh" or rule.get("role_mode", "split") != "split":
            raise SystemExit("Нужна свежая копия с демонстрационной политикой split")
        assert dev["postgres"]["dwh"]["conn_id"] == rule["conn_id"]
        assert dev["postgres"]["dwh"]["admin_conn_id"] == rule["admin_conn_id"]
        dev["postgres"]["dwh"] = connection
        changes[path] = dev
        for name in ("admin_conn_id", "admin_sha256", "runner_sha256"):
            del rule[name]
        rule.update(connection, login_sha256=sha256(b"airflow_fdw").hexdigest())
    changes[policy_file] = json.dumps(policy, indent=2, ensure_ascii=False) + "\n"
    original = {path: path.read_text(encoding="utf-8") for path in changes}
    for path, data in changes.items():
        write(path, data)
    return original


def offline():
    """Проверяет изменённые YAML и политику всех сред в том же дереве до выдачи допуска."""
    subprocess.run([sys.executable, "-m", "ora_pg_etl.core.scripts.check", "--offline"],
                   env={**os.environ, "PYTHONPATH": str(DAGS)}, check=True, timeout=60)


def configured(mode, db, *, transfer=False):
    """Подставляет только параметры DECLARE. В обычных запусках разрешение передачи выключено."""
    assert mode in ("single", "split") and db in ("dwh", "analytics")
    lists = DWH if db == "dwh" else ANALYTICS
    options = {key: f"'{json.dumps(value)}'" for key, value in lists.items()}
    if mode == "single":
        options.update(single_user_mode="true", etl_owner="'airflow_fdw'", etl_runner="'airflow_fdw'")
    if transfer:
        options["allow_role_change"] = "true"
    script = SQL.read_text(encoding="utf-8")
    for key, literal in options.items():
        decl = next(line for line in script.splitlines() if line.startswith(f"    v_{key} "))
        left, sep, value = decl.partition(" := ")
        assert sep and ";" in value
        script = script.replace(decl, left + sep + literal + ";" + value.split(";", 1)[1], 1)
    return script


def install(mode, db="dwh", *, transfer=False):
    """Выполняет автономный установщик одним запросом и проверяет восстановление сеанса."""
    admin = "r10_crm_admin" if db == "dwh" else "r10_analytics_admin"
    user = "airflow_fdw" if mode == "single" else admin
    session = "SELECT session_user, current_user, current_setting('role'), current_setting('search_path')"
    with login(user, db) as cursor:
        cursor.execute(session)
        before = cursor.fetchone()
        cursor.execute(configured(mode, db, transfer=transfer))
        cursor.execute(session)
        assert cursor.fetchone() == before
    log("установка одним запросом", database=db, mode=mode, login=user, transfer=transfer)


def check_core(mode, db="dwh"):
    """Сверяет версию, владельцев схемы и всех объектов, права исполнителя и историю."""
    facts = pg("""
        WITH owners(role_oid) AS (
            SELECT nspowner FROM pg_namespace WHERE nspname='etl'
            UNION SELECT relowner FROM pg_class WHERE relnamespace='etl'::regnamespace
            UNION SELECT proowner FROM pg_proc WHERE pronamespace='etl'::regnamespace
            UNION SELECT typowner FROM pg_type WHERE typnamespace='etl'::regnamespace
        )
        SELECT release_version, schema_revision, role_mode, owner_role, runner_role,
               (SELECT string_agg(role_oid::regrole::text, ',') FROM owners) FROM etl.core_version;
        SELECT array_agg(revision ORDER BY revision) FROM etl.schema_migrations;
        SELECT has_schema_privilege('etl_runner','etl','USAGE'),
               (SELECT string_agg(proname,',' ORDER BY proname) FROM pg_proc
                WHERE pronamespace='etl'::regnamespace AND has_function_privilege('etl_runner',oid,'EXECUTE'));
        SELECT xmin, installed_at FROM etl.core_version;
    """, database=db).splitlines()
    owners = "airflow_fdw|airflow_fdw|airflow_fdw" if mode == "single" else "etl_owner|etl_runner|etl_owner"
    calls = "f|" if mode == "single" else "t|load,log_load_error,retention,retention_batch"
    assert facts[:3] == [f"0.6.0|4|{mode}|{owners}", "{1,2,3,4}", calls], facts
    assert pg("SELECT count(*) FROM etl.load_activity;", database=db) == "0"
    rights = pg(RIGHTS, database=db)
    assert permitted(mode, rights), rights
    runner = "r10_crm" if db == "dwh" else "r10_analytics"
    with login(runner, db) as cursor:
        for table in ("core_version", "schema_migrations", "table_config", "table_state", "row_state", "run_log",
                      "load_activity", "active_loads", "load_progress", "load_step_history"):
            try:
                cursor.execute(f"SELECT * FROM etl.{table} LIMIT 0")
            except psycopg2.errors.InsufficientPrivilege:
                continue
            raise AssertionError(f"{runner} читает etl.{table}")
    log("версия, владельцы и доступ", database=db, facts=facts, denied=runner, rights=rights.splitlines())
    return facts


def install_twice(mode, db):
    """Устанавливает ядро в чистую БД и исключает перезапись строки версии при повторе."""
    install(mode, db)
    original = check_core(mode, db)
    install(mode, db)
    assert check_core(mode, db) == original


def last_sync_id():
    """Возвращает границу запусков sync до включения. При первом старте metastore ещё пуст."""
    if meta("SELECT to_regclass('public.dag_run') IS NULL") == "t":
        return 0
    return int(meta(f"SELECT coalesce(max(id),0) FROM dag_run WHERE dag_id='{SYNC}'"))


def start_scheduler(xe):
    """Стартует Airflow после подготовки обеих БД и возвращает последний id sync до старта."""
    before = last_sync_id()
    subprocess.run(["docker", "compose", "up", "-d", "--no-build", "--wait", "airflow"],
                   check=True, timeout=420)
    verify_mounts("/container-entrypoint-initdb.d" if xe else "/opt/oracle/scripts/setup")
    wait("импорт служебных DAG", lambda: meta(
        "SELECT count(*) FROM dag WHERE is_active AND dag_id IN "
        "('ora_pg_etl_admin','ora_pg_etl_sync','ora_pg_etl_retention')") == "3")
    # Запуск в 03:00 не должен удалить синтетические строки во время сверки.
    pause(RETENTION)
    return before


def idle():
    """Ждёт завершения операций и запрещает передачу при нерешённой сверке."""
    wait("операции завершены", lambda: meta(
        "SELECT count(*) FROM dag_run WHERE state IN ('queued','running')") == "0")
    assert meta("SELECT count(*) FROM variable WHERE starts_with(key,'etl_reconcile_')") == "0"
    assert meta("""SELECT count(*) FROM variable WHERE starts_with(key,'ora_pg_etl_sync_DEV_')
                   AND val::json->>'phase' IN ('applying','unknown')""") == "0"


def ready(sync_after, previous=None):
    """Проверяет шесть допусков, ручной check, паузы и отсутствие смены поколения в analytics."""
    for flow in (*DWH_FLOWS, PAYMENTS):
        old = previous[flow]["generation"] if previous and flow != PAYMENTS else None
        version(flow, previous=old)
    # Сохранённые ready и прежний успешный запуск не подтверждают новый цикл.
    fresh = f"dag_id='{SYNC}' AND id>{sync_after}"
    wait("завершён новый sync", lambda: meta(
        f"SELECT id FROM dag_run WHERE {fresh} AND state IN ('success','failed') ORDER BY id LIMIT 1"))
    pause(SYNC)
    idle()
    rows = meta(f"SELECT id,state FROM dag_run WHERE {fresh} ORDER BY id")
    states = dict(line.split("|") for line in rows.splitlines())
    log("запуски sync", after=sync_after, states=states)
    assert set(states.values()) == {"success"}, states
    labels = probe("crm_labels")
    for dag in (DAG, ADMIN):
        parsed(dag, expected=labels[dag])
    wait("ошибок импорта нет", lambda: meta("SELECT count(*) FROM import_error") == "0")
    for role in ("runner", "admin"):
        source = Path(__file__).with_name("lab_probe.py").read_text(encoding="utf-8")
        print(execute("airflow", "python", "-", role, sql=source))
    for project in ("crm", "billing"):
        trigger(ADMIN, dict(operation="check", project=project))
    current = {flow: record(flow) for flow in (*DWH_FLOWS, PAYMENTS)}
    for flow, item in current.items():
        assert item["phase"] == "ready", item
        assert meta(f"SELECT is_paused FROM dag WHERE dag_id='{item['dag_id']}' AND is_active") == "t"
        if previous and flow != PAYMENTS:
            assert item["generation"] != previous[flow]["generation"]
            assert item["registration"] != previous[flow]["registration"]
            assert item["database"] == previous[flow]["database"]
    if previous:
        assert current[PAYMENTS] == previous[PAYMENTS]
    log("проверено, все загрузки на паузе", generations={k: v["generation"] for k, v in current.items()})
    return current


def check_clients(rows):
    """Возвращает строки приёмника после сверки всех полей вплоть до времени внутри дня."""
    actual = pg("SELECT id,label,updated_at FROM crm.clients ORDER BY id;").splitlines()
    assert actual == [f"{key}|{label}|2026-01-{key:02} 00:00:00" for key, label in rows], actual
    return actual


def load_clients(rows, inserted, *, first):
    """Вручную снимает паузу, сверяет фактические данные, счётчики и позицию по дате."""
    before = last_run_id()
    pause(DAG, False)
    try:
        # Первый плановый запуск CronTriggerTimetable выполняет предыдущую дату.
        # После перехода уже есть история запусков, поэтому запускаем ручной DagRun.
        number = scheduled(DAG) if first else trigger(DAG)
        after = state(CLIENTS)
        result = check_log(before, CLIENTS, "State-incremental", "oracle2pg", (inserted, 0, 0, 0))
        actual = check_clients(rows)
        assert after["last_run_id"] == result["run_id"]
        assert after["last_watermark"] == f"2026-01-{rows[-1][0]:02}T00:00:00", after
        history = pg(f"""
            SELECT step_no, step_name, step_status FROM etl.load_step_history
            WHERE run_id={result['run_id']} ORDER BY step_no;
        """).splitlines()
        assert result["steps"] and history == [
            f"{n}|{step['code']}|completed" for n, step in enumerate(result["steps"], 1)
        ], history
        log("проверена загрузка", dag_run=number, target=actual, state=after, run=result)
    finally:
        pause(DAG)
    idle()


def prepare_run(xe, path, *, upgrade):
    """Проверяет версию стенда, состояния обеих схем и точный снимок до установки."""
    guard()
    mode = os.environ.get("R12_MODE")
    assert mode in (("upgrade",) if upgrade else ("split", "single"))
    check_environment(xe, mode)
    prepared = json.loads(path.read_text(encoding="utf-8"))
    compare(prepared, snapshot("перед установкой", installed=upgrade))
    owner = pg("SELECT nspowner::regrole FROM pg_namespace WHERE nspname='etl';")
    assert owner == ("etl_owner" if upgrade else ""), owner
    assert pg("""SELECT nspowner::regrole, to_regclass('etl.core_version') IS NULL
                 FROM pg_namespace WHERE nspname='etl';""", database="analytics") == "etl_owner|t"
    log("исходные условия", setup=mode, schema=owner or None, installer=sha256(SQL.read_bytes()).hexdigest())
    # Исключаем второй cron внутри проверки, в том числе во время переходов.
    path = DAGS / "crm/etl/config/envs/dev.yaml"
    dev = yaml.safe_load(path.read_text(encoding="utf-8"))
    clients, = [row for row in dev["integrations"] if row["id"] == CLIENTS]
    clients.update(schedule=f"0 {(datetime.now(timezone.utc).hour + 12) % 24} * * *", timezone="UTC")
    write(path, dev)
    return prepared


def main():
    """Выполняет контрольную точку только на подготовленных чистых БД."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--xe", action="store_true")
    parser.add_argument("--snapshot", required=True, type=Path, help="snapshot.json из r12_lab.py")
    args = parser.parse_args()
    prepared = prepare_run(args.xe, args.snapshot, upgrade=False)
    mode = os.environ["R12_MODE"]
    if mode == "single":
        single_config()
    offline()
    install_twice(mode, "dwh")
    install_twice("split", "analytics")
    applied = snapshot("после двух установок", installed=False)
    compare(prepared, applied)
    sync_after = start_scheduler(args.xe)
    ready(sync_after)
    load_clients(CLIENT_ROWS, 2, first=True)


if __name__ == "__main__":
    main()
