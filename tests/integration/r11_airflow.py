"""Р11.11. Проверки scheduler на одноразовой копии DAG с реальными подключениями."""

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import time
from uuid import uuid4

import yaml

from lab import execute, pg, verify_mounts

ROOT = Path(__file__).resolve().parents[2]
DAGS = ROOT / "etl/airflow_dags"
CRM = DAGS / "crm/etl/config/flows"
BILLING = DAGS / "billing/etl/config/flows/billing__clients.yaml"
ADMIN = "ora_pg_etl_admin"
SYNC = "ora_pg_etl_sync"
RETENTION = "ora_pg_etl_retention"
ORDERS = "crm_load_orders"
PRODUCTS = "crm_load_products"
ORDER = dict(id="crm__orders", postgres="dwh", direction="oracle2pg", source="oracle_crm.orders",
             target="crm.orders", profile="State-incremental", key_cols=["id"], watermark_col="updated_at",
             schedule="0 * * * *", timezone="Europe/Moscow", enabled=True)


def log(event, **values):
    """Печатает машиночитаемые результаты без параметров подключений."""
    print(json.dumps(dict(time=datetime.now(timezone.utc).isoformat(), event=event, **values),
                     ensure_ascii=False), flush=True)


def meta(sql):
    """Читает метаданные локального стенда, включая незашифрованные тестовые Variable."""
    return pg(sql + ";", database="airflow")


def wait(label, probe, timeout=300):
    """Ожидает наблюдаемого эффекта в метаданных или БД до таймаута."""
    start = time.monotonic()
    while time.monotonic() - start < timeout:
        result = probe()
        if result:
            log(label, value=result, seconds=round(time.monotonic() - start, 2))
            return result
        time.sleep(3)
    raise AssertionError("Таймаут " + label)


def read_flows(folder):
    """Читает по одному файлу на ID для сценариев, изменяющих набор потоков."""
    return [dict(yaml.safe_load(p.read_text()), id=p.stem) for p in sorted(folder.glob("*.yaml"))]


def write(path, data):
    """Атомарно заменяет конфигурацию в одноразовой копии на стороне хоста."""
    if path.is_dir():
        remaining = set(path.glob("*.yaml"))
        for row in data:
            target = path / (row["id"] + ".yaml")
            remaining.discard(target)
            write(target, {key: value for key, value in row.items() if key != "id"})
        for removed in remaining:
            removed.unlink()
        return
    new = path.with_suffix(".tmp")
    if path.parent.name == "flows":
        new = path.parent.parent / new.name
    new.write_text(data if isinstance(data, str) else yaml.safe_dump(data, sort_keys=False), encoding="utf-8")
    new.replace(path)


def pause(dag, paused=True):
    """Имитирует действие оператора через CLI Airflow."""
    execute("airflow", "airflow", "dags", "pause" if paused else "unpause", dag)
    assert meta(f"SELECT is_paused FROM dag WHERE dag_id='{dag}'") == ("t" if paused else "f")


def trigger(dag, conf=None, *, queued=False):
    """Запускает ручной DagRun, возвращает его уникальный идентификатор."""
    number = "manual__r11_" + uuid4().hex
    execute("airflow", "airflow", "dags", "trigger", "-r", number, "-c", json.dumps(conf or {}), dag)
    if not queued:
        finished(dag, number)
    return number


def finished(dag, number, expected="success", *, timeout=300):
    """Проверяет фактический терминальный статус указанного запуска."""
    state = wait(dag + " " + number, lambda: meta(
        f"SELECT state FROM dag_run WHERE dag_id='{dag}' AND run_id='{number}' AND state IN ('success','failed')"),
        timeout=timeout)
    assert state == expected, (number, state)


def record(flow):
    """Читает подтверждение из метаданных после очередного цикла."""
    result = meta("SELECT val FROM variable WHERE key LIKE 'ora_pg_etl_sync_DEV_%' "
                  f"AND val::json->>'flow_id'='{flow}'")
    return json.loads(result) if result else {}


def version(flow, phase="ready", previous=None):
    """Ждёт смены фазы и поколения при изменении регистрации."""
    def probe():
        item = record(flow)
        return item.get("phase") == phase and item.get("generation") != previous and item["generation"]
    return wait(flow + " " + phase, probe)


def parsed(dag, *, after=None, expected=None):
    """Ждёт записи актуальной метки задачи scheduler после изменения YAML."""
    condition = "" if not after else f" AND last_updated > '{after}'"

    def label():
        task = {ADMIN: "admin", SYNC: "sync", RETENTION: "targets"}.get(dag, "load")
        value = meta("SELECT t->>'_task_display_property_value' FROM serialized_dag, "
                     "json_array_elements(data->'dag'->'tasks') t "
                     f"WHERE dag_id='{dag}' AND t->>'task_id'='{task}'" + condition)
        return value if expected is None or value == expected else None

    return wait("parsed " + dag, label)


def fingerprint():
    """Идентификатор и время старта выявляют и замену, и перезапуск контейнера."""
    container = subprocess.check_output(["docker", "compose", "ps", "-q", "airflow"], text=True).strip()
    return subprocess.check_output(["docker", "inspect", "--format",
                                    "{{.Id}} {{.State.StartedAt}}", container], text=True).strip()


def payload():
    """Возвращает все подтверждённые загрузки демонстрационных потоков."""
    return pg("SELECT run_id,id,status,inserted,updated,deleted,new_versions FROM etl.run_log "
              "WHERE starts_with(id,'crm__') OR starts_with(id,'billing__') ORDER BY run_id;").splitlines()


def scheduled(dag):
    """Проверяет раздельный запуск scheduler по расписанию."""
    return wait(dag + " scheduled", lambda: meta(
        f"SELECT run_id FROM dag_run WHERE dag_id='{dag}' AND run_type='scheduled' "
        "AND state='success' ORDER BY id DESC LIMIT 1"))


def neighbors():
    """Запускает соседний DAG до и после sync и check, сверяет паузу и метаданные."""
    name = "reporting_sample"
    path = DAGS / "reporting_sample.py"
    assert not path.exists()
    assert meta("SELECT count(*) FROM dag WHERE dag_id='reporting_sample'") == "0"
    assert meta("SELECT count(*) FROM variable WHERE key='reporting_sample'") == "0"
    assert meta("SELECT count(*) FROM connection WHERE conn_id='reporting_sample'") == "0"
    execute("airflow", "airflow", "variables", "set", name, "reports")
    execute("airflow", "airflow", "connections", "add", name, "--conn-type", "generic",
            "--conn-host", "reports.invalid")
    metadata = """
        SELECT 'variable', key, xmin FROM variable WHERE key IN ('environment','reporting_sample')
        UNION ALL SELECT 'connection', conn_id, xmin FROM connection WHERE conn_id='reporting_sample'
        ORDER BY 1, 2
    """
    before = meta(metadata)
    assert len(before.splitlines()) == 3
    state = "SELECT is_paused FROM dag WHERE dag_id='reporting_sample' AND is_active"

    def check_services(paused):
        for service, conf in ((SYNC, {}), (ADMIN, dict(operation="check", project="crm"))):
            trigger(service, conf)
            assert meta(state) == ("t" if paused else "f"), (service, paused)
            assert meta(metadata) == before
            assert meta("SELECT count(*) FROM import_error") == "0"
            log("neighbor unchanged", service=service, paused=paused)

    with path.open("x", encoding="utf-8") as target:
        target.write(Path(__file__).with_name("neighbor_dag.py").read_text(encoding="utf-8"))
    try:
        # Новый файл обнаруживается при очередном обходе каталога DAG (до пяти минут).
        wait("neighbor parsed", lambda: meta(state) == "t", timeout=420)
        pause(name, False)
        trigger(name)
        check_services(paused=False)
        pause(name)
        check_services(paused=True)
        pause(name, False)
        trigger(name)
        pause(name)
    finally:
        path.unlink()


def flow_suite():
    """Проверяет добавление, два cron, ручной запуск, ожидание БД и смену допуска."""
    base = read_flows(CRM)
    assert len(base) == 3 and not record("crm__orders")
    assert pg("SELECT count(*) FROM crm.orders;") == "0"
    rows = base + [ORDER.copy()]
    write(CRM, rows)
    initial = version("crm__orders")
    parsed(ORDERS)
    assert meta(f"SELECT is_paused FROM dag WHERE dag_id='{ORDERS}'") == "t"
    xmin = pg("SELECT xmin FROM etl.table_config WHERE id='crm__orders';")
    assert xmin and pg("SELECT count(*) FROM crm.orders;") == "0"
    before = meta("SELECT clock_timestamp()")
    rows[-1]["schedule"] = "* * * * *"
    rows[-2].update(schedule="*/2 * * * *", timezone="UTC")
    write(CRM, rows)
    for dag in (PRODUCTS, ORDERS):
        parsed(dag, after=before)
        plan = meta("SELECT data->'dag'->'timetable'->'__var', data->'dag'->>'max_active_runs', "
                    f"data->'dag'->>'catchup' FROM serialized_dag WHERE dag_id='{dag}'")
        timetable, active, catchup = plan.split("|")
        spec = json.loads(timetable)
        row = rows[-1 if dag == ORDERS else -2]
        assert spec["expression"] == row["schedule"] and spec["timezone"] == row["timezone"]
        assert (active, catchup) == ("1", "false")
        log("plan", dag=dag, plan=plan)
        pause(dag, False)
    for dag in (ORDERS, PRODUCTS):
        scheduled(dag)
    assert pg("SELECT count(*) FROM crm.orders;") == "2"
    assert int(pg("SELECT count(*) FROM crm.products;")) > 0
    pause(PRODUCTS)
    trigger(ORDERS, {"direction": "oracle2pg", "load_mode": "incremental", "delete_check": "none"})
    assert record("crm__orders")["generation"] == initial
    assert pg("SELECT xmin FROM etl.table_config WHERE id='crm__orders';") == xmin
    assert meta(f"SELECT is_paused FROM dag WHERE dag_id='{ORDERS}'") == "f"
    log("loads", records=payload(), xmin=xmin)

    # Запуск на паузе хранит исходную метку TaskInstance. Изменение БД и
    # повторное включение не должны превратить его в запуск новой версии.
    pause(ORDERS)
    queued = trigger(ORDERS, queued=True)
    assert meta(f"SELECT state FROM dag_run WHERE run_id='{queued}'") == "queued"
    rows[-1].update(schedule="0 8 * * *", safety_lag="8 minutes")
    write(CRM, rows)
    generation = version("crm__orders", previous=initial)
    assert meta(f"SELECT is_paused FROM dag WHERE dag_id='{ORDERS}'") == "t"
    assert pg("SELECT safety_lag=interval '8 minutes' FROM etl.table_config WHERE id='crm__orders';") == "t"
    pause(ORDERS, False)
    finished(ORDERS, queued, "failed")
    assert "версия" in execute("airflow", "bash", "-ec",
        'cat /opt/airflow/logs/dag_id=crm_load_orders/run_id="$1"/task_id=load/*.log', "--", queued)
    rows[-1]["safety_lag"] = "6 minutes"
    write(CRM, rows)
    generation = version("crm__orders", previous=generation)
    assert meta(f"SELECT is_paused FROM dag WHERE dag_id='{ORDERS}'") == "t"
    rows[-1]["enabled"] = False
    write(CRM, rows)
    version("crm__orders", "disabled")
    assert pg("SELECT enabled FROM etl.table_config WHERE id='crm__orders';") == "f"
    rows[-1]["enabled"] = True
    write(CRM, rows)
    version("crm__orders", previous=generation)
    assert meta(f"SELECT is_paused FROM dag WHERE dag_id='{ORDERS}'") == "t"
    state = pg("SELECT to_json(s) FROM etl.table_state s WHERE id='crm__orders';")
    assert state
    write(CRM, base)
    version("crm__orders", "removed")
    assert pg("SELECT to_json(s) FROM etl.table_state s WHERE id='crm__orders';") == state
    assert pg("SELECT enabled FROM etl.table_config WHERE id='crm__orders';") == "t"
    assert pg("SELECT count(*) FROM crm.orders;") == "2"
    log("removed", state=state)


def _parsed_snapshot(dag):
    # Короткое имя рабочей задачи одинаково для разных поколений DagRun.
    expected = probe("crm_snapshots")[dag]
    wait("parsed snapshot " + dag, lambda: meta(
        "SELECT EXISTS (SELECT FROM serialized_dag, json_array_elements(data->'dag'->'tasks') t "
        f"WHERE dag_id='{dag}' AND t->>'task_id'='{expected}')") == "t")


def views():
    """Проверяет импорт, смену регистрации и выгрузку VIEW на свежей копии."""
    from r11_faults import _results, _task_log

    flow, dag = "crm__export_results", "crm_load_export_results"
    previous = version(flow)
    assert meta(f"SELECT is_paused FROM dag WHERE dag_id='{dag}'") == "t"
    assert not pg(f"SELECT id FROM etl.table_state WHERE id='{flow}';")
    pg("""
        BEGIN;
        CREATE ROLE report_author LOGIN;
        CREATE SCHEMA reporting AUTHORIZATION report_author;
        SET LOCAL ROLE app_owner;
        CREATE VIEW crm.approved AS SELECT * FROM crm.results WHERE id IN (31,32);
        GRANT USAGE ON SCHEMA crm TO report_author;
        GRANT SELECT ON crm.approved TO report_author;
        RESET ROLE;
        SET LOCAL ROLE report_author;
        CREATE VIEW reporting.devices AS SELECT * FROM crm.approved;
        GRANT USAGE ON SCHEMA reporting TO :"owner";
        GRANT SELECT ON reporting.devices TO :"owner";
        COMMIT;
    """)
    # Расширение прав без изменения используемой привязки сохраняет поколение.
    assert version(flow) == previous
    original = read_flows(CRM)
    rows = read_flows(CRM)
    export, = (row for row in rows if row["id"] == flow)
    export.update(source="reporting.devices", profile="State-replace")
    del export["key_cols"]
    write(CRM, rows)
    generation = version(flow, previous=previous)
    _parsed_snapshot(dag)
    assert meta("SELECT count(*) FROM import_error") == "0"
    assert meta(f"SELECT is_paused FROM dag WHERE dag_id='{dag}'") == "t"
    assert pg(f"""SELECT view_schema, view_name, view_source='reporting.devices'::regclass
                  FROM etl.oracle_bindings WHERE id='{flow}';""") == "reporting|devices|t"
    expected = [[31, "ash", "2026-01-07 00:00:00.000000"], [32, "elm", "2026-01-08 00:00:00.000000"]]
    pause(dag, False)
    try:
        trigger(dag)
        assert _results() == expected
        pg("SET ROLE report_author; CREATE OR REPLACE VIEW reporting.devices AS SELECT * FROM crm.approved WHERE id=32;")
        trigger(dag)
        assert _results() == expected[1:] and record(flow)["generation"] == generation
    finally:
        pause(dag)
    # Восстановление прежнего YAML с тем же ID не должно переносить
    # накопленное состояние на таблицу и другой профиль.
    snapshot = f"""SELECT c.xmin,b.xmin,s.xmin,s.last_run_id,l.status,l.deleted,l.inserted
                   FROM etl.table_config c JOIN etl.oracle_bindings b USING(id)
                   JOIN etl.table_state s USING(id) JOIN etl.run_log l USING(id)
                   WHERE c.id='{flow}' AND s.last_run_id=l.run_id;"""
    before = pg(snapshot)
    assert before.endswith("|ok|2|1"), before
    pause(SYNC)
    wait("sync idle", lambda: meta(f"""SELECT count(*) FROM dag_run WHERE dag_id='{SYNC}'
                                      AND state='running'""") == "0")
    queued = trigger(dag, queued=True)
    pg("""
        SET ROLE report_author;
        DROP VIEW reporting.devices;
        CREATE VIEW reporting.devices AS SELECT * FROM crm.approved;
        GRANT SELECT ON reporting.devices TO :"owner";
    """)
    trigger(ADMIN, dict(operation="apply", project="crm", flow_id=flow))
    generation = version(flow, previous=generation)
    _parsed_snapshot(dag)
    assert meta(f"SELECT is_paused FROM dag WHERE dag_id='{dag}'") == "t"
    assert _results() == expected[1:]
    pause(dag, False)
    try:
        finished(dag, queued, "failed")
        assert "версия" in _task_log(dag, queued, "load")
        trigger(dag)
        assert _results() == expected
    finally:
        pause(dag)
    before = pg(snapshot)
    write(CRM, original)
    _parsed_snapshot(ADMIN)
    run = trigger(ADMIN, dict(operation="apply", project="crm", flow_id=flow), queued=True)
    finished(ADMIN, run, expected="failed")
    assert record(flow)["phase"] == "pending"
    assert meta(f"SELECT is_paused FROM dag WHERE dag_id='{dag}'") == "t"
    assert pg(snapshot) == before and _results() == expected
    log("local VIEW and state verified", generation=generation)
    _repair_filter_after_commit()


def _repair_filter_after_commit():
    # На этом этапе sync уже на паузе. Проверяем только явные действия оператора.
    key, dag = "crm__repair", "crm_load_repair"
    operation = dict(operation="apply", project="crm", flow_id=key)
    pg("""
        SET ROLE app_owner;
        CREATE TABLE crm.repair (LIKE crm.clients INCLUDING ALL);
        GRANT SELECT, INSERT, DELETE ON crm.repair TO :"owner";
        RESET ROLE;
        SET ROLE :"owner";
        CREATE VIEW filter_crm.repair AS SELECT * FROM oracle_crm.clients WHERE id > 0;
    """)
    write(CRM / (key + ".yaml"), dict(postgres="dwh", source="filter_crm.repair", target="crm.repair",
                                      direction="oracle2pg", profile="State-replace", enabled=True,
                                      schedule="0 8 * * *", timezone="Europe/Moscow"))
    _parsed_snapshot(ADMIN)
    trigger(ADMIN, operation)
    version(key)
    _parsed_snapshot(dag)
    pause(dag, False)
    trigger(dag)
    pause(dag)
    ids = "SELECT array_agg(id ORDER BY id) FROM crm.repair;"
    assert pg(ids) == "{1,2}"

    def recreate(predicate):
        pg(f"""SET ROLE :"owner"; DROP VIEW filter_crm.repair;
               CREATE VIEW filter_crm.repair AS SELECT * FROM oracle_crm.clients WHERE {predicate};""")

    recreate("length(label) > 0")
    failed = trigger(ADMIN, operation, queued=True)
    finished(ADMIN, failed, "failed")
    committed = version(key, "verify")
    bound = f"SELECT source='filter_crm.repair'::regclass FROM etl.table_config WHERE id='{key}';"
    assert pg(bound) == "t" and pg(ids) == "{1,2}"
    assert meta(f"SELECT is_paused FROM dag WHERE dag_id='{dag}'") == "t"
    recreate("id = 2")
    assert pg(bound) == "f"
    trigger(ADMIN, operation)
    version(key, previous=committed)
    _parsed_snapshot(dag)
    assert pg(bound) == "t" and pg(ids) == "{1,2}"
    assert meta(f"SELECT is_paused FROM dag WHERE dag_id='{dag}'") == "t"
    pause(dag, False)
    try:
        trigger(dag)
        assert pg(ids) == "{2}"
    finally:
        pause(dag)


def deletions():
    """Проверяет регистрацию режимов, ручной допуск и физический результат в обеих БД."""
    from fixtures import oracle_admin

    settings = {
        "crm__clients": dict(delete_check_mode="by_key_period", delete_check_col="updated_at",
                             delete_check_interval="2 months"),
        "crm__export_results": dict(delete_check_mode="by_key_full"),
    }
    base = read_flows(CRM)
    previous = {key: version(key) for key in settings}
    assert all(meta(f"SELECT is_paused FROM dag WHERE dag_id='{record(key)['dag_id']}'") == "t"
               for key in settings)
    pg("""
        INSERT INTO crm.clients VALUES (901, 'old', '2001-01-01'),
                                       (902, 'recent', clock_timestamp() AT TIME ZONE 'UTC' - interval '1 day');
    """)
    oracle_admin("insert into r10_crm.results values (903, 'absent', timestamp '2001-01-01 00:00:00');\ncommit;")
    write(CRM, [row | settings.get(row["id"], {}) for row in base])
    for key, params in settings.items():
        generation = version(key, previous=previous[key])
        dag = record(key)["dag_id"]
        assert meta(f"SELECT is_paused FROM dag WHERE dag_id='{dag}'") == "t"
        mode = params["delete_check_mode"]
        assert pg(f"SELECT delete_check_mode FROM etl.table_config WHERE id='{key}';") == mode
        # После допуска ждём повторного разбора именно этой версии задачи.
        parsed(dag, expected=probe("crm_labels")[dag])
        query = f"""SELECT r.run_id,r.status,r.inserted,r.updated,r.deleted
                    FROM etl.table_state s JOIN etl.run_log r ON r.id=s.id AND r.run_id=s.last_run_id
                    WHERE s.id='{key}';"""
        assert not pg(query), "Требуется свежая копия без загрузок CRM"
        pause(dag, False)
        try:
            # CronTriggerTimetable может немедленно запустить последнюю дату.
            scheduled(dag)
            result = pg(query)
            assert result.endswith("|ok|2|0|1"), result
            if key == "crm__clients":
                bad = trigger(dag, dict(delete_check="by_key_full"), queued=True)
                finished(dag, bad, expected="failed")
                assert "dag_run.conf.delete_check" in execute("airflow", "bash", "-ec",
                    'cat /opt/airflow/logs/dag_id=crm_load_clients/run_id="$1"/task_id=load/*.log', "--", bad)
                assert pg(query) == result
                assert pg("SELECT array_agg(id ORDER BY id) FROM crm.clients WHERE id IN (901,902);") == "{901}"
            trigger(dag, dict(delete_check=mode))
            repeat = pg(query)
            assert repeat.endswith("|ok|0|0|0") and repeat != result, repeat
            log("delete_check", flow=key, mode=mode, row=result, repeat=repeat)
            if key == "crm__clients":
                # Меняем только период у работающего DAG. Прежний допуск
                # не должен позволить загрузку с новой областью удаления.
                params["delete_check_interval"] = "3 months"
                write(CRM, [row | settings.get(row["id"], {}) for row in base])
                version(key, previous=generation)
                assert meta(f"SELECT is_paused FROM dag WHERE dag_id='{dag}'") == "t"
                assert pg(f"""SELECT delete_check_interval = interval '3 months'
                              FROM etl.table_config WHERE id='{key}';""") == "t"
                parsed(dag, expected=probe("crm_labels")[dag])
                assert pg(query) == repeat
                pause(dag, False)
                trigger(dag)
                resumed = pg(query)
                assert resumed.endswith("|ok|0|0|0") and resumed != repeat, resumed
                log("delete_check resumed", flow=key, row=resumed)
        finally:
            pause(dag)
    assert pg("SELECT array_agg(id ORDER BY id) FROM crm.clients WHERE id IN (901,902);") == "{901}"
    assert oracle_admin("select count(*) from r10_crm.results where id=903;") == "0"


def probe(mode):
    """Выполняет контрольную пробу без добавления файлов в каталог DAG."""
    source = Path(__file__).with_name("r11_probe.py").read_text(encoding="utf-8")
    output = execute("airflow", "python", "-", mode, sql=source)
    line, = [row for row in output.splitlines() if row.startswith("RESULT ")]
    result = json.loads(line[7:])
    log(mode, **result)
    return result


def isolation():
    """Ошибка чтения CRM не мешает применению Billing и не меняет ручные паузы."""
    clients = CRM / "crm__clients.yaml"
    original = clients.read_text()
    env = yaml.safe_load(BILLING.read_text(encoding="utf-8"))
    billing = "billing__clients"
    crm = "crm__clients"
    old = record(billing)["generation"]
    write(clients, "[invalid")
    env["envs"]["DEV"]["safety_lag"] = "9 minutes"
    write(BILLING, env)
    version(crm, "blocked")
    version(billing, previous=old)
    assert pg("SELECT safety_lag=interval '9 minutes' FROM etl.table_config WHERE id='billing__clients';") == "t"
    assert meta("SELECT is_paused FROM dag WHERE dag_id='billing_load_clients'") == "t"
    assert meta("SELECT count(*) FROM import_error") == "0"
    write(clients, original)
    version(crm)
    wait("CRM restored", lambda: meta("SELECT count(*) FROM import_error") == "0")


def shared_server():
    """Экспортирует в Oracle и читает результат через ту же foreign table в другую цель."""
    outbound = "crm__export_results"
    inbound = "crm__import_results"
    previous = version(outbound)
    assert not record(inbound)
    pg("""
        BEGIN;
        SET LOCAL ROLE :"owner";
        SET LOCAL ROLE app_owner;
        CREATE TABLE crm.results_copy (LIKE crm.results INCLUDING ALL);
        GRANT SELECT, INSERT, UPDATE ON crm.results_copy TO :"owner";
        UPDATE crm.results SET label='shared' WHERE id=31;
        COMMIT;
    """)
    # USER MAPPING crm_write уже даёт SELECT на RESULTS для проверки upsert.
    rows = read_flows(CRM)
    rows.append(dict(id=inbound, postgres="dwh", direction="oracle2pg",
                     source="oracle_crm.results", target="crm.results_copy", profile="State-full",
                     key_cols=["id"], schedule="0 8 * * *", timezone="UTC", enabled=True))
    write(CRM, rows)
    version(inbound)
    assert version(outbound) == previous
    # После sync в serialized_dag ещё возможна метка предыдущего поколения или pending.
    labels = probe("crm_labels")
    for name in ("crm_load_export_results", "crm_load_import_results"):
        parsed(name, expected=labels[name])
        assert meta(f"SELECT is_paused FROM dag WHERE dag_id='{name}'") == "t"
        pause(name, False)
        try:
            trigger(name)
        finally:
            pause(name)
    assert pg("""
        SET ROLE :"owner";
        SELECT source = b.target AND b.server_name = 'crm_write'
        FROM etl.table_config c JOIN etl.oracle_bindings b ON b.id='crm__export_results'
        WHERE c.id='crm__import_results';
        SELECT count(*) FROM crm.results WHERE id=31 AND label='shared';
        SELECT count(*) FROM (
            (TABLE crm.results EXCEPT ALL TABLE oracle_crm.results)
            UNION ALL (TABLE oracle_crm.results EXCEPT ALL TABLE crm.results)
            UNION ALL (TABLE crm.results EXCEPT ALL TABLE crm.results_copy)
            UNION ALL (TABLE crm.results_copy EXCEPT ALL TABLE crm.results)
        ) diff;
    """) == "t\n1\n0"
    log("shared server verified", records=payload())


def admin_suite():
    """Проверяет все семь операций, успешные вызовы runner и ручную сверку."""
    probe("writer")
    for name in ("validate", "preview", "apply", "check", "generate_ddl"):
        conf = dict(operation=name, project="crm")
        if name == "generate_ddl":
            conf.update(flow_id="crm__clients")
        trigger(ADMIN, conf)
        log("admin", operation=name)
    for dag in ("crm_load_export_results", "crm_load_clients"):
        pause(dag, False)
        trigger(dag)
    # Срок тестовой строки не зависит от даты запуска стенда.
    pg("INSERT INTO crm.clients VALUES (99001, 'expired', now() - interval '5 days');")
    cleanup = trigger(RETENTION)
    assert meta("SELECT state FROM task_instance WHERE task_id='clean_crm__clients' "
                f"AND dag_id='{RETENTION}' AND run_id='{cleanup}'") == "success"
    assert pg("SELECT count(*) FROM crm.clients WHERE id=99001;") == "0"
    pause("crm_load_export_results")
    # Моделируем постороннюю запись администратора и проверяем отзыв
    # допуска до следующего sync. В рабочей БД конфигурацию меняет только ETL.
    pause(SYNC)
    wait("writer idle", lambda: meta("SELECT count(*) FROM dag_run WHERE dag_id='ora_pg_etl_sync' "
                                   "AND state='running'") == "0")
    pg("UPDATE etl.table_config SET retention_interval='1 day' WHERE id='crm__clients';")
    check = dict(project="crm", operation="check")
    finished(ADMIN, trigger(ADMIN, check, queued=True), "failed")
    assert record("crm__clients")["phase"] == "blocked"
    assert record("crm__products")["phase"] == "ready"
    assert meta("SELECT is_paused FROM dag WHERE dag_id='crm_load_clients'") == "t"
    trigger(ADMIN, dict(project="crm", operation="apply", flow_id="crm__clients"))
    assert pg("SELECT retention_interval=interval '3 days' FROM etl.table_config WHERE id='crm__clients';") == "t"
    assert record("crm__clients")["phase"] == "ready"
    assert meta("SELECT is_paused FROM dag WHERE dag_id='crm_load_clients'") == "t"
    pause(SYNC, False)
    log("drift blocked and repaired")
    attempt = probe("unknown")["attempt_id"]
    prior = payload()
    assert "|crm__products|unknown|" in prior[-1] and "|crm__products|ok|" in prior[-2]
    pause(PRODUCTS, False)
    number = trigger(PRODUCTS, queued=True)
    finished(PRODUCTS, number, "failed")
    pause(PRODUCTS)
    assert "требуется сверка предыдущей попытки" in execute("airflow", "bash", "-ec",
        'cat /opt/airflow/logs/dag_id=crm_load_products/run_id="$1"/task_id=load/*.log', "--", number)
    assert payload() == prior
    scope = dict(project="crm", flow_id="crm__products")
    trigger(ADMIN, dict(operation="reconcile_status", **scope))
    # Только для синтетического тестового сбоя. Сверяем цель с источником
    # и факт успешного COMMIT до явного снятия признака этой попытки.
    assert pg("""SET ROLE :"owner";
        SELECT count(*) FROM ((TABLE crm.products EXCEPT ALL TABLE oracle_crm.products)
            UNION ALL (TABLE oracle_crm.products EXCEPT ALL TABLE crm.products)) diff;""") == "0"
    trigger(ADMIN, dict(operation="reconcile_release", confirmed=True, attempt_id=attempt, **scope))
    assert meta("SELECT count(*) FROM variable WHERE key LIKE 'etl_reconcile_%'") == "0"
    log("reconciled", records=payload())


def reconcile_scope():
    """Имитирует смену БД между потерей ответа на COMMIT и ручной сверкой."""
    key = "billing__payments"
    payments = BILLING.with_name("billing__payments.yaml")
    original = payments.read_text()
    config = yaml.safe_load(original)
    config["postgres"] = "dwh"
    attempt = probe("payments")["attempt_id"]
    scope = dict(project="billing", flow_id=key)
    status = dict(operation="reconcile_status", **scope)
    release = dict(operation="reconcile_release", confirmed=True, attempt_id=attempt, **scope)
    pending = ("SELECT count(*) FROM variable WHERE starts_with(key,'etl_reconcile_') "
               f"AND val::json->>'attempt_id'='{attempt}'")
    assert meta(pending) == "1"
    try:
        write(payments, config)
        version(key, "pending")
        parsed(ADMIN, expected=probe("crm_labels")[ADMIN])
        number = trigger(ADMIN, status)
        assert meta(pending) == "1"
        from r11_faults import _task_log
        assert '"unknown_recorded": false' in _task_log(ADMIN, number, "admin")
        assert meta("SELECT is_paused FROM dag WHERE dag_id='billing_load_payments'") == "t"
        log("pending preserved after connection change")
    finally:
        write(payments, original)
    parsed(ADMIN, expected=probe("crm_labels")[ADMIN])
    trigger(ADMIN, status)
    # Сверка исходного приёмника и журнала до снятия тестового признака.
    assert pg("""SET ROLE :"owner";
        SELECT count(*) FROM ((TABLE billing.payments EXCEPT ALL TABLE oracle_billing.payments)
            UNION ALL (TABLE oracle_billing.payments EXCEPT ALL TABLE billing.payments)) diff;""",
        database="analytics") == "0"
    records = pg("""SELECT run_id,id,status,inserted,updated,deleted,new_versions
        FROM etl.run_log WHERE id='billing__payments' ORDER BY run_id;""", database="analytics").splitlines()
    assert "|billing__payments|unknown|" in records[-1] and "|billing__payments|ok|" in records[-2]
    trigger(ADMIN, release)
    assert meta(pending) == "0"
    version(key)
    assert meta("SELECT is_paused FROM dag WHERE dag_id='billing_load_payments'") == "t"
    log("reconciled original database", database="analytics", records=records)


def benchmark():
    """Отделяет длительность sync от ожидания scheduler и запуска процесса."""
    pause(SYNC)
    wait("sync idle", lambda: meta("SELECT count(*) FROM dag_run WHERE dag_id='ora_pg_etl_sync' "
                                  "AND state='running'") == "0")
    override = CRM / "crm__clients.yaml"
    dev = yaml.safe_load(override.read_text())
    dev["envs"]["DEV"]["retention_batch"] = 701
    write(override, dev)
    probe("busy")
    assert pg("SELECT retention_batch FROM etl.table_config WHERE id='crm__clients';") == "701"
    rows, ddl = [], []
    for number in range(100):
        target = f"crm.bench_{number:02d}"
        ddl.append(f"CREATE TABLE {target} (LIKE crm.clients INCLUDING ALL); "
                   f'GRANT SELECT, INSERT, UPDATE, DELETE ON {target} TO :"owner";')
        rows.append(dict(id=f"crm__bench_{number:02d}", postgres="dwh", direction="oracle2pg",
                         source="oracle_crm.clients", target=target, profile="State-full",
                         key_cols=["id"], schedule="0 8 * * *", timezone="UTC", enabled=True))
    rows[1].update(retention_col="updated_at", retention_interval="100 years")
    pg("\n".join(ddl))
    write(BILLING.parent, [])
    write(CRM, rows)
    initial = probe("measure")
    assert initial["status"] == ["committed"] * 100
    query = "SELECT id,xmin FROM etl.table_config WHERE id LIKE '%__bench_%' ORDER BY id;"
    before = dict(row.split("|") for row in pg(query).splitlines())
    assert len(before) == 100
    for _ in range(3):
        probe("parse")
        steady = probe("measure")
        assert steady["etl_connections"] == steady["etl_execute"] == 0
    rows[0]["safety_lag"] = "7 minutes"
    write(CRM, rows)
    changed = probe("measure")
    assert changed["status"] == ["committed"] + ["ok"] * 99
    after = dict(row.split("|") for row in pg(query).splitlines())
    assert before.keys() == after.keys()
    assert [key for key in before if before[key] != after[key]] == ["crm__bench_00"]
    wait("100 paused", lambda: meta("SELECT count(*) FROM dag WHERE dag_id LIKE '%_load_bench_%' "
                                    "AND is_active AND is_paused") == "100")
    verify_isolation()


def verify_isolation():
    """После подготовки 100 регистраций проверяет реальные очереди и успешную очистку."""
    def generations():
        return json.loads(meta("""
            SELECT jsonb_object_agg(val::jsonb->>'flow_id', val::jsonb->>'generation')
            FROM variable WHERE starts_with(key, 'ora_pg_etl_sync_DEV_')
              AND starts_with(val::jsonb->>'flow_id', 'crm__bench_') AND val::jsonb->>'phase'='ready'"""))

    before = generations()
    assert len(before) == 100
    write(CRM / "crm__bench_00.yaml", "[broken")
    labels = probe("crm_labels")
    parsed(ADMIN, expected=labels[ADMIN])
    parsed(SYNC, expected=labels[SYNC])
    parsed("crm_load_bench_01", expected=labels["crm_load_bench_01"])
    # Запуск sync из очереди проверяет сохранённый состав более 2000 символов.
    check = trigger(SYNC, queued=True)
    pause(SYNC, False)
    finished(SYNC, check, "failed")
    version("crm__bench_00", "blocked")
    pause(SYNC)
    del before["crm__bench_00"]
    assert generations() == before
    assert meta("SELECT count(*) FROM import_error") == "0"
    assert meta("SELECT count(*) FROM dag WHERE dag_id LIKE 'crm_load_bench_%' AND is_paused") == "100"
    # CronTriggerTimetable с catchup=False берёт последний момент cron
    # сразу после первого снятия паузы. Проверяем именно эти плановые запуски.
    meta("UPDATE dag SET is_paused=false WHERE dag_id LIKE 'crm_load_bench_%' AND dag_id <> 'crm_load_bench_00'")
    query = ("SELECT count(DISTINCT dag_id) FROM dag_run WHERE starts_with(dag_id,'crm_load_bench_') "
             "AND run_type='scheduled'")
    wait("99 завершённых запусков", lambda: meta(query + " AND state IN ('success','failed')") == "99", timeout=1800)
    assert meta(query + " AND state='success'") == "99"
    assert meta("SELECT count(*) FROM dag_run WHERE dag_id='crm_load_bench_00'") == "0"
    assert pg("""SELECT count(DISTINCT id) FROM etl.run_log WHERE starts_with(id,'crm__bench_')
                 AND status='ok' AND inserted=2 AND id <> 'crm__bench_00';""") == "99"
    assert generations() == before
    assert meta("SELECT count(*) FROM dag WHERE dag_id LIKE 'crm_load_bench_%' AND NOT is_paused") == "99"
    pg("INSERT INTO crm.bench_01 VALUES (9901,'old',timestamp '1800-01-01');")
    clean = trigger(RETENTION, queued=True)
    finished(RETENTION, clean, "failed")
    assert meta(f"SELECT state FROM task_instance WHERE run_id='{clean}' "
                "AND task_id='clean_crm__bench_01'") == "success"
    assert pg("SELECT count(*), count(*) FILTER (WHERE id=9901) FROM crm.bench_01;") == "2|0"
    log("bench verified", rows=100, changed=1, success=99, deleted=1, run_type="scheduled", clean=clean)


def main():
    """Запускает проверки в отдельной копии, оставляя исходные YAML в Git неизменными."""
    from r11_faults import fault_suite

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--xe", action="store_true")
    suites = dict(neighbors=neighbors, flows=flow_suite, admin=admin_suite, reconcile=reconcile_scope,
                  faults=fault_suite, isolation=isolation, shared=shared_server, bench=benchmark)
    parser.add_argument("--suite", choices=("all", "deletions", "views", *suites), default="all")
    args = parser.parse_args()
    if (ROOT / ".git").exists() or os.getenv("R11_DISPOSABLE") != str(ROOT):
        raise SystemExit("Только в отдельной временной копии по инструкции tests/README.md")
    verify_mounts("/container-entrypoint-initdb.d" if args.xe else "/opt/oracle/scripts/setup")
    started = fingerprint()
    log("start", container=started)
    version("crm__clients")
    # Оба набора меняют приёмники, нужные остальным в начальном виде.
    if args.suite in ("deletions", "views"):
        suites = {"deletions": deletions, "views": views}
    for name, function in suites.items():
        if args.suite in ("all", name):
            function()
            assert fingerprint() == started
            log("done", suite=name, container=started)


if __name__ == "__main__":
    main()
