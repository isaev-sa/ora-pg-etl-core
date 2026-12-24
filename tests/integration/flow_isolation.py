"""Приёмка на выделенной копии CRM с реальными DagRun и двумя сеансами PostgreSQL."""

import os

import yaml

from lab import verify_mounts
from r11_airflow import (
    ADMIN, DAGS, RETENTION, ROOT, SYNC, finished, log, meta, parsed, pause, pg, probe,
    record, trigger, version, wait, write,
)

FLOWS = DAGS / "crm/etl/config/flows"
A, B = "crm__products", "crm__clients"
CLIENTS = "crm_load_clients"


def publish(dag):
    """Дожидается привязки scheduler к текущей конфигурации."""
    parsed(dag, expected=probe("crm_labels")[dag])


def exercise():
    """В очереди меняет один ID. В каждой задаче проверяет фактическую фиксацию соседа."""
    if (ROOT / ".git").exists() or os.getenv("R11_DISPOSABLE") != str(ROOT):
        raise SystemExit("Требуется одноразовая копия")
    verify_mounts("/container-entrypoint-initdb.d")
    pause(SYNC)
    wait("idle", lambda: meta(f"SELECT count(*) FROM dag_run WHERE dag_id='{SYNC}' AND state='running'") == "0")
    a, b = FLOWS / f"{A}.yaml", FLOWS / f"{B}.yaml"
    original_a, original_b = a.read_text(), b.read_text()
    settings = yaml.safe_load(original_b)
    other = record("crm__export_results")
    old = record(A)
    initial = pg(f"SELECT row_to_json(s) FROM etl.table_state s WHERE id='{B}'")
    assert old["phase"] == "ready"
    for dag, batch in ((ADMIN, 703), (SYNC, 704)):
        pause(dag)
        write(a, original_a)
        settings["envs"]["DEV"]["retention_batch"] = batch
        write(b, settings)
        publish(dag)
        conf = dict(project="crm", operation="apply") if dag == ADMIN else {}
        run = trigger(dag, conf, queued=True)
        assert meta(f"SELECT state FROM dag_run WHERE run_id='{run}'") == "queued"
        write(a, "[broken")
        publish(dag)
        pause(dag, False)
        finished(dag, run, "failed")
        if dag == SYNC:
            pause(SYNC)
            version(A, "blocked")
        assert pg(f"SELECT retention_batch FROM etl.table_config WHERE id='{B}'") == str(batch)
        assert record(B)["phase"] == "ready" and record("crm__export_results") == other
        assert pg(f"SELECT row_to_json(s) FROM etl.table_state s WHERE id='{B}'") == initial
        log("queue", dag=dag, flow=B, batch=batch, generation=record(B)["generation"])
    assert meta("SELECT count(*) FROM import_error") == "0"
    generation = record(B)["generation"]
    settings["timezone"] = "UTC"
    write(b, settings)
    publish(CLIENTS)
    assert meta(f"SELECT is_paused FROM dag WHERE dag_id='{CLIENTS}'") == "t"
    pause(CLIENTS, False)
    parsed(RETENTION)
    run = trigger(RETENTION, queued=True)
    finished(RETENTION, run, "failed")
    assert meta(f"SELECT state FROM task_instance WHERE run_id='{run}' AND task_id='clean_{B}'") == "success"
    pause(CLIENTS)
    assert record(B)["generation"] == generation
    write(a, original_a)
    publish(ADMIN)
    trigger(ADMIN, dict(project="crm", operation="apply"))
    assert record(A)["generation"] != old["generation"]
    assert meta("SELECT is_paused FROM dag WHERE dag_id='crm_load_products'") == "t"
    assert record(B)["generation"] == generation
    write(b, original_b)
    probe("busy")
    fault = FLOWS / "crm__fault_in.yaml"
    write(fault, yaml.safe_load(original_a))
    probe("registration")
    probe("verify_registration")
    publish(ADMIN)
    trigger(ADMIN, dict(project="crm", flow_id="crm__fault_in", operation="check"))
    version("crm__fault_in")
    fault.unlink()
    log("isolation, retention, recovery, busy and unknown verified", preserved=other["generation"])


if __name__ == "__main__":
    exercise()
