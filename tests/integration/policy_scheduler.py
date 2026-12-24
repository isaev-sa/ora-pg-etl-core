"""Адресный отзыв разрешения на отдельной копии Airflow с Oracle XE."""
import json
import os
from pathlib import Path

from lab import execute, verify_mounts
from r11_airflow import ADMIN, DAGS, ROOT, finished, meta, pause, record, trigger, version, wait, write
from r11_faults import _task_log


def main():
    """Проверяет метки соседей, отзыв допуска, журнал admin и ручную паузу после возврата."""
    if (ROOT / ".git").exists() or Path.cwd() != ROOT / "docker" or os.getenv("R11_DISPOSABLE") != str(ROOT):
        raise SystemExit("Для проверки нужна одноразовая копия")
    verify_mounts("/container-entrypoint-initdb.d")
    path = DAGS / "ora_pg_etl/policy.json"
    original = path.read_text()
    rows = json.loads(original)
    crm = next(r for r in rows if r["project"] == "crm" and r["env"] == "DEV")
    target = "crm__export_results"
    neighbors = ["crm__clients", "crm__products", "billing__clients"]

    def publish(content):
        write(path, content)
        execute("airflow", "bash", "/opt/airflow/lab.sh", "--policy-only")

    def label():
        return meta("SELECT data->'dag'->'tasks'->0->>'_task_display_property_value' "
                    "FROM serialized_dag WHERE dag_id='ora_pg_etl_admin'")

    def pauses():
        return meta("SELECT dag_id,is_paused FROM dag WHERE dag_id IN "
                    "('crm_load_clients','crm_load_products','billing_load_clients') ORDER BY dag_id")

    old = version(target)
    stable = {key: version(key) for key in neighbors}
    operator_pause = meta("SELECT is_paused FROM dag WHERE dag_id='crm_load_products'") == "t"
    pause("crm_load_products", False)
    initial_pauses = pauses()
    initial = label()
    try:
        crm["sources"].reverse()
        # Новые чужие разрешения не меняют метки уже подтверждённых ID.
        for name in ("extra", "another"):
            crm["reads"].append(dict(relation="oracle_crm." + name, server="crm_read", system="xe_dev",
                                     pdb="XEPDB1", schema="R10_CRM", table=name.upper()))
        publish(json.dumps(rows, indent=2))
        trigger(ADMIN, dict(project="crm", operation="apply"))
        assert label() == initial
        assert record(target)["generation"] == old
        assert stable == {key: record(key)["generation"] for key in neighbors}
        assert pauses() == initial_pauses
        previous = label()
        crm["reads"].reverse()
        publish(json.dumps(rows, indent=2))
        trigger(ADMIN, dict(project="crm", operation="apply"))
        assert label() == previous
        assert record(target)["generation"] == old
        assert stable == {key: record(key)["generation"] for key in neighbors}
        assert pauses() == initial_pauses
        previous = label()
        crm["writes"].clear()
        publish(json.dumps(rows, indent=2))
        wait("admin прочитал отзыв", lambda: label() and label() != previous)
        wait("отзыв только экспорта", lambda: record(target).get("phase") == "blocked")
        run = trigger(ADMIN, dict(project="crm", operation="check", flow_id=target), queued=True)
        finished(ADMIN, run, "failed")
        output = _task_log(ADMIN, run, "admin")
        reports = [json.JSONDecoder().raw_decode(line.split("ETL_ADMIN ", 1)[1])[0]
                   for line in output.splitlines() if "ETL_ADMIN {" in line]
        assert any(report.get("postgres") == "dwh" and any(target + " — check / policy" in item
                   for item in report.get("messages", [])) for report in reports), reports
        assert not any(token in str(reports) for token in ("crm_write", "pg_dwh_dev", "TestR12Shared"))
        assert stable == {key: record(key)["generation"] for key in neighbors}
        assert pauses() == initial_pauses
    finally:
        publish(original)
        pause("crm_load_products", operator_pause)
    version(target, previous=old)
    assert meta("SELECT is_paused FROM dag WHERE dag_id='crm_load_export_results'") == "t"
    assert stable == {key: record(key)["generation"] for key in neighbors}
    print("Airflow: добавление и перестановка сохранили поколения, отзыв затронул один ID, "
          "проверены журнал admin, новое поколение и пауза", flush=True)


if __name__ == "__main__":
    main()
