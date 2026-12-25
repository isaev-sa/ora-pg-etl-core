"""Отзыв права PostgreSQL на отдельной копии Airflow с Oracle XE."""
import json
import os
from pathlib import Path

from lab import pg, verify_mounts
from r11_airflow import ADMIN, DAGS, ROOT, finished, meta, pause, record, trigger, version, wait, write
from r11_faults import _task_log


def main():
    """Проверяет метки соседей, отзыв допуска, журнал admin и ручную паузу после возврата."""
    if (ROOT / ".git").exists() or Path.cwd() != ROOT / "docker" or os.getenv("R11_DISPOSABLE") != str(ROOT):
        raise SystemExit("Для проверки нужна одноразовая копия")
    verify_mounts("/container-entrypoint-initdb.d")
    target = "crm__export_results"
    neighbors = ["crm__clients", "crm__products", "billing__clients"]

    def pauses():
        return meta("SELECT dag_id,is_paused FROM dag WHERE dag_id IN "
                    "('crm_load_clients','crm_load_products','billing_load_clients') ORDER BY dag_id")

    old = version(target)
    stable = {key: version(key) for key in neighbors}
    operator_pause = meta("SELECT is_paused FROM dag WHERE dag_id='crm_load_products'") == "t"
    pause("crm_load_products", False)
    initial_pauses = pauses()
    try:
        pg("REVOKE USAGE ON FOREIGN SERVER crm_write FROM airflow_fdw")
        run = trigger(ADMIN, dict(project="crm", operation="check", flow_id=target), queued=True)
        finished(ADMIN, run, "failed")
        output = _task_log(ADMIN, run, "admin")
        reports = [json.JSONDecoder().raw_decode(line.split("ETL_ADMIN ", 1)[1])[0]
                   for line in output.splitlines() if "ETL_ADMIN {" in line]
        assert any(report.get("postgres") == "dwh" and any(target + " — check / target" in item
                   for item in report.get("messages", [])) for report in reports), reports
        assert not any(token in str(reports) for token in ("crm_write", "pg_dwh_dev", "TestR12Shared"))
        assert stable == {key: record(key)["generation"] for key in neighbors}
        assert pauses() == initial_pauses
    finally:
        pg("GRANT USAGE ON FOREIGN SERVER crm_write TO airflow_fdw")
        pause("crm_load_products", operator_pause)
    version(target, previous=old)
    assert meta("SELECT is_paused FROM dag WHERE dag_id='crm_load_export_results'") == "t"
    assert stable == {key: record(key)["generation"] for key in neighbors}
    print("Airflow: отзыв USAGE затронул один ID, "
          "проверены журнал admin, новое поколение и пауза", flush=True)


if __name__ == "__main__":
    main()
