"""Сборки ФТ-39 и управление только выделенным стендом Р10.12."""

from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time

import yaml

from r10_04_lab import execute, pg, verify_mounts

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from etl.scripts.build_dags import build_dags

OUT = ROOT / "test-results/r10_12"
SRC = ROOT / "tests/fixtures/r10"
REMOTE = "/opt/airflow/dags/release"
POLICY = Path(__file__).with_name("r10_12_policy.py")
ADMIN = "ora_pg_etl_admin"
CLEAN = "ora_pg_etl_retention"
CRM = "crm_load_clients"
BILL = "billing_load_clients"
RESULTS = "crm_load_export_results"
BALANCES = "billing_load_export_balances"
PEER = "crm_load_peer"
PAYMENTS = "billing_load_payments"


def check_context():
    """Отказывается работать вне отдельного проекта и при отключённых проверках."""
    if (not __debug__ or not os.environ["COMPOSE_PROJECT_NAME"].startswith("orar1012")
            or os.environ["R10_SQL"] != "multi" or os.environ["R10_ENV"] != "dev"
            or os.environ.get("R10_SWAP") or Path.cwd() != ROOT):
        raise SystemExit("Нужен чистый multi-стенд Р10.12 в DEV без оптимизации")


def digest(path):
    """Возвращает SHA-256 файла как в протоколе Р10.11."""
    return sha256(path.read_bytes()).hexdigest()


def _save(path, data):
    path.write_text(yaml.safe_dump(data, sort_keys=False), encoding="utf-8")


def build(name):
    """Создаёт отдельное дерево. Повторное использование запрещено."""
    directory = OUT / name
    source = OUT / ("src_" + name)
    shutil.copytree(SRC / "02/shared", source)
    crm = source / "crm/etl/config"
    billing = source / "billing/etl/config"

    def read(path):
        return yaml.safe_load(path.read_text(encoding="utf-8"))

    if name != "shared":
        dev = crm / "envs/dev.yaml"
        data = read(dev)
        data["integrations"][0]["retention_batch"] = 2
        _save(dev, data)
    if name in ("extended", "conflict", "foreign"):
        path = crm / "integrations.base.yaml"
        base = read(path)
        peer = dict(base[0], id="crm__peer", enabled=True, source="filter_crm.clients")
        if name != "conflict":
            for key in ("retention_col", "retention_interval", "retention_batch"):
                peer.pop(key)
        if name == "foreign":
            peer["target"] = "billing.clients"
        _save(path, base + [peer])
    if name in ("extended", "partial"):
        path = billing / "envs/dev.yaml"
        data = read(path)
        data["integrations"].append(dict(id="billing__payments", enabled=True,
                                        retention_col="updated_at", retention_interval="7 days"))
        _save(path, data)
    if name == "partial":
        (crm / "envs/dev.yaml").unlink()
    broken = name in ("conflict", "foreign", "partial")
    result = build_dags(source, SRC / "03/policy.json", directory, diagnostic=broken)
    assert set(result.errors) == ({"crm"} if broken else set()), result.errors
    checksum = digest(directory / "ora_pg_etl.sha256")
    if name == "shared":
        assert checksum == "0519eef446f8793aded705d4be967d94a976893b252b799b05532e1abcc61762"
    print("build", name, result.version, checksum, result.errors.get("crm", ())[:1])


def wait(check, timeout=120):
    """Ждёт подтверждения из независимого сеанса, прерывает опыт по таймауту."""
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        result = check()
        if result:
            return result
        time.sleep(0.6)
    raise TimeoutError(check)


def meta(sql):
    """Возвращает ответ psql из отдельного подключения к metastore."""
    return pg("airflow", sql)


def mount(name, schedule=False, bench=False):
    """Меняет только контейнер Airflow. В опыте со сменой версии DagRun на паузе."""
    assert not meta("SELECT dag_id FROM dag WHERE NOT is_paused; SELECT 1 FROM dag_run WHERE state='running';")
    folder = OUT / name / "dags"
    os.environ["R10_DAGS"] = str(folder)
    settings = {
        "AIRFLOW__CORE__DEFAULT_TASK_RETRY_DELAY": "4",
        "AIRFLOW__SCHEDULER__MIN_FILE_PROCESS_INTERVAL": "4",
        "AIRFLOW__CORE__MIN_SERIALIZED_DAG_UPDATE_INTERVAL": "1",
        "AIRFLOW__SCHEDULER__PARSING_CLEANUP_INTERVAL": "4",
        "AIRFLOW__SCHEDULER__DAG_DIR_LIST_INTERVAL": "5",
        "AIRFLOW__SCHEDULER__USE_JOB_SCHEDULE": str(schedule),
    }
    local = "/opt/airflow/airflow_local_settings.py"
    service = {"environment": settings, "volumes": [f"{POLICY}:{local}:ro"]}
    if bench:
        service.pop("volumes")
    subprocess.run(["docker", "compose", "-f", os.environ["COMPOSE_FILE"], "-f", "-",
                    "up", "-d", "--no-build", "--no-deps", "--force-recreate", "--wait", "airflow"],
                   input=json.dumps({"services": {"airflow": service}}), check=True, text=True, timeout=360)
    verify_mounts(os.environ.get("LAB_SETUP", "/opt/oracle/scripts/setup"))
    if not bench:
        assert execute("airflow", "sha256sum", local).split()[0] == digest(POLICY)
        execute("airflow", "bash", "-ec", f"cd {REMOTE}; sha256sum -c --quiet -",
                sql=(folder.parent / "ora_pg_etl.sha256").read_text())
    print("mounted", name, "schedule", schedule)


if __name__ == "__main__":
    check_context()
    if sys.argv[1] == "prepare":
        for variant in ("shared", "changed", "extended", "conflict", "foreign", "partial"):
            build(variant)
    else:
        mount(sys.argv[1], "--schedule" in sys.argv)
