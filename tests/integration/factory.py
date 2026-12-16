"""Р9.5. Только для отдельного проекта Compose со штатным dev, без запусков DAG."""

import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import subprocess
from tempfile import TemporaryDirectory
from unittest.mock import patch

import yaml

from config_demo import CONFIG, cli
from config_objects import lab_names
from fixtures import snapshot
from lab import execute, verify_mounts
from load import LOADED, fixtures, observe, targets
from unknown import metadata

PROBE = "/opt/airflow/tests/airflow_factory.py"


def _isolated():
    assert os.environ["COMPOSE_PROJECT_NAME"]
    assert not metadata("""
        SELECT dag_id FROM dag WHERE NOT is_paused
        UNION ALL SELECT dag_id FROM dag_run
        UNION ALL SELECT dag_id FROM xcom
        UNION ALL SELECT key FROM variable WHERE starts_with(key, 'etl_reconcile_');
    """), "Нужен выделенный проект с паузой на всех DAG, без запусков, XCom и признаков сверки"


def _copy(directory):
    shutil.copytree(CONFIG, directory, dirs_exist_ok=True)
    directory.chmod(0o755)
    path = directory / "integrations.base.yaml"
    rows = yaml.safe_load(path.read_text(encoding="utf-8"))
    extra = "a" * 237
    rows.append(dict(rows[1], id=extra, schedule="0 9 * * *", timezone="Asia/Tokyo", postgres_conn_id="east"))
    path.write_text(yaml.safe_dump(rows), encoding="utf-8")
    overrides = [
        dict(id="in", enabled=True, schedule="0 9 * * *", timezone="America/New_York", postgres_conn_id="west"),
        dict(id="out", enabled=False),
        dict(id=extra, enabled=True),
    ]
    for name, contents in {
        "r95": overrides,
        "base": [],
        "bad_cron": overrides + [dict(id="in_full", schedule="0 1 31 2 *")],
        "bad_zone": overrides + [dict(id="in_full", timezone="Nowhere/Invalid")],
        "duplicate": overrides + [dict(id="out", enabled=True)],
    }.items():
        (directory / "envs" / f"{name}.yaml").write_text(yaml.safe_dump(contents), encoding="utf-8")


def _probe(mode):
    digest = sha256(Path(__file__).with_name("airflow_factory.py").read_bytes()).hexdigest()
    assert execute("airflow", "sha256sum", PROBE).split()[0] == digest
    output = execute("airflow", "python", PROBE, mode)
    for line in output.splitlines():
        if not line.startswith("["):
            print(line)


def _discovery(setup, mode):
    verify_mounts(setup)
    assert execute("airflow", "airflow", "dags", "list-import-errors", "-o", "json") == "[]"
    if mode == "dev":
        dags = json.loads(execute("airflow", "airflow", "dags", "list", "-o", "json"))
        assert sorted(d["dag_id"] for d in dags) == ["etl_load_in", "etl_load_out"]
    _probe(mode)
    if mode == "copy":
        assert metadata("SELECT length(name) FROM ab_view_menu WHERE name='DAG:etl_load_' || repeat('a',237);") == "250"
    _isolated()


def _remount(setup, mode):
    subprocess.run(["docker", "compose", "up", "-d", "--no-build", "--no-deps", "--wait", "airflow"],
                   check=True, timeout=350)
    _discovery(setup, mode)


def _loads():
    with fixtures():
        before, history, other, logs, _ = observe()
        _probe("run")
        current, rows, untouched, records, _ = observe()
        assert (history, other, logs) == (rows, untouched, records[:-2])
        assert targets() == LOADED
        for row, (flow, direction) in zip(records[-2:], (("in", "oracle2pg"), ("out", "pg2oracle")), strict=True):
            assert (row["id"], row["direction"], row["profile"]) == (flow, direction, "State-replace")
            assert row["status"] == "ok" and row["error"] is None
            assert [row[key] for key in ("inserted", "updated", "deleted", "new_versions")] == [2, 0, 1, 0]
            before[flow].update(last_run_id=row["run_id"], updated_at=current[flow]["updated_at"])
            print(row["run_id"], flow, row["status"], LOADED[flow])
        assert current == before


def check(xe):
    """Проверяет смену YAML без применения в БД, затем запускает операторы dev."""
    _isolated()
    assert execute("airflow", "printenv", "ETL_ENV") == "dev"
    for path in ("integrations.base.yaml", "envs/dev.yaml"):
        assert execute("airflow", "sha256sum", "/opt/airflow/etl/config/" + path).split()[0] == sha256(
            (CONFIG / path).read_bytes()).hexdigest()
    lab_names(xe)
    cli("check")
    setup = "/container-entrypoint-initdb.d" if xe else "/opt/oracle/scripts/setup"
    before = snapshot({})
    _discovery(setup, "dev")
    with TemporaryDirectory() as tmp:
        _copy(Path(tmp))
        try:
            with patch.dict(os.environ, ETL_CONFIG_DIR=tmp, ETL_ENV="r95"):
                _remount(setup, "copy")
        finally:
            _remount(setup, "dev")
    assert snapshot({}) == before
    _loads()
    _isolated()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--xe", action="store_true")
    check(parser.parse_args().xe)
