"""Общие операции интеграционных тестов на выделенном контуре Compose."""

from hashlib import sha256
import json
import os
from pathlib import Path
import re
import subprocess

if not __debug__:
    raise SystemExit("Проверки требуют Python без -O и PYTHONOPTIMIZE")


def execute(service, *args, sql="", failure=False, stderr_log=None):
    """Возвращает вывод Compose, при необходимости сохраняет stderr даже при ошибке."""
    try:
        result = subprocess.run(
            ["docker", "compose", "exec", "-T", service, *args],
            input=sql, text=True, capture_output=True, timeout=120,
        )
    except subprocess.TimeoutExpired as exc:
        if stderr_log is not None and exc.stderr:
            # При таймауте даже с text=True приходят байты, иногда до середины символа.
            stderr_log.write(exc.stderr.decode(errors="replace"))
        raise
    if stderr_log is not None:
        stderr_log.write(result.stderr)
    if bool(result.returncode) != failure:
        raise AssertionError(result.stdout + result.stderr)
    return (result.stdout + result.stderr if failure else result.stdout).strip()


PG_COMMAND = ["postgres", "bash", "-ec", """
        PGTZ=UTC psql -XqAt -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" \
          -v app="$APP_SCHEMA" -v runner="$ETL_RUNNER" -v owner="$ETL_OWNER" \
          -v src="$READ_SCHEMA" -v dst="$WRITE_SCHEMA" -v filt="$FILTER_SCHEMA" \
          -v app_owner="$APP_OWNER" -v rs="$READ_SERVER" -v ws="$WRITE_SERVER"
    """]


def pg(sql, failure=False):
    """Выполняет SQL в отдельной сессии psql, при ожидаемом отказе возвращает и stderr."""
    return execute(*PG_COMMAND, sql=sql, failure=failure)


def oracle(sql, *, reader=False):
    """Читает результат SQL*Plus вне сессии FDW. При ошибке SQL откатывает транзакцию."""
    login = "$LAB_READER/$READ_PASS" if reader else "$LAB_WRITER/$WRITE_PASS"
    return execute("oracle", "bash", "-ec", f"""
        {{ echo "define lab_owner=$LAB_OWNER"; cat; }} |
            sqlplus -s -L "{login}@//localhost:1521/$LAB_PDB"
    """, sql="""
        whenever sqlerror exit failure rollback
        whenever oserror exit failure rollback
        set pagesize 0 verify off feedback off linesize 4000 trimout on
        alter session set current_schema = &lab_owner;
    """ + sql + "\nexit success\n")


def state(flow):
    """Возвращает всю строку состояния тестового потока или None до первого запуска."""
    row = pg(f"SELECT row_to_json(s) FROM etl.table_state s WHERE id='{flow}';")
    return json.loads(row) if row else None


def last_run_id():
    """Возвращает границу журнала перед опытом на выделенном стенде."""
    return int(pg("SELECT coalesce(max(run_id),0) FROM etl.run_log;"))


def check_log(last, flow, profile, direction, counts, message=None):
    """Проверяет единственную новую попытку и возвращает её запись для сверки состояния."""
    log = json.loads(pg(f"""
        SELECT row_to_json(r) FROM (
            SELECT l.*, started_at <= finished_at AS time_ordered
            FROM etl.run_log l WHERE run_id > {last}
        ) r;
    """))
    assert (log["id"], log["profile"], log["direction"]) == (flow, profile, direction), log
    assert log.pop("time_ordered") is True, log
    assert tuple(log[k] for k in ("inserted", "updated", "deleted", "new_versions")) == counts, log
    if message:
        assert log["status"] == "error" and message in log["error"], log
    else:
        assert log["status"] == "ok" and log["error"] is None, log
    return log


def full_probe(flow, profile, direction, counts, *, setup, readback):
    """Возвращает строки пробы полного профиля. Сверяет результат до отката и сохранность после."""
    before, last = state(flow), last_run_id()
    output = pg(f"""
        BEGIN;
        {setup}
        SET LOCAL ROLE :"runner";
        CALL etl.load('{flow}');
        RESET ROLE;
        SELECT json_build_array(r,s) FROM etl.run_log r JOIN etl.table_state s USING (id)
        WHERE r.id='{flow}' AND r.run_id=s.last_run_id AND r.run_id>{last}
          AND r.started_at <= r.finished_at;
        {readback}
        ROLLBACK;
    """)
    record, _, rows = output.partition("\n")
    log, after = json.loads(record)
    assert (log["profile"], log["direction"], log["status"], log["error"]) == (
        profile, direction, "ok", None
    ), log
    assert tuple(log[k] for k in ("inserted", "updated", "deleted", "new_versions")) == counts, log
    previous = before or {}
    assert after["last_watermark"] == previous.get("last_watermark"), after
    assert after["last_load_id"] == previous.get("last_load_id"), after
    assert after["updated_at"] != previous.get("updated_at"), after
    assert state(flow) == before and last_run_id() == last
    print("rolled back", log, before, after)
    return rows


def _verify_airflow(root):
    env = os.environ.get("ETL_ENV") or "dev"
    if not re.fullmatch(r"[A-Za-z0-9_-]+", env) or execute("airflow", "printenv", "ETL_ENV") != env:
        raise AssertionError("airflow: проверьте ETL_ENV и пересоздайте контейнер")
    # Compose разрешает относительные пути от каталога docker-compose.yml.
    config = root / "docker" / (os.environ.get("ETL_CONFIG_DIR") or "../etl/config")
    home = Path("/opt/airflow")
    files = {
        home / "lab.sh": root / "docker/airflow.sh",
        home / "lab_secrets.py": root / "docker/lab_secrets.py",
        home / "etl/scripts/config.py": root / "etl/scripts/config.py",
        home / "etl/config/integrations.base.yaml": config / "integrations.base.yaml",
        home / f"etl/config/envs/{env}.yaml": config / "envs" / f"{env}.yaml",
    }
    # Лишний файл старой фабрики тоже может создать DAG, даже при пустом etl/dags.
    dags = root / "etl/dags"
    expected = {home / "dags" / path.relative_to(dags): path for path in dags.rglob("*.py")}
    mounted = execute("airflow", "find", str(home / "dags"), "-name", "*.py")
    if set(map(Path, mounted.splitlines())) != expected.keys():
        raise AssertionError("airflow: отличается состав /opt/airflow/dags")
    files.update(expected)
    hashes = execute("airflow", "sha256sum", *map(str, files))
    actual = {Path(name): digest for digest, name in (row.split(maxsplit=1) for row in hashes.splitlines())}
    for remote, path in files.items():
        if sha256(path.read_bytes()).hexdigest() != actual.get(remote):
            raise AssertionError(f"airflow: отличается {remote}")


def verify_mounts(setup):
    """Отклоняет контейнеры с файлами другой рабочей копии до изменения данных."""
    root = Path(__file__).resolve().parents[2]
    for service, local, remote, names in [
        ("oracle", "docker/oracle/init", setup, ("01_lab.sh", "lab.sql.in")),
        ("postgres", "docker/postgres/init", "/docker-entrypoint-initdb.d",
         ("01_lab.sh", "sql/lab.sql")),
        ("postgres", "etl/sql", "/etl",
         ("01_schema.sql", "02_load_oracle2pg.sql", "03_load_pg2oracle.sql", "04_retention.sql")),
        ("airflow", "tests/integration", "/opt/airflow/tests", ("failure_dag.py", "airflow_probe.py")),
    ]:
        for name in names:
            digest = sha256((root / local / name).read_bytes()).hexdigest()
            mounted = execute(service, "sha256sum", f"{remote}/{name}").split()[0]
            if digest != mounted:
                raise AssertionError(f"{service}: отличается {remote}/{name}")
    _verify_airflow(root)


def initialize(setup):
    """Повторяет установку с проверенных монтируемых каталогов обеих СУБД."""
    execute("oracle", "bash", f"{setup}/01_lab.sh")
    execute("postgres", "bash", "/docker-entrypoint-initdb.d/01_lab.sh")


def prepare(xe):
    """Проверяет версию СУБД и применяет текущий SQL даже на сохранённом томе."""
    version = oracle("select version_full from product_component_version "
                     "where product like 'Oracle Database%';")
    major = "21" if xe else "19"
    if not version.startswith(major + "."):
        raise AssertionError(f"Ожидается Oracle {major}, получено {version!r}")
    postgres = pg("SHOW server_version_num;")
    if postgres != "170005":
        raise AssertionError(f"Ожидается PostgreSQL 17.5, получено {postgres!r}")
    print("Oracle", version)
    setup = "/container-entrypoint-initdb.d" if xe else "/opt/oracle/scripts/setup"
    verify_mounts(setup)
    initialize(setup)
    print(pg("SELECT public.oracle_diag();"))
    return setup
