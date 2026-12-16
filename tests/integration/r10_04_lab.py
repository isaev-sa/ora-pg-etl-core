"""Подготовка отдельного Compose Р10 и пробы монтирований, БД и повторного init."""

import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess

if not __debug__:
    raise SystemExit("Проверки требуют Python без оптимизации")

_ROOT = Path(__file__).resolve().parents[2]
_LAB = _ROOT / "docker/r10"
_PG_INIT = "/docker-entrypoint-initdb.d"


def _docker(*args, stdin=""):
    # Не включаем stdout/stderr в исключение: в них могут быть опции подключений.
    result = subprocess.run(["docker", *args], input=stdin, text=True, capture_output=True,
                            cwd=_LAB, timeout=180)
    if result.returncode:
        raise RuntimeError(f"Команда Docker завершилась с кодом {result.returncode}")
    return result.stdout.strip()


def _compose(*args, stdin=""):
    project = os.environ["COMPOSE_PROJECT_NAME"]
    return _docker("compose", "-f", "docker-compose.yml", "-p", project, *args, stdin=stdin)


def execute(service, *args, sql=""):
    """Возвращает stdout команды контейнера. При сбое скрывает текст команды и реквизиты."""
    return _compose("exec", "-T", service, *args, stdin=sql)


def pg(database, sql):
    """Выполняет тестовый SQL в независимом сеансе владельца БД, возвращает вывод psql."""
    if database not in {"dwh", "analytics", "airflow"}:
        raise ValueError("Неизвестная тестовая база")
    return execute("postgres", "psql", "-XqAt", "-v", "ON_ERROR_STOP=1",
                   "-U", "postgres", "-d", database, sql=sql)


def oracle(sql):
    """Запускает доверенный SQL на выделенной PDB через SQL*Plus, минуя FDW."""
    return execute("oracle", "bash", "-ec", """
        { printf 'define pdb=%s\\n' "$LAB_PDB"; cat; } | sqlplus -s -L / as sysdba
    """, sql="""
        whenever sqlerror exit failure rollback
        whenever oserror exit failure rollback
        set pagesize 0 verify off feedback off linesize 4000 trimout on
        alter session set container = &pdb;
    """ + sql + "\nexit success\n")


def _verify_files(service, remote, path, mounts):
    if mounts.get(remote) != (str(path.resolve()), False):
        raise AssertionError(f"{service}: проверьте путь и режим чтения {remote}")
    if path.is_dir():
        local = {
            str(Path(remote) / file.relative_to(path)): file
            for file in path.rglob("*")
            if file.is_file() and "__pycache__" not in file.parts
        }
        if service == "airflow" and remote.startswith("/opt/airflow/dags/"):
            actual = execute(service, "find", remote, "-type", "f")
            if set(actual.splitlines()) != local.keys():
                raise AssertionError(f"Отличается состав {remote}")
    else:
        local = {remote: path}
    if local:
        hashes = execute(service, "sha256sum", *local)
        if [row.split()[0] for row in hashes.splitlines()] != [
            sha256(file.read_bytes()).hexdigest() for file in local.values()
        ]:
            raise AssertionError(f"{service}: отличаются контрольные суммы {remote}")


def verify_mounts(setup):
    """Отклоняет чужие тома и устаревшие файлы до повторной инициализации."""
    expected = {
        "oracle": {setup: _LAB / "oracle"},
        "postgres": {_PG_INIT: _LAB / "postgres", "/etl": _ROOT / "etl/sql"},
        "airflow": {
            "/opt/airflow/dags/release": _LAB / (os.environ.get("R10_DAGS") or "bundle"),
            "/opt/airflow/dags/experiments": _LAB / (os.environ.get("R10_TEST_DAGS") or "experiments"),
            "/opt/airflow/dags/diagnostics": _LAB / "diagnostics",
            "/opt/airflow/r10_secrets.py": _LAB / "r10_secrets.py",
            "/opt/airflow/lab.sh": _LAB.parent / "airflow.sh",
            "/opt/airflow/tests": _ROOT / "tests/integration",
            "/opt/airflow/etl/scripts": _ROOT / "etl/scripts",
        },
    }
    for service, files in expected.items():
        container = _compose("ps", "-q", service)
        health, raw = _docker("inspect", "--format", "{{.State.Health.Status}} {{json .Mounts}}",
                              container).split(" ", 1)
        if health != "healthy":
            raise AssertionError(f"{service}: нет готовности")
        mounts = {m["Destination"]: (m["Source"], m["RW"]) for m in json.loads(raw)}
        for remote, path in files.items():
            _verify_files(service, remote, path, mounts)


def prepare(xe):
    """Проверяет версии, пути, среду, запускает init. Возвращает путь init в Oracle."""
    setup = "/container-entrypoint-initdb.d" if xe else "/opt/oracle/scripts/setup"
    verify_mounts(setup)
    version = oracle("select version_full from product_component_version where product like 'Oracle Database%';")
    assert version.startswith("21." if xe else "19.")
    assert pg("dwh", "SHOW server_version_num;") == "170005"
    env = os.environ.get("R10_ENV") or "dev"
    mode = os.environ.get("R10_SQL") or "multi"
    assert env in ("dev", "stage", "prod") and mode in ("single", "multi")
    assert execute("postgres", "printenv", "R10_ENV", "R10_SQL") == env + "\n" + mode
    assert execute("airflow", "printenv", "R10_ENV") == env
    for database in ("dwh", "analytics"):
        assert pg(database, """
            SELECT shobj_description(oid,'pg_database') FROM pg_database WHERE datname=current_database();
        """) == f"r10-{env}-{database}"
    print("Oracle", version, "PostgreSQL 17.5", pg("dwh", "SELECT public.oracle_diag();"))
    execute("oracle", "bash", setup + "/01_r10.sh")
    execute("postgres", "bash", _PG_INIT + "/01_r10.sh")
    return setup


def snapshot():
    """Считает хэш данных в двух БД и через FDW для сравнения до и после init."""
    digest = sha256()
    for database, tables in (
        ("dwh", ("crm.clients", "crm.results", "billing.clients", "billing.balances",
                 "oracle_crm.clients", "oracle_crm.results", "oracle_billing.clients", "oracle_billing.balances")),
        ("analytics", ("billing.payments", "oracle_billing.payments")),
    ):
        sql = "SELECT system_identifier FROM pg_control_system(); SET ROLE etl_owner;\n"
        for name in ("etl.table_config", "etl.table_state", "etl.row_state", "etl.run_log", *tables):
            sql += f"SELECT '{name}', row_to_json(t) FROM {name} t ORDER BY row_to_json(t)::text;\n"
        digest.update(pg(database, sql).encode())
    return digest.hexdigest()


def check_fdw():
    """Сверяет доступ к объектам, права Oracle и откат пробной записи в обе цели."""
    expected = {
        "dwh": (["crm_read", "crm_write", "billing_read", "billing_write"],
                ["oracle_crm.clients", "filter_crm.clients", "oracle_billing.clients", "filter_billing.clients"]),
        "analytics": (["billing_read"], ["oracle_billing.payments", "filter_billing.payments"]),
    }
    for database, (servers, sources) in expected.items():
        assert pg(database, "SELECT srvname FROM pg_foreign_server ORDER BY 1;").splitlines() == sorted(servers)
        if database == "dwh" and os.environ.get("R10_SQL") == "single":
            sources = sources[:2]
        visible = pg(database, "SET ROLE etl_owner; SELECT oid::regclass FROM etl.oracle_sources;")
        assert set(visible.splitlines()) == set(sources)
        if os.environ.get("R10_SQL") != "single":
            targets = {"oracle_crm.results", "oracle_billing.balances"} if database == "dwh" else set()
            visible = pg(database, "SET ROLE etl_owner; SELECT oid::regclass FROM etl.oracle_targets;")
            assert set(visible.splitlines()) == targets
    privileges = oracle("""
        select grantee || '.' || owner || '.' || table_name || '.' || privilege
        from dba_tab_privs where grantee in ('CRM_READER','CRM_WRITER','BILLING_READER','BILLING_WRITER');
    """)
    assert set(privileges.splitlines()) == {
        f"{project}_{role}.R10_{project}.{table}.{privilege}"
        for project, role, table in (
            ("CRM", "READER", "CLIENTS"), ("CRM", "WRITER", "RESULTS"),
            ("BILLING", "READER", "CLIENTS"), ("BILLING", "READER", "PAYMENTS"),
            ("BILLING", "WRITER", "BALANCES"),
        )
        for privilege in (("SELECT",) if role == "READER" else ("SELECT", "INSERT", "DELETE"))
    }
    probe_sql = """
        SELECT count(*) FROM r10_crm.results WHERE id=-100004;
        SELECT count(*) FROM r10_billing.balances WHERE id=-100004;
    """
    assert oracle(probe_sql).split() == ["0", "0"]
    for target in ("oracle_crm.results", "oracle_billing.balances"):
        assert pg("dwh", f"""
            BEGIN;
            SET LOCAL ROLE etl_owner;
            INSERT INTO {target} (id,label) VALUES (-100004,'probe');
            SELECT count(*) FROM {target} WHERE id=-100004;
            DELETE FROM {target} WHERE id=-100004;
            SELECT count(*) FROM {target} WHERE id=-100004;
            INSERT INTO {target} (id,label) VALUES (-100004,'rollback');
            SELECT count(*) FROM {target} WHERE id=-100004;
            ROLLBACK;
        """) == "1\n0\n1"
    assert oracle(probe_sql).split() == ["0", "0"]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--xe", action="store_true")
    args = parser.parse_args()
    before = snapshot()
    for _ in range(2):
        prepare(args.xe)
        assert before == snapshot()
        print("init OK", before)
    check_fdw()
    print("FDW OK")
