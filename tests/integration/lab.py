"""Общие операции интеграционных тестов на выделенном контуре Compose."""

import argparse
from hashlib import sha256
import json
from pathlib import Path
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


# Переменные psql на этом соединении нужны для имён объектов в SQL-пробах.
# Для установки ядра init открывает собственный сеанс с тремя массивами.
PG_COMMAND = ["postgres", "bash", "-ec", """
        # В single контрольные запреты проверяются на неиспользуемой etl_runner.
        restricted=$ETL_RUNNER
        runner_login=r10_crm
        if [[ "$1" = dwh && "${R12_MODE:-}" = single ]]; then
            ETL_OWNER=airflow_fdw ETL_RUNNER=airflow_fdw runner_login=airflow_fdw
        fi
        PGTZ=UTC psql -XqAt -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$1" \
          -v ora="$LAB_OWNER" -v runner_login="$runner_login" \
          -v app="$APP_SCHEMA" -v restricted="$restricted" -v runner="$ETL_RUNNER" -v owner="$ETL_OWNER" \
          -v src="$READ_SCHEMA" -v dst="$WRITE_SCHEMA" -v filt="$FILTER_SCHEMA" \
          -v app_owner="$APP_OWNER" -v rs="$READ_SERVER" -v ws="$WRITE_SERVER"
    """, "--", "dwh"]


def pg(sql, failure=False, *, database="dwh"):
    """Выполняет SQL в отдельной сессии psql, при ожидаемом отказе возвращает и stderr."""
    if database not in {"dwh", "analytics", "airflow"}:
        raise ValueError("Неизвестная БД тестового контура")
    return execute(*PG_COMMAND[:-1], database, sql=sql, failure=failure)


def oracle(sql, *, reader=False):
    """Читает результат SQL*Plus вне сессии FDW. При ошибке SQL откатывает транзакцию."""
    login = "$LAB_READER/$READ_PASS" if reader else "$LAB_WRITER/$WRITE_PASS"
    return execute("oracle", "bash", "-ec", f"""
        login="{login}"
        if [[ "$READ_SERVER" == "$WRITE_SERVER" ]]; then login="$LAB_SHARED/$SHARED_PASS"; fi
        {{ echo "define lab_owner=$LAB_OWNER"; cat; }} |
            sqlplus -s -L "$login@//localhost:1521/$LAB_PDB"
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


def _expected_policy(data):
    # Независимо сверяем подстановку с фактическим ID кластера из PostgreSQL.
    def unique_fields(pairs):
        fields = dict(pairs)
        if len(fields) != len(pairs):
            raise AssertionError("policy.json: повтор поля")
        return fields

    rows = json.loads(data.decode("utf-8"), object_pairs_hook=unique_fields)
    cluster = pg("SELECT system_identifier FROM pg_catalog.pg_control_system();")
    for rule in rows:
        if rule["env"] == "DEV":
            if rule.get("installation") != "7400000000000000001":
                raise AssertionError("policy.json: изменён ID тестового кластера DEV")
            rule["installation"] = cluster
    return (json.dumps(rows, ensure_ascii=False, indent=2) + "\n").encode("utf-8")


def _verify_files(service, path, remote):
    if path.is_dir():
        files = {remote / file.relative_to(path): file for file in path.rglob("*")
                 if file.is_file() and "__pycache__" not in file.parts}
        # В минимальном образе Oracle нет find. Bash есть во всех трёх образах.
        mounted = execute(service, "bash", "-ec", """
            shopt -s globstar dotglob nullglob
            for file in "$1"/**; do
              if [[ -f "$file" && "$file" != */__pycache__/* ]]; then
                echo "$file"
              fi
            done
        """, "--", str(remote))
        if set(map(Path, mounted.splitlines())) != files.keys():
            raise AssertionError(f"{service}: отличается состав {remote}")
    else:
        files = {remote: path}
    hashes = execute(service, "sha256sum", *map(str, files))
    actual = {Path(name): digest for digest, name in (row.split(maxsplit=1) for row in hashes.splitlines())}
    for name, local in files.items():
        data = local.read_bytes()
        if service == "airflow" and name == Path("/opt/airflow/dags/ora_pg_etl/policy.json"):
            data = _expected_policy(data)
        if sha256(data).hexdigest() != actual.get(name):
            raise AssertionError(f"{service}: отличается {name}")


def verify_mounts(setup, *, airflow=True):
    """Проверяет готовность и привязку файлов к текущей рабочей копии до изменения данных."""
    root = Path(__file__).resolve().parents[2]
    expected = {
        "oracle": {setup: "docker/oracle/init"},
        "postgres": {"/docker-entrypoint-initdb.d": "docker/postgres/init", "/etl": "etl/sql"},
        "airflow": {
            "/opt/airflow/dags": "etl/airflow_dags",
            "/opt/airflow/lab-template": "etl/airflow_dags/ora_pg_etl",
            "/opt/airflow/lab_secrets.py": "docker/lab_secrets.py",
            "/opt/airflow/lab.sh": "docker/airflow.sh",
        },
    }
    # При подготовке Р12 обе БД проверяются до первого запуска scheduler.
    if not airflow:
        del expected["airflow"]
    for service, paths in expected.items():
        container = subprocess.check_output(["docker", "compose", "ps", "-q", service],
                                            text=True, timeout=30).strip()
        health, raw = subprocess.check_output([
            "docker", "inspect", "--format", "{{.State.Health.Status}} {{json .Mounts}}", container,
        ], text=True, timeout=30).split(" ", 1)
        if health != "healthy":
            raise AssertionError(f"{service}: нет готовности")
        mounts = {m["Destination"]: (m["Source"], m["RW"]) for m in json.loads(raw)}
        for remote, local in paths.items():
            path = root / local
            if mounts.get(remote) != (str(path), False):
                raise AssertionError(f"{service}: проверьте путь и режим чтения {remote}")
            _verify_files(service, path, Path(remote))


def initialize(setup):
    """Повторяет установку с проверенных монтируемых каталогов обеих СУБД."""
    execute("oracle", "bash", f"{setup}/01_lab.sh")
    execute("postgres", "bash", "/docker-entrypoint-initdb.d/01_lab.sh")


def _check_installation(xe, *, airflow=True):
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
    verify_mounts(setup, airflow=airflow)
    return setup


def prepare(xe, *, airflow=True):
    """Сверяет версии и монтирования, применяет SQL. Для проб без Airflow проверяет только БД."""
    setup = _check_installation(xe, airflow=airflow)
    initialize(setup)
    print(pg("SELECT public.oracle_diag();"))
    return setup


def _check_snapshot(path):
    # Снимок одной задачи содержит команды, путь Python и строки pip freeze.
    # Сравниваем весь список без установки пакетов по данным журнала.
    lines = [line.partition(" INFO - ")[2] for line in path.read_text(encoding="utf-8").splitlines()]
    versions = [line for line in lines if line.startswith("Python ")]
    packages = [line for line in lines if "==" in line]
    if not packages or versions != [execute("airflow", "python", "--version")]:
        raise AssertionError("Проверьте версию Python и наличие pip freeze в снимке")
    expected = packages + ["pglast==7.25"]
    actual = execute("airflow", "python", "-m", "pip", "freeze").splitlines()
    if sorted(expected) != sorted(actual):
        raise AssertionError("Состав пакетов отличается от снимка с добавленным pglast")
    print("Проверено пакетов из снимка", len(packages), "и pglast==7.25")


def main():
    """Проверяет обе БД и обе роли Airflow без изменения данных или регистрации."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--xe", action="store_true", help="дополнительный прогон на Oracle XE 21c")
    parser.add_argument("--snapshot", type=Path, help="сверить все пакеты с журналом specs/req.txt")
    args = parser.parse_args()
    _check_installation(args.xe)
    if args.snapshot:
        _check_snapshot(args.snapshot)
    print(pg("SELECT public.oracle_diag();"))
    for database, sources in (
        ("dwh", ["oracle_crm.clients", "oracle_crm.orders", "oracle_crm.products", "oracle_billing.clients"]),
        ("analytics", ["oracle_billing.payments"]),
    ):
        sql = 'SET ROLE :"owner";\n'
        for source in sources:
            sql += f"SELECT count(*) FROM {source};\n"
        counts = pg(sql, database=database).splitlines()
        print(database, dict(zip(sources, map(int, counts), strict=True)))
    probe = Path(__file__).with_name("lab_probe.py").read_text(encoding="utf-8")
    for role in ("runner", "admin"):
        print(execute("airflow", "python", "-", role, sql=probe))


if __name__ == "__main__":
    main()
