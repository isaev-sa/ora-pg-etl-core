"""Р9.4. Только для отдельного проекта Compose с чистыми данными и dev."""

import argparse
from contextlib import contextmanager
from datetime import datetime
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import time
from uuid import uuid4

from config_demo import cli
from config_objects import lab_names
from lab import execute, pg, verify_mounts
from load import INITIAL, LOADED, fixtures, observe, targets


DAG = Path(__file__).with_name("airflow_unknown_dag.py")
FAULT = DAG.with_name("airflow_fault.py")
HOOK = "/opt/airflow/airflow_fault.py"
MOUNT = "/opt/airflow/r94/" + DAG.name
DAGS = "('lab_r94_out','lab_r94_in','lab_r94_resume')"


def metadata(sql):
    """Читает/меняет только тестовые метаданные в отдельном сеансе администратора."""
    return pg("\\connect airflow\n" + sql)


def wait(check, timeout=120):
    """Ожидает наблюдаемый результат, при таймауте завершает опыт ошибкой."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = check()
        if result:
            return result
        time.sleep(1)
    raise TimeoutError("Истекло ожидание scheduler")


def ready():
    """Проверяет работающий scheduler и содержимое временного монтирования."""
    def healthy():
        try:
            status = json.loads(execute("airflow", "curl", "-fsS", "localhost:8080/health"))
            return all(status[k]["status"] == "healthy" for k in ("metadatabase", "scheduler"))
        except AssertionError:
            return False

    wait(healthy)
    print(execute("airflow", "airflow", "jobs", "check", "--job-type", "SchedulerJob", "--local"))
    assert execute("airflow", "sha256sum", HOOK).split()[0] == sha256(FAULT.read_bytes()).hexdigest()
    assert execute("airflow", "sha256sum", MOUNT).split()[0] == sha256(DAG.read_bytes()).hexdigest()
    assert execute("airflow", "airflow", "dags", "list-import-errors", "-o", "json") == "[]"
    wait(lambda: metadata(f"SELECT count(*) FROM dag WHERE dag_id IN {DAGS} AND is_active;") == "3")


def unpause(name):
    """Разрешает запуски только одного из трёх временных DAG."""
    assert name in ("in", "out", "resume")
    assert metadata(f"UPDATE dag SET is_paused=false WHERE dag_id='lab_r94_{name}' "
                    "RETURNING dag_id;") == "lab_r94_" + name


def pause_when_idle():
    """Даёт scheduler завершить DagRun даже после перехода задачи в failed."""
    # Один снимок до блокировки строки DAG мог бы пропустить запуск,
    # который scheduler создаёт одновременно с установкой паузы.
    wait(lambda: metadata(r"""
        BEGIN;
        SELECT dag_id FROM dag WHERE dag_id='lab_r94_out' FOR UPDATE \gset
        UPDATE dag SET is_paused=true WHERE dag_id='lab_r94_out'
          AND NOT EXISTS (SELECT FROM dag_run WHERE dag_id='lab_r94_out'
                          AND state IN ('running','queued'))
        RETURNING dag_id;
        COMMIT;
    """) == "lab_r94_out")


@contextmanager
def scheduler(xe):
    """Пересоздаёт только Airflow с изолированным каталогом, затем возвращает исходный."""
    override = {"services": {"airflow": {
        "volumes": [f"{DAG.resolve()}:{MOUNT}:ro", f"{FAULT.resolve()}:{HOOK}:ro"],
        "environment": {"AIRFLOW__CORE__DAGS_FOLDER": "/opt/airflow/r94"},
    }}}
    up = ["up", "-d", "--no-build", "--no-deps", "--force-recreate", "--wait", "airflow"]
    try:
        subprocess.run(["docker", "compose", "-f", "docker-compose.yml", "-f", "-", *up],
                       input=json.dumps(override), text=True, check=True, timeout=350)
        ready()
        verify_mounts("/container-entrypoint-initdb.d" if xe else "/opt/oracle/scripts/setup")
        assert metadata(f"SELECT count(*) FROM dag WHERE dag_id IN {DAGS} AND is_paused;") == "3"
        for name in ("in", "resume"):
            unpause(name)
        yield
    finally:
        try:
            metadata(f"UPDATE dag SET is_paused=true WHERE dag_id IN {DAGS};")
        finally:
            subprocess.run(["docker", "compose", *up], check=True, timeout=350)
        assert execute("airflow", "airflow", "config", "get-value", "core", "dags_folder") == "/opt/airflow/dags"
        assert not metadata(f"SELECT dag_id FROM dag WHERE dag_id IN {DAGS} AND NOT is_paused;")
        verify_mounts("/container-entrypoint-initdb.d" if xe else "/opt/oracle/scripts/setup")
        print("pauses and mounts restored")


def marker(*args, failure=False):
    """Использует команду оператора, в том числе при проверке устаревшей попытки."""
    output = execute("airflow", "python", "-m", "dags.etl_reconcile", "out", *args, failure=failure)
    if failure:
        assert "Признак принадлежит другой попытке" in output
    else:
        return json.loads(output.splitlines()[-1])


def runs():
    """Возвращает все завершённые запуски серии и отвергает любую попытку повтора."""
    assert not metadata(f"""
        SELECT run_id FROM task_instance WHERE dag_id IN {DAGS} AND
            (state='up_for_retry' OR try_number>1 OR max_tries<>2)
        UNION ALL SELECT run_id FROM log WHERE dag_id IN {DAGS} AND event='up_for_retry'
        UNION ALL SELECT run_id FROM xcom WHERE dag_id IN {DAGS};
    """)
    return json.loads(metadata(f"""
        SELECT coalesce(json_agg(json_build_array(d.dag_id,d.run_id,d.run_type,t.state,t.try_number)
                        ORDER BY t.start_date),'[]')
        FROM dag_run d JOIN task_instance t USING(dag_id,run_id)
        WHERE d.dag_id IN {DAGS} AND d.state IN ('success','failed') AND t.state=d.state;
    """))


def trigger(name):
    """Запускает ручную попытку через Airflow и ждёт результата в БД scheduler."""
    run_id = "manual__" + uuid4().hex
    execute("airflow", "airflow", "dags", "trigger", "lab_r94_" + name, "--run-id", run_id)
    return wait(lambda: next((r for r in runs() if r[1] == run_id), None))


def verify_attempt(before, case, flag):
    """Сверяет Oracle, обе таблицы состояния и полный журнал из независимых сессий."""
    states, history, disabled, logs, start = before
    current, rows, other, records, end = observe()
    assert (history, disabled) == (rows, other) and records[:len(logs)] == logs
    added = records[len(logs):]
    expected = {"after": ["ok", "unknown"], "before": ["unknown"], "no_log": ["ok"]}[case]
    assert [r["status"] for r in added] == expected, added
    began = datetime.fromisoformat(flag["started_at"])
    assert start <= began <= end
    for row in added:
        assert (row["id"], row["profile"], row["direction"]) == ("out", "State-replace", "pg2oracle")
        started, finished = map(datetime.fromisoformat, (row["started_at"], row["finished_at"]))
        assert began <= started <= finished <= end
        counts = [row[k] for k in ("inserted", "updated", "deleted", "new_versions")]
        if row["status"] == "unknown":
            assert counts == [None] * 4 and started == began and row["error"] == "test lost COMMIT response"
        else:
            assert counts == [2, 0, 1, 0] and row["error"] is None
            assert started <= datetime.fromisoformat(current["out"]["updated_at"]) <= finished
            states["out"].update(last_run_id=row["run_id"], updated_at=current["out"]["updated_at"])
        print(case, row["run_id"], row["status"], counts)
    assert states == current
    actual = targets()
    assert actual == (INITIAL if case == "before" else {**INITIAL, "out": LOADED["out"]})
    print("Oracle", actual["out"], "PG", current["out"])
    return current, rows, other, records


def success(name, flow):
    """Проверяет, что разрешённая ручная загрузка действительно зафиксирована."""
    before, history, disabled, logs, _ = observe()
    expected = targets()
    deleted = len(expected[flow])
    assert trigger(name)[2:] == ["manual", "success", 1]
    current, rows, other, records, _ = observe()
    assert records[:-1] == logs and (history, disabled) == (rows, other)
    record = records[-1]
    assert (record["id"], record["status"]) == (flow, "ok")
    assert [record[k] for k in ("inserted", "updated", "deleted", "new_versions")] == [2, 0, deleted, 0]
    before[flow].update(last_run_id=record["run_id"], updated_at=current[flow]["updated_at"])
    expected[flow] = LOADED[flow]
    assert before == current and targets() == expected
    print(name, record["run_id"], "ok", expected[flow])


def experiment(case):
    """Одна потеря ответа, остановка до сверки, независимый поток и восстановление."""
    first = len(runs())
    before = observe()
    execute("airflow", "bash", "-ec", "cat >/tmp/r94.case; : >/tmp/r94.trace", sql=case)
    unpause("out")
    wait(lambda: len(runs()) >= first + 2)
    pause_when_idle()
    batch = runs()[first:]
    assert all(r[0] == "lab_r94_out" and r[2:] == ["scheduled", "failed", 1] for r in batch), batch
    flag = marker()
    assert flag == dict(env="dev", flow_id="out", run_id=batch[0][1], try_number=1,
                        attempt_id=flag["attempt_id"], started_at=flag["started_at"],
                        reason="COMMIT не подтверждён")
    saved = verify_attempt(before, case, flag)
    subprocess.run(["docker", "compose", "restart", "-t", "5", "airflow"], check=True, timeout=90)
    ready()
    assert marker() == flag
    marker("--release-attempt", "stale", failure=True)
    assert marker() == flag
    unpause("out")
    assert trigger("out")[2:] == ["manual", "failed", 1]
    pause_when_idle()
    assert observe()[:-1] == saved and targets()["out"] == (
        INITIAL if case == "before" else LOADED)["out"]
    success("in", "in")
    assert marker() == flag
    assert marker("--release-attempt", flag["attempt_id"]) == flag and marker() is None
    success("resume", "out")
    assert marker() is None
    batch = runs()[first:]
    trace = [json.loads(line) for line in execute("airflow", "cat", "/tmp/r94.trace").splitlines()]
    assert [r[:3] for r in trace] == [[dag, run, 1] for dag, run, *_ in batch], (trace, batch)
    assert trace[0][-1] == ["connect", "commit", "log", "unknown"]
    assert all(r[-1] == ["blocked"] for r in trace[1:-2])
    assert [r[-1] for r in trace[-2:]] == [["connect", "ok"]] * 2
    assert all(r[3:] == ["failed", 1] for r in batch[:-2])
    print(case, batch[0][1], len(batch) - 3, "blocked, single attempts, no retry or XCom")


def check(xe):
    """Проверяет выделенный стенд и выполняет серию вне рабочего каталога DAG."""
    assert os.environ["COMPOSE_PROJECT_NAME"]
    assert execute("airflow", "printenv", "ETL_ENV") == "dev"
    assert not metadata(f"""
        SELECT dag_id FROM dag WHERE NOT is_paused OR dag_id IN {DAGS}
        UNION ALL SELECT dag_id FROM dag_run WHERE state IN ('queued','running') OR dag_id IN {DAGS}
        UNION ALL SELECT key FROM variable WHERE starts_with(key,'etl_reconcile_');
    """), "Нужен чистый выделенный стенд без запущенных DAG и признаков сверки"
    lab_names(xe)
    cli("check")
    with scheduler(xe):
        for case in ("after", "before", "no_log"):
            with fixtures():
                try:
                    experiment(case)
                except BaseException:
                    # Прежде чем вернуть данные, исключаем запись незавершённой задачей.
                    # Внешний finally восстановит паузы и штатный контейнер.
                    subprocess.run(["docker", "compose", "stop", "airflow"], check=True, timeout=90)
                    raise
    assert not metadata("SELECT key FROM variable WHERE starts_with(key,'etl_reconcile_');")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--xe", action="store_true")
    check(parser.parse_args().xe)
