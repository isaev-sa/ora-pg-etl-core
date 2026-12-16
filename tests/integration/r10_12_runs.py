"""Независимые наблюдения metastore и PostgreSQL для Р10.12."""

from contextlib import contextmanager
import json
from uuid import uuid4

from r10_04_lab import execute, pg
from r10_12_lab import ADMIN, OUT, REMOTE, digest, meta, wait


def pause(dags, paused=True):
    """Активирует или приостанавливает только указанную группу тестовых DAG."""
    names = ",".join(f"'{dag}'" for dag in dags)
    rows = meta(f"UPDATE dag SET is_paused={paused} WHERE dag_id IN ({names}) AND is_active RETURNING dag_id")
    assert set(rows.splitlines()) == set(dags)


def queue(dag, **conf):
    """Создаёт реальный ручной DagRun на паузе и возвращает его run_id."""
    run = "manual__" + uuid4().hex
    assert meta(f"SELECT is_paused FROM dag WHERE dag_id='{dag}'") == "t"
    execute("airflow", "airflow", "dags", "trigger", dag, "--run-id", run, "--conf", json.dumps(conf))
    assert meta(f"SELECT state FROM dag_run WHERE dag_id='{dag}' AND run_id='{run}'") == "queued"
    return run


def finish(dag, run, expected="success", attempts=1, tasks=None):
    """Проверяет фактические статусы и попытки. Возвращает журнал событий тестовой политики."""
    query = f"dag_id='{dag}' AND run_id='{run}'"
    state = wait(lambda: meta(f"SELECT state FROM dag_run WHERE {query} AND state IN ('success','failed')"))
    pause([dag])
    data = meta(f"""
        SELECT json_build_array(task_id,state,try_number,task_display_name)
        FROM task_instance WHERE {query} ORDER BY task_id
    """)
    actual = [json.loads(row) for row in data.splitlines()]
    print("run", dag, run, state, [task[:3] for task in actual])
    assert state == expected and actual, (state, expected)
    assert all(label.startswith(f"{name} [DEV ") for name, _, _, label in actual), actual
    if tasks is None:
        assert len(actual) == 1 and actual[0][1:3] == [expected, attempts]
    else:
        assert {name: result for name, result, _, _ in actual} == tasks
        assert all(n == 1 for _, _, n, _ in actual)
    assert not meta(f"SELECT key FROM xcom WHERE {query}")
    if dag == ADMIN:
        return []
    traces = execute("airflow", "cat", "/tmp/r10_12.trace")
    records = [json.loads(row) for row in traces.splitlines() if run in row and json.loads(row)["dag"] == dag]
    names = {name for name, _, _, _ in actual if name.startswith("clean_") or name == "load"}
    assert sorted((r["task"], r["attempt"]) for r in records) == [
        (name, number) for name in sorted(names) for number in range(1, attempts + 1)]
    version = execute("airflow", "cat", REMOTE + "/ora_pg_etl/catalog/version")
    for rec in records:
        assert any(rec["manifest"] == digest(path) and
                   (path.parent / "dags/ora_pg_etl/catalog/version").read_text() == version
                   for path in OUT.glob("*/ora_pg_etl.sha256"))
    print("worker", [(r["parser"], r["worker"], r["display"], r["events"]) for r in records])
    return records


@contextmanager
def fault(mode):
    """Устанавливает режим наблюдения только в текущем контейнере тестов."""
    execute("airflow", "bash", "-ec", "cat >/tmp/r10_12.case", sql=mode)
    try:
        yield
    finally:
        execute("airflow", "truncate", "-s", "0", "/tmp/r10_12.case")


def manual(dag, **kwargs):
    """Запускает одну ручную задачу через scheduler и проверяет её выполнение."""
    run = queue(dag, **kwargs.pop("conf", {}))
    pause([dag], False)
    return finish(dag, run, **kwargs)


def admin(project, operation, statuses, **options):
    """Проверяет ETL_ADMIN из реального ExternalPythonOperator, без вывода исходного лога."""
    request = dict(project=project, operation=operation, **options)
    run = queue(ADMIN, **request)
    pause([ADMIN], False)
    ok = ("ok", "committed", "pending", "released", "absent", "unavailable")
    expected = "success" if any(s != "unavailable" for s in statuses) and all(s in ok for s in statuses) else "failed"
    finish(ADMIN, run, expected)
    rows = json.loads(execute("airflow", "python", "/opt/airflow/tests/r10_09_admin.py", "--log", run))
    print(project, operation, options.get("postgres") or options.get("flow_id"),
          [(r.get("postgres"), r["status"]) for r in rows])
    assert [r["status"] for r in rows] == statuses
    assert all(r["project"] == project or r["status"] == "unavailable" for r in rows)
    return rows


def markers():
    """Наблюдает ключ и версию строки без вывода значения Variable."""
    return meta("SELECT key,xmin FROM variable WHERE starts_with(key,'etl_reconcile_') ORDER BY key")


def logs(db="dwh"):
    """Возвращает журнал с именами потоков и счётчиками без текстов ошибок."""
    rows = pg(db, """SELECT json_build_array(run_id,id,status,inserted,updated,deleted,new_versions)
                     FROM etl.run_log ORDER BY run_id;""")
    return [json.loads(row) for row in rows.splitlines()]


def state(db="dwh"):
    """Возвращает снимок состояния потоков вне транзакции подопытной задачи."""
    return pg(db, "SELECT id,last_run_id,last_watermark,last_load_id,updated_at FROM etl.table_state ORDER BY id")


def output():
    """Печатает снимки результатов всех групп для сопоставления с фактическими попытками."""
    for db in ("dwh", "analytics"):
        print(db, logs(db), state(db))
    print("idle", meta("SELECT count(*) FROM dag_run WHERE state IN ('queued','running')"),
          "errors", meta("SELECT count(*) FROM import_error"))
