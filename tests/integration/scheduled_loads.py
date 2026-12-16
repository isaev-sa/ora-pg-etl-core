"""Р9.7. Проверка результатов рабочих DAG из отдельных сеансов PostgreSQL и Oracle."""

from contextlib import contextmanager
from copy import deepcopy
from datetime import UTC, datetime, timedelta
import json
import time
from zoneinfo import ZoneInfo

from config_apply import configs
from fixtures import snapshot
from lab import execute, oracle, pg
from load import INITIAL, LOADED, observe, targets
from relations import session
from replace import seed
from retention_transactions import key, pid, waiting
from scheduler import check_run, trigger
from unknown import marker, metadata, wait


IN, OUT = "etl_load_in", "etl_load_out"
ZONES = {IN: "Europe/Moscow", OUT: "UTC"}
COUNTS = ("inserted", "updated", "deleted", "new_versions")


def _sources():
    rows = oracle("select json_array(id,label,variant null on null) from catalog_src order by id;", reader=True)
    assert [json.loads(row) for row in rows.splitlines()] == [
        [-1, "invalid", 2], [11, "birch", 1], [12, None, 1]]
    local = pg("""
        SELECT json_build_array(id,label,private_note) FROM :"app".catalog ORDER BY id;
        SELECT json_build_array(id,label,private_note) FROM :"app".catalog_bad;
    """)
    assert [json.loads(row) for row in local.splitlines()] == [
        [21, "pine", "local"], [22, None, "local"], [-1, "invalid", None]]


@contextmanager
def catalogs():
    """Восстанавливает только заранее проверенные пустые метаданные и начальные строки."""
    _sources()
    before = snapshot({})
    assert targets() == INITIAL
    assert all(before["etl." + name] == "[]" for name in ("table_state", "row_state", "run_log"))
    try:
        yield
    finally:
        try:
            pg("""
                BEGIN;
                DELETE FROM etl.run_log WHERE id IN ('in','out','in_bad','out_bad');
                DELETE FROM etl.table_state WHERE id IN ('in','out','in_bad','out_bad');
                DELETE FROM :"app".catalog_dst;
                INSERT INTO :"app".catalog_dst VALUES (80,'old');
                COMMIT;
            """)
        finally:
            oracle("delete from catalog_dst;\ninsert into catalog_dst values (90,'old');\ncommit;")
        assert targets() == INITIAL and snapshot({}) == before
        _sources()


def log_entry(run, attempt, interval, row, status, counts, direction, profile="State-replace"):
    """Связывает конкретную попытку с записью по id, профилю, направлению и интервалу."""
    flow = run["dag_id"].removeprefix("etl_load_")
    assert (row["id"], row["profile"], row["direction"]) == (flow, profile, direction)
    assert row["status"] == status and tuple(row[k] for k in COUNTS) == counts, row
    assert (row["error"] is None) == (status == "ok")
    start, end = (datetime.fromisoformat(row[k]) for k in ("started_at", "finished_at"))
    assert interval[0] <= start <= end <= interval[1], (row, interval)
    print("attempt", run["dag_id"], run["run_id"], run["task_id"], attempt,
          json.dumps(row, ensure_ascii=False))
    return start, end


class Evidence:
    """Полные снимки перед опытом и ожидаемые изменения двух независимых приёмников."""

    def __init__(self):
        _sources()
        self.config = configs()
        self.rows = targets()
        self.states, self.history, self.disabled, self.logs, _ = observe()
        print("before", self.rows, self.states)

    def verify(self, outcomes):
        """Сверяет каждую попытку с журналом, включая пропуски номеров при откатах."""
        states, history, disabled, logs, _ = observe()
        print("after", targets(), states)
        assert (self.history, self.disabled) == (history, disabled) and configs() == self.config
        assert logs[:len(self.logs)] == self.logs
        added = logs[len(self.logs):]
        assert len({r["run_id"] for r in added}) == len(added)
        expected, rows = deepcopy(self.states), deepcopy(self.rows)
        for run, spans, result in outcomes:
            flow = run["dag_id"].removeprefix("etl_load_")
            name = flow.split("_")[0]
            direction = "pg2oracle" if name == "out" or result == "invalid" else "oracle2pg"
            entries = [r for r in added if r["id"] == flow]
            for attempt, span in enumerate(spans, 1):
                if result in ("ok", "after", "no_log"):
                    row = entries.pop(0)
                    added.remove(row)
                    start, end = log_entry(run, attempt, span, row, "ok", (2, 0, len(rows[name]), 0), direction)
                    rows[name] = LOADED[name]
                    # При двух загрузках одного DAG видим состояние последнего COMMIT.
                    if states[flow]["last_run_id"] == row["run_id"]:
                        stamp = states[flow]["updated_at"]
                        assert start <= datetime.fromisoformat(stamp) <= end
                        expected[flow].update(last_run_id=row["run_id"], updated_at=stamp)
                    else:
                        assert any(r["id"] == flow and r["status"] == "ok" for r in added)
                    if result == "after":
                        unknown = entries.pop(0)
                        added.remove(unknown)
                        log_entry(run, attempt, span, unknown, "unknown", (None,) * 4, direction)
                        assert unknown["error"] == "test lost COMMIT response"
                else:
                    row = entries.pop(0)
                    added.remove(row)
                    log_entry(run, attempt, span, row, "error", (0,) * 4, direction)
                    if result == "invalid":
                        assert "неподдерживаемые параметры pg2oracle, State-replace, incremental" in row["error"]
                    else:
                        assert "INSERT INTO" in row["error"] and "replace_snapshot" in row["error"]
                        assert "positive_id" in row["error"].lower()
                        if name == "out":
                            assert "ORA-02290" in row["error"]
                    path = (f"/opt/airflow/logs/dag_id={run['dag_id']}/run_id={run['run_id']}/"
                            f"task_id=load/attempt={attempt}.log")
                    assert row["error"].strip() in execute("airflow", "cat", path), (flow, attempt)
        assert not added and states == expected and targets() == rows, (added, states, expected)
        _sources()


def manual(scheduler, dag, result="ok", conf=None):
    """Проверяет один ручной запуск, при обычной ошибке требует три попытки."""
    before = Evidence()
    failed = result != "ok"
    with scheduler.active(dag):
        request = trigger(dag, conf)
        run, = scheduler.finish(1)
    spans = check_run(run, dag, manual=request, failed=failed, attempts=3 if failed else 1)
    before.verify([(run, spans, result)])
    scheduler.accept([run])


def blocked_call(holder, procedure, flow):
    """Находит заблокированный CALL по управляющему PID, роли и потоку."""
    def blocked():
        return pg(f"""
            SELECT pid FROM pg_stat_activity WHERE datname=current_database()
              AND usename=:'runner' AND state='active' AND {holder}=ANY(pg_blocking_pids(pid))
              AND starts_with(query,$$CALL etl.{procedure}('{flow}'$$);
        """)

    return int(wait(blocked, timeout=45))


def queued(scheduler):
    """Отличает очередь DagRun от ожидания второй задачи в самом PostgreSQL."""
    before = Evidence()
    oid = int(pg("SELECT target::oid FROM etl.table_config WHERE id='in';"))
    with scheduler.active(IN):
        with session() as gate:
            gate(key(oid))
            holder = pid(gate)
            first = trigger(IN)
            runner = blocked_call(holder, "load", "in")
            second = trigger(IN)
            # Даём scheduler обработать очередной цикл при свободных слотах.
            time.sleep(4)
            a, b = scheduler.recent()
            assert a["run_id"] == first and a["state"] == a["task_state"] == "running"
            assert b["run_id"] == second and b["state"] == "queued"
            assert b["start_date"] is b["task_state"] is b["task_start"] is None
            assert b["task_id"] == "load" and b["try_number"] == 0
            print("queue", a, b)
            waiting(oid, holder, runner)
            gate("COMMIT;")
        batch = scheduler.finish(2)
    a, b = batch
    assert datetime.fromisoformat(b["start_date"]) >= datetime.fromisoformat(a["end_date"])
    before.verify([(a, check_run(a, IN, manual=first), "ok"),
                   (b, check_run(b, IN, manual=second), "ok")])
    scheduler.accept(batch)


def _now():
    return datetime.fromisoformat(pg("SELECT clock_timestamp();")).astimezone(UTC)


def _next(dates):
    actual = json.loads(metadata("""
        SELECT json_object_agg(dag_id,next_dagrun) FROM dag
        WHERE dag_id IN ('etl_load_in','etl_load_out') AND is_paused AND is_active;
    """))
    return all(actual.get(k) and datetime.fromisoformat(actual[k]) == v for k, v in dates.items())


def _daily(dates):
    result = {}
    for dag, utc in dates.items():
        local = utc.astimezone(ZoneInfo(ZONES[dag]))
        result[dag] = f"{local.minute} {local.hour} * * *"
        print("cron", dag, result[dag], local, "expected UTC", utc)
    return result


def scheduled(scheduler, configure):
    """Получает начальную точку без пропущенных дат, затем два разных будущих запуска."""
    for warmup in (True, False):
        scheduler.idle()
        for flow in ("in", "out"):
            seed(flow)
        before = Evidence()
        # В Airflow 2.9.3 до первого scheduled catchup=False выбирает предыдущую
        # точку cron. Первую паузу снимаем только при актуальном next_dagrun.
        first = (_now() + timedelta(seconds=75 if warmup else 135)).replace(second=0, microsecond=0)
        dates = {IN: first, OUT: first if warmup else first + timedelta(minutes=1)}
        configure(_daily(dates))
        wait(lambda: _next(dates), timeout=120)
        now = _now()
        if warmup:
            assert first <= now < first + timedelta(minutes=1)
        else:
            assert now < first
        print("unpause", now)
        with scheduler.active(IN, OUT):
            batch = scheduler.finish(2, timeout=275)
        assert {r["dag_id"] for r in batch} == dates.keys()
        before.verify([(r, check_run(r, r["dag_id"], scheduled=dates[r["dag_id"]]), "ok") for r in batch])
        scheduler.accept(batch)


def uncertain(scheduler, configure, case):
    """Сопоставляет подтверждённый эффект COMMIT, неизвестный исход и защиту следующего CALL."""
    scheduler.idle()
    seed("out")
    before = Evidence()
    # Дата следующего scheduled вычисляется от предыдущего out. Возобновление
    # после сверки бывает ручным и не сдвигает эту границу.
    due = (_now() + timedelta(seconds=120)).replace(second=0, microsecond=0)
    configure(_daily({OUT: due}))
    wait(lambda: _next({OUT: due}))
    assert _now() + timedelta(seconds=30) < due
    execute("airflow", "bash", "-ec", "cat >/tmp/r94.case; : >/tmp/r94.trace", sql=case)
    with scheduler.active(OUT):
        request = trigger(OUT)
        run, = scheduler.finish(1)
    spans = check_run(run, OUT, manual=request, failed=True)
    flag = marker()
    assert flag == dict(env="dev", flow_id="out", run_id=request, try_number=1,
                        attempt_id=flag["attempt_id"], started_at=flag["started_at"],
                        reason="COMMIT не подтверждён")
    before.verify([(run, spans, case)])
    scheduler.accept([run], pending=True)
    saved = observe()[:-1]
    records = saved[-1][len(before.logs):]
    started = datetime.fromisoformat(flag["started_at"])
    assert spans[0][0] <= started <= datetime.fromisoformat(records[0]["started_at"])
    if case == "after":
        # PostgreSQL при выводе JSON отбрасывает конечные нули микросекунд.
        assert datetime.fromisoformat(records[1]["started_at"]) == started
    seq = pg("SELECT last_value FROM etl.run_log_run_id_seq;")
    print("guard", flag, "sequence", seq)
    assert targets()["out"] == LOADED["out"] and marker() == flag
    with scheduler.active(OUT, pending=True):
        blocked, = scheduler.finish(1, timeout=230)
    check_run(blocked, OUT, scheduled=due, failed=True)
    scheduler.accept([blocked], pending=True)
    trace = [json.loads(line) for line in execute("airflow", "cat", "/tmp/r94.trace").splitlines()]
    assert trace == [[OUT, request, 1, ["connect", "commit", "log", "unknown"]],
                     [OUT, blocked["run_id"], 1, ["blocked"]]], trace
    assert marker() == flag and observe()[:-1] == saved and configs() == before.config
    assert targets() == {**before.rows, "out": LOADED["out"]}
    assert pg("SELECT last_value FROM etl.run_log_run_id_seq;") == seq
    print("trace", trace)
    execute("airflow", "python", "-c", "from pathlib import Path; Path('/tmp/r94.case').unlink()")
    assert marker("--release-attempt", flag["attempt_id"]) == flag and marker() is None
    manual(scheduler, OUT)
