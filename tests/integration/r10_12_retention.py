"""ФТ-25 и 26. Отдельные сеансы наблюдают очередь, DELETE и границы порций."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, ExitStack

from r10_04_lab import execute, pg
from r10_05_database import Lab
from r10_12_lab import CLEAN, check_context, wait
from r10_12_runs import finish, logs, markers, pause, queue, state

CRM_TASK = "clean_crm__clients"
BILL_TASK = "clean_billing__payments"


def _key():
    # У runner нет USAGE на схему crm. Получаем номер для контрольного сеанса отдельно.
    oid = int(pg("dwh", "SELECT 'crm.clients'::regclass::oid"))
    return f"SELECT pg_advisory_xact_lock(4543564,{oid})"


def _rows():
    return [int(i) for i in pg("dwh", "SELECT id FROM crm.clients ORDER BY id").splitlines()]


def _saved():
    return [(state(db), logs(db), pg(db, "SELECT last_value,is_called FROM etl.run_log_run_id_seq"))
            for db in ("dwh", "analytics")]


def _wait(holder, runner, *, row=False):
    # Ожидание на строке происходит внутри порции с уже выданным ключом.
    if row:
        predicate = f"k.granted AND a.pid={runner} AND a.wait_event='transactionid'"
    else:
        predicate = "NOT k.granted AND a.wait_event='advisory'"
        if runner:
            predicate += f" AND a.pid={runner}"
        else:
            predicate += " AND a.usename='r10_crm' AND a.query LIKE 'CALL etl.retention(%crm__clients%'"
    request = f"""
        SELECT a.pid,a.query_start - interval '3 days',a.backend_xid
        FROM pg_stat_activity a JOIN pg_locks k ON a.pid=k.pid AND k.database=a.datid
        WHERE a.datname='dwh' AND {holder}=ANY(pg_blocking_pids(a.pid))
          AND k.locktype='advisory' AND k.classid=4543564 AND k.objsubid=2
          AND k.objid='crm.clients'::regclass AND {predicate}
    """
    result = wait(lambda: pg("dwh", request), timeout=45)
    print("blocked by", holder, result)
    return result.split("|")


def _start(connection):
    run = queue(CLEAN)
    pause([CLEAN], False)
    pid, cutoff, _ = _wait(connection.get_backend_pid(), None)
    return run, int(pid), cutoff


def _seed(cutoff):
    pg("dwh", f"""
        DELETE FROM crm.clients;
        INSERT INTO crm.clients(id,updated_at)
        SELECT id,'{cutoff}'::timestamptz + (id - 6) * interval '1 day'
        FROM generate_series(1,7) AS id;
        INSERT INTO crm.clients(id,updated_at) VALUES(8,NULL);
    """)
    assert _rows() == list(range(1, 9))


def _portions(lab):
    with ExitStack() as stack:
        gate = stack.enter_context(closing(lab.connect("pg_crm_dev")))
        control = gate.cursor()
        # При провале ожидания вспомогательный поток не должен зависнуть в очереди.
        control.execute("SET statement_timeout = '75s'")
        key = _key()
        control.execute(key)
        run, runner, cutoff = _start(gate)
        _seed(cutoff)
        lockers = []
        for number in (2, 4, 5):
            lock = stack.enter_context(closing(lab.connect("pg_crm_dev_admin")))
            lock.cursor().execute("SET ROLE etl_owner; SELECT FROM crm.clients WHERE id=%s FOR UPDATE", (number,))
            lockers.append(lock)
        gate.commit()
        xids = []
        with ThreadPoolExecutor() as pool:
            for index, lock in enumerate(lockers):
                _, _, xid = _wait(lock.get_backend_pid(), runner, row=True)
                xids.append(int(xid))
                assert _rows() == list(range(1 + 2 * index, 9))
                if index == 2:
                    held = pool.submit(control.execute, key)
                    _wait(runner, gate.get_backend_pid())
                lock.commit()
            held.result(timeout=40)
            _wait(gate.get_backend_pid(), runner)
            assert _rows() == [6, 7, 8] and len(set(xids)) == 3
        gate.commit()
        records = finish(CLEAN, run, tasks={CRM_TASK: "success", BILL_TASK: "success"})
        assert all(r["events"][-1] == "etl.retention" for r in records)
        # Последняя порция должна сохранить и строку ровно на границе.
        remaining = _rows()
        assert remaining == [6, 7, 8], remaining
        print("2/2/1/0", cutoff, xids, remaining)


def _failure(lab):
    with closing(lab.connect("pg_crm_dev")) as gate:
        gate.cursor().execute(_key())
        run, _, cutoff = _start(gate)
        _seed(cutoff)
        pg("dwh", """CREATE TABLE crm.ref12(id int REFERENCES crm.clients(id));
                     INSERT INTO crm.ref12 VALUES(4);""")
        try:
            gate.commit()
            finish(CLEAN, run, "failed", tasks={CRM_TASK: "failed", BILL_TASK: "success"})
            assert _rows() == [3, 4, 5, 6, 7, 8]
            path = f"logs/dag_id={CLEAN}/run_id={run}/task_id={CRM_TASK}/attempt=1.log"
            execute("airflow", "grep", "-Fq", "SQLSTATE 23503", path)
            print("23503", _rows())
        finally:
            pg("dwh", "DROP TABLE crm.ref12")


def _shared(lab):
    with closing(lab.connect("pg_crm_dev")) as loader:
        loader.cursor().execute("CALL etl.load('crm__peer')")
        old = _saved()
        run, _, _ = _start(loader)
        assert _rows() == [3, 4, 5, 6, 7, 8]
        loader.rollback()
        finish(CLEAN, run, tasks={CRM_TASK: "success", BILL_TASK: "success"})
        assert _saved() == old and _rows() == [7, 8]
        print("peer rollback, retry", _rows(), old[0][2])


def retention():
    """Требует зарегистрированные YAML из extended. При ошибке останавливает приёмку."""
    lab = Lab()
    assert pg("dwh", """SELECT id,retention_col FROM etl.table_config
                        WHERE target='crm.clients'::regclass ORDER BY id""") == "crm__clients|updated_at\ncrm__peer|"
    assert _rows() == [1, 2] and not markers()
    before = _saved()
    pg("dwh", "CREATE TABLE crm.keep12 AS TABLE crm.clients")
    try:
        _portions(lab)
        _failure(lab)
        assert _saved() == before
        _shared(lab)
        assert [row[:2] for row in _saved()] == [row[:2] for row in before]
        assert not pg("analytics", "SELECT payment_id FROM billing.payments")
    finally:
        pg("dwh", """BEGIN; DELETE FROM crm.clients; INSERT INTO crm.clients TABLE crm.keep12;
                     DROP TABLE crm.keep12; COMMIT;""")
    assert _rows() == [1, 2]
    print("watermarks", state(), state("analytics"))


if __name__ == "__main__":
    check_context()
    retention()
