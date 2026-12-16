"""Изоляция и свежесть снимков. Запуск из docker/ на выделенном контуре."""

import argparse
from concurrent.futures import ThreadPoolExecutor

from lab import check_log, last_run_id, oracle, pg, prepare, state
from relations import rejected, session, wait_for_lock
from replace import target


def concurrent():
    """Второй id видит строки первого после ожидания на пустой общей цели."""
    pg('DELETE FROM ONLY :"app".catalog_dst;')
    assert target("in") == []
    last = last_run_id()
    oid = pg("SELECT target::oid FROM etl.table_config WHERE id='in';")
    with ThreadPoolExecutor() as pool, session() as first:
        first("""SET ROLE :"runner"; CALL etl.load('in');""")
        second = pool.submit(pg, """SET statement_timeout='30s'; SET ROLE :"runner";
                                    CALL etl.load('in_empty');""")
        wait_for_lock(f"classid=4543564 AND objid={oid}")
        first("COMMIT;")
        second.result()
    assert target("in") == []
    runs = [state(flow)["last_run_id"] for flow in ("in", "in_empty")]
    assert pg(f"""SELECT run_id,id,status,deleted,inserted FROM etl.run_log
                  WHERE run_id>{last} ORDER BY run_id;""").splitlines() == [
        f"{runs[0]}|in|ok|0|2", f"{runs[1]}|in_empty|ok|2|0",
    ]
    print("shared target OK", runs)


def second_call():
    """Проверяет откат на непустой state_dst, сохраняя данные соседнего опыта."""
    query = "select json_array(id,label,changed_at null on null) from state_dst order by id;"
    before = oracle(query)
    if not before:
        oracle("""
            insert into state_dst values (52,'rollback',timestamp '2025-01-01 00:00:52');
            commit;
        """)
    try:
        saved = oracle(query)
        assert saved
        run, started, message = reject_second_call()
        assert oracle(query) == saved, "не откатился DELETE из state_dst"
        previous = state("out_empty")
        pg(f"""
            SET ROLE :"runner";
            CALL etl.log_load_error('out_empty','{started}','error','{message.replace("'", "''")}');
        """)
        log = check_log(run, "out_empty", "State-replace", "pg2oracle", (0, 0, 0, 0), message)
        assert log["error"] == message and state("out_empty") == previous and oracle(query) == saved
        print("CR-006 rollback", saved, log["run_id"], log["status"], message)
    finally:
        if not before:
            oracle("delete from state_dst where id=52 and label='rollback';\ncommit;")
    assert oracle(query) == before


def reject_second_call():
    """A использует другую цель того же Oracle-сервера до фиксации B."""
    oracle("delete from catalog_dst;\ncommit;")
    assert target("out") == []
    last = last_run_id()
    saved = pg("SELECT * FROM etl.table_state WHERE id IN ('out_empty','cr_other') ORDER BY id;")
    with session() as first:
        private = first(r"""
            INSERT INTO etl.table_config(id,direction,source,target,profile,load_mode,
                                         write_mode,delete_check_mode)
            SELECT 'cr_other',direction,source,format('%I.state_dst', :'dst')::regclass,
                   profile,load_mode,write_mode,delete_check_mode
            FROM etl.table_config WHERE id='out_empty';
            SET LOCAL ROLE :"owner";
            SELECT etl.confirm_oracle_target('cr_other', format('%I.state_dst', :'dst')::regclass,
                                             :'ws', :'ora', 'STATE_DST') AS confirmed \gset
            SET LOCAL ROLE :"runner"; CALL etl.load('cr_other');
            SET LOCAL ROLE :"owner";
            SELECT json_build_array(r,s) FROM etl.run_log r JOIN etl.table_state s USING (id)
            WHERE id='cr_other' AND r.run_id=s.last_run_id AND status='ok' AND error IS NULL
              AND profile='State-replace' AND direction='pg2oracle' AND started_at<=finished_at
              AND deleted>0 AND inserted=0 AND updated=0 AND new_versions=0;
            SET LOCAL ROLE :"runner";
        """, fetch=True)
        print("before rollback", private)
        pg("""SET ROLE :"runner"; CALL etl.load('out');""")
        started = first("SELECT clock_timestamp();", fetch=True)
        message = first("""
            DO $$
            BEGIN
                CALL etl.load('out_empty');
                RAISE EXCEPTION 'second CALL accepted';
            EXCEPTION WHEN SQLSTATE '25001' THEN
                IF SQLERRM NOT LIKE '%одна загрузка%' THEN RAISE; END IF;
                PERFORM set_config('probe.original_message', SQLERRM, true);
            END;
            $$;
            SELECT current_setting('probe.original_message');
            ROLLBACK;
        """, fetch=True)
    assert target("out") == [[21, "pine"], [22, None]]
    assert saved == pg("SELECT * FROM etl.table_state WHERE id IN ('out_empty','cr_other') ORDER BY id;")
    run = state("out")["last_run_id"]
    assert pg(f"""SELECT run_id,id,status,deleted,inserted FROM etl.run_log
                  WHERE run_id>{last};""") == f"{run}|out|ok|0|2"
    print("second CALL rejected", run)
    return run, started, message


def previous_read():
    """Старый снимок Oracle после ROLLBACK TO не должен скрыть новые строки."""
    oracle("delete from catalog_dst;\ncommit;")
    assert target("out") == []
    last = last_run_id()
    with session() as first:
        first("""
            SAVEPOINT prior;
            SET LOCAL ROLE :"owner";
            SET LOCAL search_path TO :"dst", pg_catalog;
            DO $$ BEGIN PERFORM id FROM catalog_dst; END $$;
            ROLLBACK TO prior;
        """)
        pg("""SET ROLE :"runner"; CALL etl.load('out');""")
        assert target("out") == [[21, "pine"], [22, None]]
        first("""SET LOCAL ROLE :"runner"; CALL etl.load('out_empty'); COMMIT;""")
    assert target("out") == []
    runs = [state(flow)["last_run_id"] for flow in ("out", "out_empty")]
    assert pg(f"""SELECT run_id,id,status,deleted,inserted FROM etl.run_log
                  WHERE run_id>{last} ORDER BY run_id;""").splitlines() == [
        f"{runs[0]}|out|ok|0|2", f"{runs[1]}|out_empty|ok|2|0",
    ]
    print("fresh Oracle snapshot OK", runs)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--xe", action="store_true")
    prepare(parser.parse_args().xe)
    concurrent()
    for level in ("REPEATABLE READ", "SERIALIZABLE"):
        rejected("in_empty", f"SET TRANSACTION ISOLATION LEVEL {level};", "READ COMMITTED")
    second_call()
    previous_read()
