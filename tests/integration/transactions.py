"""Изоляция и свежесть снимков. Запуск из docker/ на выделенном контуре."""

import argparse
from concurrent.futures import ThreadPoolExecutor

from relations import rejected, session, wait_for_lock
from replace import oracle, pg, prepare, state, target


def concurrent():
    """Второй id видит строки первого после ожидания на пустой общей цели."""
    pg('DELETE FROM ONLY :"app".catalog_dst;')
    assert target("in") == []
    last = int(pg("SELECT coalesce(max(run_id),0) FROM etl.run_log;"))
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
    """A использует другую цель того же Oracle-сервера до фиксации B."""
    oracle("delete from catalog_dst;\ncommit;")
    assert target("out") == []
    last = int(pg("SELECT coalesce(max(run_id),0) FROM etl.run_log;"))
    saved = pg("SELECT * FROM etl.table_state WHERE id IN ('out_empty','cr_other') ORDER BY id;")
    with session() as first:
        first("""
            INSERT INTO etl.table_config(id,direction,source,target,profile,load_mode,
                                         write_mode,delete_check_mode)
            SELECT 'cr_other',direction,source,format('%I.state_dst', :'dst')::regclass,
                   profile,load_mode,write_mode,delete_check_mode
            FROM etl.table_config WHERE id='out_empty';
            SET LOCAL ROLE :"runner"; CALL etl.load('cr_other');
        """)
        pg("""SET ROLE :"runner"; CALL etl.load('out');""")
        first("""
            DO $$
            BEGIN
                CALL etl.load('out_empty');
                RAISE EXCEPTION 'second CALL accepted';
            EXCEPTION WHEN SQLSTATE '25001' THEN
                IF SQLERRM NOT LIKE '%одна загрузка%' THEN RAISE; END IF;
            END;
            $$;
            ROLLBACK;
        """)
    assert target("out") == [[21, "pine"], [22, None]]
    assert saved == pg("SELECT * FROM etl.table_state WHERE id IN ('out_empty','cr_other') ORDER BY id;")
    run = state("out")["last_run_id"]
    assert pg(f"""SELECT run_id,id,status,deleted,inserted FROM etl.run_log
                  WHERE run_id>{last};""") == f"{run}|out|ok|0|2"
    print("second CALL rejected", run)


def previous_read():
    """Старый снимок Oracle после ROLLBACK TO не должен скрыть новые строки."""
    oracle("delete from catalog_dst;\ncommit;")
    assert target("out") == []
    last = int(pg("SELECT coalesce(max(run_id),0) FROM etl.run_log;"))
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
