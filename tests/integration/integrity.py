"""Проверки полноты State-replace на выделенном контуре из docker/."""

import argparse
from concurrent.futures import ThreadPoolExecutor

from lab import last_run_id, oracle, pg, prepare, state
from relations import rejected, session, wait_for_lock
from replace import target


def denied_cases():
    """Каждый случай меняет только тестовую транзакцию своей попытки."""
    for policy in ("", 'CREATE POLICY some_rows ON :"app".catalog USING (id=21);'):
        yield "out", 'ALTER TABLE :"app".catalog ENABLE ROW LEVEL SECURITY;' + policy, "row-level security"
    yield "in_empty", """
        ALTER TABLE :"app".catalog_dst ENABLE ROW LEVEL SECURITY;
        CREATE POLICY visible ON :"app".catalog_dst FOR SELECT USING (true);
        CREATE POLICY partial ON :"app".catalog_dst FOR DELETE USING (id=80);
    """, "row-level security"
    for event, action, reason in [
        ("INSERT", "IF NEW.id=12 THEN RETURN NULL; END IF; RETURN NEW;", "вставлено"),
        ("INSERT", "RETURN NULL;", "вставлено"),
        ("INSERT", "NEW.label:='changed'; RETURN NEW;", "снимку"),
        ("DELETE", "RETURN NULL;", "после DELETE"),
    ]:
        flow = "in_empty" if event == "DELETE" else "in"
        yield flow, f"""
            CREATE FUNCTION :"app".interfere() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN {action} END;
            $$;
            CREATE TRIGGER interfere BEFORE {event} ON :"app".catalog_dst
            FOR EACH ROW EXECUTE FUNCTION :"app".interfere();
        """, reason
    yield "in", """
        CREATE RULE skip AS ON INSERT TO :"app".catalog_dst DO INSTEAD NOTHING;
    """, "правило записи"
    yield "in", """
        CREATE FUNCTION :"app".later() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RETURN NEW; END;
        $$;
        CREATE CONSTRAINT TRIGGER later AFTER INSERT ON :"app".catalog_dst
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION :"app".later();
    """, "отложенный триггер"
    yield "out", """UPDATE :"app".catalog SET label='' WHERE id=21;""", "out: пустая строка в колонке label"


def seed():
    """Задаёт непустые цели, отличающиеся от обоих снимков."""
    pg("""
        DELETE FROM :"app".catalog_dst;
        INSERT INTO :"app".catalog_dst VALUES (80,'old'),(81,NULL);
    """)
    oracle("delete from catalog_dst;\ninsert into catalog_dst values (90,'old');\ncommit;")
    assert target("in") == [[80, "old"], [81, None]]
    assert target("out") == [[90, "old"]]


def check_text():
    """Проверяет пробел, NULL и строку через отдельное соединение Oracle."""
    pg("""
        BEGIN;
        CREATE TEMP TABLE text_src(id int, label text) ON COMMIT DROP;
        INSERT INTO text_src VALUES (21,' '),(22,NULL),(23,'pine');
        GRANT SELECT ON text_src TO :"owner";
        INSERT INTO etl.table_config(id,direction,source,target,profile,load_mode,
                                     write_mode,delete_check_mode)
        SELECT 'cr_text',direction,'pg_temp.text_src'::regclass,target,profile,load_mode,
               write_mode,delete_check_mode FROM etl.table_config WHERE id='out';
        SET LOCAL ROLE :"owner";
        SELECT etl.confirm_oracle_target('cr_text', format('%I.catalog_dst', :'dst')::regclass,
                                         :'ws', :'ora', 'CATALOG_DST');
        SET LOCAL ROLE :"runner"; CALL etl.load('cr_text'); RESET ROLE;
        DELETE FROM etl.table_config WHERE id='cr_text';
        COMMIT;
    """)
    assert target("out") == [[21, " "], [22, None], [23, "pine"]]


def check_reader():
    """§12.11. Останавливает INSERT после DELETE до проверки старого снимка."""
    last = last_run_id()
    with ThreadPoolExecutor() as pool, session() as barrier:
        barrier("DO $$BEGIN PERFORM pg_advisory_xact_lock(972); END$$;")
        load = pool.submit(pg, """
            BEGIN;
            SET LOCAL statement_timeout='30s';
            CREATE FUNCTION :"app".pause_insert() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN PERFORM pg_advisory_xact_lock(972); RETURN NEW; END;
            $$;
            CREATE TRIGGER pause_insert BEFORE INSERT ON :"app".catalog_dst
            FOR EACH ROW EXECUTE FUNCTION :"app".pause_insert();
            SET LOCAL ROLE :"runner"; CALL etl.load('in'); RESET ROLE;
            DROP TRIGGER pause_insert ON :"app".catalog_dst;
            DROP FUNCTION :"app".pause_insert();
            COMMIT;
        """)
        wait_for_lock("classid=0 AND objid=972")
        assert target("in") == [[80, "old"], [81, None]]
        barrier("COMMIT;")
        load.result()
    assert target("in") == [[11, "birch"], [12, None]]
    run = state("in")["last_run_id"]
    assert pg(f"""SELECT run_id,id,status,deleted,inserted FROM etl.run_log
                  WHERE run_id>{last};""") == f"{run}|in|ok|2|2"
    print("reader OK", run)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--xe", action="store_true")
    prepare(parser.parse_args().xe)
    seed()
    for case in denied_cases():
        rejected(*case)
        print("rejected", case[0], case[2])
    check_text()
    check_reader()
    print("integrity OK")
