"""Обновление копии 0.3.0 и оба перехода под обычными логинами с работающим scheduler."""

import argparse
from contextlib import contextmanager
import json
from pathlib import Path

import psycopg2

from fixtures import oracle_admin
from lab import execute, last_run_id, pg, state
from r11_airflow import ADMIN, SYNC, fingerprint, log, meta, parsed, pause, probe, write
from r12_checkpoint import (CLIENT_ROWS, CLIENTS, DWH_FLOWS, check_core, idle, install, install_twice,
                            last_sync_id, load_clients, offline, prepare_run, ready, single_config, start_scheduler)
from r12_lab import backup
from r12_snapshot import RIGHTS, compare, permitted, snapshot

OWNERS = {"split": "etl_owner", "single": "airflow_fdw"}


def save(report, name):
    """Сохраняет полный снимок по окончании этапа. В файле только хеши строк."""
    data = snapshot(name)
    with (report / (name + ".json")).open("x", encoding="utf-8") as output:
        json.dump(data, output, sort_keys=True, indent=2)
    return data


def stopped():
    """Проверяет паузы всех DAG и отсутствие незавершённых операций перед передачей прав."""
    pause(ADMIN)
    idle()
    assert meta("SELECT count(*) FROM dag WHERE is_active AND NOT is_paused") == "0"
    assert pg("""SELECT count(*) FROM pg_stat_activity WHERE datname=current_database()
        AND backend_type='client backend' AND pid<>pg_backend_pid();""") == "0"


def roles(old, new, *, granted=False):
    """Сверяет обе стороны членства, права на БД и возможность принять объекты ядра."""
    facts = pg(f"""
        SELECT pg_has_role('{old}','{new}','MEMBER'), pg_has_role('{new}','{old}','MEMBER'),
               pg_has_role('{new}','{old}','USAGE'), pg_has_role('{new}','{old}','SET'),
               has_database_privilege('{new}',current_database(),'CREATE'),
               has_database_privilege('{new}',current_database(),'TEMPORARY');
    """)
    assert facts == ("f|t|t|f|t|t" if granted else "f|f|f|f|t|t"), facts
    log("проверено членство в обе стороны", old=old, new=new, temporary=granted)


@contextmanager
def membership(old, new):
    """Администратор стенда выдаёт ранее отсутствовавшее членство и снимает его при любом исходе."""
    roles(old, new)
    pg(f"GRANT {old} TO {new} WITH INHERIT TRUE, SET FALSE;")
    try:
        roles(old, new, granted=True)
        yield
    finally:
        pg(f"REVOKE {old} FROM {new};")
        roles(old, new)


@contextmanager
def fault(old, new):
    """Прерывает DDL между передачами таблиц. Сам установщик остаётся неизменным."""
    pg(f"""
        BEGIN;
        CREATE FUNCTION public.r12_stop_transfer() RETURNS event_trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF EXISTS (SELECT FROM pg_class WHERE relnamespace='etl'::regnamespace
                       AND relkind='r' AND relowner='{new}'::regrole)
               AND EXISTS (SELECT FROM pg_class WHERE relnamespace='etl'::regnamespace
                           AND relkind='r' AND relowner='{old}'::regrole) THEN
                RAISE EXCEPTION 'R12: прервана передача таблиц';
            END IF;
        END;
        $$;
        CREATE EVENT TRIGGER r12_stop_transfer ON ddl_command_end WHEN TAG IN ('ALTER TABLE')
        EXECUTE FUNCTION public.r12_stop_transfer();
        COMMIT;
    """)
    try:
        yield
    finally:
        pg("DROP EVENT TRIGGER r12_stop_transfer; DROP FUNCTION public.r12_stop_transfer();")


def denied(mode, reason, *, transfer=True):
    """Принимает только ожидаемую причину отказа PostgreSQL."""
    try:
        install(mode, transfer=transfer)
    except psycopg2.Error as exc:
        error = exc.diag.message_primary
        assert reason in error, error
        log("отказ установки", mode=mode, message=error, sqlstate=exc.pgcode)
    else:
        raise AssertionError(f"Ожидался отказ при переключении в {mode}")


def check_detection(mode):
    """Проверяет обнаружение лишних прав, которые не видны при пробном вызове от etl_runner."""
    if mode == "split":
        grant = "GRANT EXECUTE ON PROCEDURE etl.load(text,text,text,text) TO PUBLIC;"
        extra = "public|routine|etl.load(text,text,text,text)|f"
    else:
        grant = "GRANT SELECT ON etl.table_config TO etl_runner;"
        extra = "etl_runner|relation|table_config|f"
    rights = pg("BEGIN;" + grant + RIGHTS + "ROLLBACK;")
    assert extra in rights.splitlines() and not permitted(mode, rights), rights
    assert permitted(mode, pg(RIGHTS))
    log("лишнее право обнаружено и отменено", mode=mode, privilege=extra)


def transfer(report, source, target):
    """Проверяет отказы, успешную передачу, снятие прав и повтор с выключенным флагом."""
    stopped()
    old, new = OWNERS[source], OWNERS[target]
    check_core(source)
    roles(old, new)
    backup(report / f"before-{target}.dump")
    before = save(report, f"before-{target}")

    denied(target, "наслед")
    compare(before, snapshot("нет членства"))
    with membership(old, new):
        denied(target, "allow_role_change", transfer=False)
    compare(before, snapshot("нет разрешения"))
    with fault(old, new), membership(old, new):
        denied(target, "R12: прервана передача таблиц")
    compare(before, snapshot("откат после сбоя"))
    with membership(old, new):
        install(target, transfer=True)
    check_core(target)
    check_detection(target)
    after = save(report, f"after-{target}")
    compare(before, after, change="switch")
    install(target)
    check_core(target)
    compare(after, snapshot("повтор без разрешения"))


def connections(mode, original):
    """Меняет Connections и YAML. Возвращает исходные файлы и последний id sync до снятия паузы."""
    execute("airflow", "python", "-c",
            "from pathlib import Path; import sys; Path('/opt/airflow/r12-mode').write_text(sys.argv[1])", mode)
    if mode == "single":
        original = single_config()
    else:
        for path, text in original.items():
            write(path, text)
    execute("airflow", "bash", "/opt/airflow/lab.sh", "--policy-only")
    offline()
    labels = probe("crm_labels")
    for dag in (ADMIN, SYNC):
        parsed(dag, expected=labels[dag])
    before = last_sync_id()
    pause(ADMIN, False)
    pause(SYNC, False)
    return original, before


def advance(rows, label):
    """Даёт новую строку и меняет старую вне окна safety_lag. Полное чтение испортило бы приёмник."""
    key = len(rows) + 1
    result = oracle_admin(f"""
        update r10_crm.clients set label='stale{key}' where id=1;
        insert into r10_crm.clients (id,label,updated_at) values ({key},'{label}',timestamp '2026-01-{key:02} 00:00:00');
        commit;
        select label from r10_crm.clients where id=1;
    """)
    assert result == f"stale{key}", result
    rows.append((key, label))
    load_clients(rows, 1, first=False)


def main():
    """Запускает полный цикл на сохранённых томах режима upgrade. Существующие отчёты не заменяет."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--xe", action="store_true")
    parser.add_argument("--snapshot", required=True, type=Path)
    parser.add_argument("--report", required=True, type=Path)
    args = parser.parse_args()
    before = prepare_run(args.xe, args.snapshot, upgrade=True)
    offline()
    args.report.mkdir(mode=0o700)
    assert pg("SELECT release_version,schema_revision FROM etl.core_version;") == "0.3.0|2"
    backup(args.report / "before-upgrade.dump")
    install("split")
    check_core("split")
    assert pg("""
        SELECT count(*), count(steps), (SELECT count(*) FROM etl.load_step_history) FROM etl.run_log;
        SELECT revision, release_version FROM etl.schema_migrations ORDER BY revision;
    """) == "7|0|0\n1|0.3.0\n2|0.3.0\n3|0.7.0\n4|0.7.0\n5|0.7.0"
    upgraded = save(args.report, "upgraded")
    compare(before, upgraded, change="upgrade")
    install("split")
    compare(upgraded, snapshot("повтор после обновления"))
    install_twice("split", "analytics")
    sync_after = start_scheduler(args.xe)
    identity = fingerprint()
    initial = previous = ready(sync_after)
    rows = CLIENT_ROWS.copy()
    load_clients(rows, 0, first=True)

    original = None
    for source, target, label in (("split", "single", "elm"), ("single", "split", "lime")):
        position = state(CLIENTS), last_run_id()
        transfer(args.report, source, target)
        original, sync_after = connections(target, original)
        previous = ready(sync_after, previous)
        assert (state(CLIENTS), last_run_id()) == position
        if target == "split":
            for flow in DWH_FLOWS:
                assert previous[flow]["registration"] == initial[flow]["registration"]
                assert previous[flow]["generation"] != initial[flow]["generation"]
        advance(rows, label)
        assert identity == fingerprint()
        log("переход завершён", mode=target, scheduler=identity)
    save(args.report, "final")


if __name__ == "__main__":
    main()
