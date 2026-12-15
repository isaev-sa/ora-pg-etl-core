"""Р9.7. Запускать из docker/ на отдельном проекте с новыми томами и dev."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from hashlib import sha256
import json
import os

import yaml

from config_apply import configs
from config_demo import CONFIG, FLOW, cli, code, contents, prepared
from config_objects import ROOT, fixtures, lab_names
from etl.scripts.config import load_config
from fixtures import snapshot
from lab import execute, oracle, pg, state
from load import observe
from relations import session
from replace import seed
from retention import hold_row, threshold
from retention_batch import FLOW as CLEAN, TARGET, saved
from retention_fixtures import experiment, seed_target, target_rows
from retention_transactions import key, pid, row_wait, waiting
from scheduled_loads import IN, OUT, blocked_call, catalogs, log_entry, manual, queued, scheduled, uncertain
from scheduler import Scheduler, check_run, discover, enable_schedule, mounted, trigger
from unknown import metadata, wait


BASE = "integrations.base.yaml"
DEV = "envs/dev.yaml"
CRON = {IN: "*/15 * * * *", OUT: "5 * * * *"}


def _atomic(path, value):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(value, encoding="utf-8")
    tmp.replace(path)


def _apply(directory, *selection):
    cli("check", "--offline", *selection, directory=directory)
    preview = cli("apply_config", "--dry-run", *selection, directory=directory)
    applied = cli("apply_config", *selection, directory=directory)
    assert preview.splitlines()[1:] == applied.splitlines()[1:]
    cli("check", *selection, directory=directory)
    return preview


def _expected(directory):
    result = {}
    for flow in load_config("dev", config_dir=directory):
        table, plan = flow.table, flow.planning
        if table.enabled:
            assert plan.postgres_conn_id == "lab"
            result["etl_load_" + table.id] = (
                plan.schedule, plan.timezone, dict(flow_id=table.id, profile=table.profile,
                                                    base_direction=table.direction, postgres_conn_id="lab"))
            if table.id == CLEAN:
                result["etl_retention"] = ("0 3 * * *", "Europe/Moscow",
                                           dict(flow_id=CLEAN, postgres_conn_id="lab"))
    return result


def _configure(directory, names, setup, *, cron=None, bad=False, clean=False):
    # Каждый опыт начинается с исходной базы и своего полного dev.
    base = (CONFIG / BASE).read_text(encoding="utf-8")
    overrides = {row["id"]: row for row in yaml.safe_load((CONFIG / DEV).read_text(encoding="utf-8"))}
    if names[:4] != ["app_schema", "oracle_read", "oracle_write", "oracle_filt"]:
        for name, spec in fixtures(names).items():
            overrides.setdefault(name, {"id": name}).update(source=spec["source"], target=spec["target"])
    for dag, schedule in (cron or {}).items():
        overrides[dag.removeprefix("etl_load_")]["schedule"] = schedule
    if clean:
        overrides.setdefault(CLEAN, {"id": CLEAN}).update(enabled=True, retention_batch=2)
    if bad:
        pair = fixtures(names)
        base += "\n" + yaml.safe_dump([
            dict(pair[name], id=name + "_bad", source=pair[name]["source"] + "_bad", enabled=True)
            for name in ("in", "out")
        ])
    _atomic(directory / BASE, base)
    _atomic(directory / DEV, yaml.safe_dump(list(overrides.values())))
    _apply(directory)
    expected = _expected(directory)
    assert set(expected) == {IN, OUT} | ({IN + "_bad", OUT + "_bad"} if bad else set()) | (
        {"etl_retention", "etl_load_" + CLEAN} if clean else set())
    for dag, direction, zone in ((IN, "oracle2pg", "Europe/Moscow"), (OUT, "pg2oracle", "UTC")):
        assert expected[dag] == ((cron or {}).get(dag, CRON[dag]), zone, dict(
            flow_id=dag.removeprefix("etl_load_"), profile="State-replace",
            base_direction=direction, postgres_conn_id="lab"))
    assert configs()["in"]["target"] != configs()["out"]["target"]
    discover(setup, expected)


def _hashes():
    return code() | {p.name: sha256(p.read_bytes()).hexdigest() for p in (ROOT / "etl/dags").glob("*.py")}


def _new(scheduler, directory, names, setup):
    scheduler.idle()
    dag = "etl_load_" + FLOW
    assert not metadata("SELECT dag_id FROM dag WHERE dag_id='etl_load_r87_new';")
    assert FLOW not in {flow.table.id for flow in load_config("dev", config_dir=directory)}
    baseline, hashes = configs(), _hashes()
    assert FLOW not in baseline
    print("SHA-256 before", hashes)
    with prepared():
        new = dict(id=FLOW, direction="oracle2pg", source=f"{names[1]}.r87_src",
                   target=f"{names[0]}.r87_dst", profile="State-incremental",
                   key_cols=["id"], watermark_col="changed_at", enabled=True,
                   schedule="0 9 * * *", timezone="UTC", postgres_conn_id="lab")
        path = directory / BASE
        base = path.read_text(encoding="utf-8")
        _atomic(path, base + "\n" + yaml.safe_dump([new]))
        before = contents()
        assert "r87_new — новый" in _apply(directory, "--id", FLOW)
        registered = configs()
        assert registered.keys() - baseline.keys() == {FLOW}
        assert all(registered[k] == row for k, row in baseline.items())
        assert state(FLOW) is None and contents()["new"] == before["new"]
        expected = _expected(directory)
        assert set(expected) == {IN, OUT, dag}
        discover(setup, expected)
        assert json.loads(pg('SELECT json_build_array(id,label,changed_at) FROM :"app".r87_dst;')) == [
            1, "old", "2026-01-01T00:00:00"]
        source = oracle("""select json_array(id,label,to_char(changed_at,'YYYY-MM-DD"T"HH24:MI:SS')
                          null on null) from r87_src order by id;""", reader=True)
        full = [[1, "fern", "2026-01-02T00:00:00"], [2, None, "2026-01-03T00:00:00"]]
        assert [json.loads(line) for line in source.splitlines()] == full
        assert observe()[:4] == ({}, "[]", "[]", [])
        with scheduler.active(dag):
            request = trigger(dag)
            run, = scheduler.finish(1)
        span, = check_run(run, dag, manual=request)
        scheduler.accept([run])
        states, history, other, logs, _ = observe()
        log, = logs
        start, end = log_entry(run, 1, span, log, "ok", (1, 1, 0, 0), "oracle2pg", "State-incremental")
        stamp = states[FLOW]["updated_at"]
        assert start <= datetime.fromisoformat(stamp) <= end
        assert states == {FLOW: dict(id=FLOW, last_run_id=log["run_id"], updated_at=stamp,
                                     last_watermark=full[-1][-1], last_load_id=None)}
        assert history == other == "[]" and configs() == registered
        rows = pg('SELECT json_build_array(id,label,changed_at) FROM :"app".r87_dst ORDER BY id;')
        assert [json.loads(line) for line in rows.splitlines()] == full
        print("new before", before["new"], "after", rows, states)
        filled = contents()
        assert cli("apply_config", "--id", FLOW, directory=directory).count("без изменений") == 1
        assert contents() == filled and _hashes() == hashes
        print("SHA-256 after", _hashes())
        _atomic(path, base)
    assert configs() == baseline


def _retention(scheduler, configure):
    scheduler.idle()
    with experiment():
        configure(clean=True)
        oid = int(pg(f"SELECT target::oid FROM etl.table_config WHERE id='{CLEAN}';"))
        pg(f"INSERT INTO etl.table_state VALUES ('{CLEAN}','2025-01-01',3,-1,now());")
        try:
            before = saved()
            del before[TARGET]
            print("retention before", before["etl.table_state"])
            with scheduler.active("etl_retention"):
                with ThreadPoolExecutor() as pool, session() as gate, session() as first, \
                        session() as second, session() as third:
                    gate(key(oid))
                    holder = pid(gate)
                    request = trigger("etl_retention")
                    runner = blocked_call(holder, "retention", CLEAN)
                    cutoff = threshold(waiting(oid, holder, runner), "rolling")
                    rows = seed_target(cutoff)
                    print("retention T", cutoff, "before", rows)
                    blockers = [hold_row(s, rows[i]) for s, i in ((first, 1), (second, 3), (third, 4))]
                    gate("COMMIT;")
                    xids = []
                    for i, send in enumerate((first, second, third)):
                        xids.append(row_wait(oid, blockers[i], runner))
                        assert target_rows() == rows[2*i:]
                        if send is third:
                            # Перед последним DELETE встаём в очередь за ключом нулевой порции.
                            queued_gate = pool.submit(gate, "BEGIN;" + key(oid))
                            waiting(oid, runner, holder)
                        send("COMMIT;")
                    queued_gate.result(timeout=35)
                    waiting(oid, holder, runner)
                    assert target_rows() == rows[5:] and len(set(xids)) == 3
                    gate("COMMIT;")
                run, = scheduler.finish(1)
            check_run(run, "etl_retention", manual=request)
            scheduler.accept([run])
            after = saved()
            del after[TARGET]
            assert before == after and target_rows() == rows[5:]
            print("retention 2/2/1/0", xids, "after", target_rows(), after["etl.table_state"])
        finally:
            pg(f"DELETE FROM etl.table_state WHERE id='{CLEAN}';")


def check(xe):
    """Исполняет Р9.7 отдельно от Р1–Р8. При любом расхождении прерывает приёмку."""
    assert os.environ["COMPOSE_PROJECT_NAME"] and not os.getenv("ETL_CONFIG_DIR")
    assert os.getenv("ETL_ENV", "dev") == "dev"
    scheduler = Scheduler()
    assert not pg("TABLE etl.table_state; TABLE etl.row_state; TABLE etl.run_log;")
    names = lab_names(xe)
    setup = "/container-entrypoint-initdb.d" if xe else "/opt/oracle/scripts/setup"
    initial = snapshot({})
    with mounted(setup) as directory:
        def configure(cron=None, **options):
            scheduler.idle()
            _configure(directory, names, setup, cron=cron, **options)

        configure()
        _new(scheduler, directory, names, setup)
        configure(bad=True)
        with catalogs():
            for flow in ("in_bad", "out_bad"):
                seed(flow)
                manual(scheduler, "etl_load_" + flow, "constraint")
        _retention(scheduler, configure)
        configure()
        enable_schedule()
        with catalogs():
            scheduled(scheduler, configure)
            queued(scheduler)
            manual(scheduler, IN, conf=dict(load_mode="full", delete_check="none", direction="oracle2pg"))
            manual(scheduler, IN, "invalid", dict(load_mode="incremental", direction="pg2oracle"))
            for case in ("after", "no_log"):
                uncertain(scheduler, configure, case)
        configure()
    scheduler.idle()
    assert snapshot({}) == initial
    assert execute("airflow", "airflow", "dags", "list-import-errors", "-o", "json") == "[]"
    wait(lambda: metadata("SELECT dag_id FROM dag WHERE is_active ORDER BY dag_id;").splitlines() == [IN, OUT])
    print("restored", len(scheduler.history), "runs, sequence", pg("SELECT last_value FROM etl.run_log_run_id_seq;"))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--xe", action="store_true")
    check(parser.parse_args().xe)
