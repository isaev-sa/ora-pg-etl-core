"""Р10.13. Обновление заполненных тестовых томов Р9 при остановленных загрузках."""

import argparse
import json
import os
from pathlib import Path

if not __debug__:
    raise SystemExit("Для обновления требуется Python без -O и PYTHONOPTIMIZE")

from access import check_contract
from config_upgrade import TABLES, catalog, fingerprint
from fixtures import oracle_admin, seed_case, snapshot
from lab import check_log, initialize, oracle, pg, state, verify_mounts
from servers import check_catalogs


ADDITIONS = {
    "oracle_policy", "oracle_policy_pkey", "oracle_bindings", "oracle_bindings_pkey",
    "oracle_routes", "oracle_targets", "fdw_names", "oracle_access", "confirm_oracle_target",
}


def _capture(stage, *, upgraded=False):
    check_contract()
    check_catalogs()
    # Сравниваем прежние OID, роли, выдачи и сигнатуры. У заменённых функций
    # и oracle_sources закономерно изменился текст, включать его в хэш нельзя.
    objects = pg("""
        -- В Р9 oracle_sources имеет NULL ACL. Явный REVOKE в Р10 оставляет
        -- эквивалентный список с правами владельца. Сравниваем реальные выдачи.
        SELECT c.relname, c.oid, c.relowner,
               CASE WHEN c.relkind='v' THEN coalesce(c.relacl, acldefault('r',c.relowner))
                    ELSE c.relacl END, c.relkind
        FROM pg_class c WHERE relnamespace = 'etl'::regnamespace
        ORDER BY c.oid;
        SELECT proname, oid, proowner, proacl, prokind, prosecdef, proconfig,
               pg_get_function_arguments(oid)
        FROM pg_proc WHERE pronamespace = 'etl'::regnamespace ORDER BY oid;
    """).splitlines()
    added = [line for line in objects if line.split("|", 1)[0] in ADDITIONS]
    assert sorted(line.split("|", 1)[0] for line in added) == (sorted(ADDITIONS) if upgraded else [])
    # catalog() включает определения таблиц, индексов, колонок и привязки FDW.
    # Исключаем только две новые таблицы и их индексы из сравнения с Р9.
    definitions = [
        line for line in catalog().splitlines()
        if not (line.startswith("etl|") and line.split("|", 3)[2] in ADDITIONS)
    ]
    values = {name: fingerprint(rows) for name, rows in snapshot(TABLES).items()}
    values.update(
        objects=fingerprint([line for line in objects if line not in added]),
        definitions=fingerprint(definitions),
        identity=fingerprint([pg("SELECT system_identifier,current_database() FROM pg_control_system();"),
                              oracle_admin("select dbid from v$database;")]),
        config_xmin=fingerprint(pg("SELECT id,xmin FROM etl.table_config ORDER BY id;")),
        servers=fingerprint(pg("""
            SELECT oid,srvname,srvowner,srvacl FROM pg_foreign_server ORDER BY oid;
            SELECT oid,umserver,umuser FROM pg_user_mapping ORDER BY oid;
        """)),
        sequence=pg("SELECT last_value,is_called FROM etl.run_log_run_id_seq;"),
        oracle_sequence=oracle_admin("""
            select sequence_name||':'||last_number from dba_sequences
            where sequence_owner = sys_context('USERENV','CURRENT_SCHEMA') order by sequence_name;
        """),
    )
    assert values["oracle_sequence"]
    print(stage, fingerprint(values), "sequence", values["sequence"], "new", len(added))
    return values


def _compare(expected, stage, *, upgraded=False):
    actual = _capture(stage, upgraded=upgraded)
    assert actual == expected, [key for key in expected if actual.get(key) != expected[key]]


def _seed():
    assert pg("""
        SELECT count(*),count(*) FILTER (WHERE enabled) FROM etl.table_config;
        SELECT (SELECT count(*) FROM etl.table_state), (SELECT count(*) FROM etl.row_state),
               (SELECT count(*) FROM etl.run_log), (SELECT count(*) FROM :"app".case_src);
        SELECT last_value,is_called FROM etl.run_log_run_id_seq;
    """) == "24|6\n0|0|0|0\n1|f"
    assert oracle_admin("select count(*) from case_src;") == "0"
    seed_case("composite")
    pg("""
        UPDATE etl.table_config SET enabled = true WHERE id IN
            ('in_retention','out_case','in_history_diff','in_history_generation','in_event','out_event');
        UPDATE etl.table_config SET safety_lag = '9 minutes' WHERE id IN ('in_retention','out_case');
        SET ROLE :"runner";
        CALL etl.load('in_retention');
        CALL etl.load('out_case');
        CALL etl.load('in_history_diff');
        CALL etl.load('in_history_generation');
        CALL etl.load('in_history_generation');
        CALL etl.load('in_event');
        CALL etl.load('out_event');
        CALL etl.load('in_event');
        CALL etl.load('out_event');
    """)
    seed_case("composite", append=True)
    assert pg("""
        SELECT count(*) FROM etl.run_log WHERE status='ok';
        SELECT count(*),count(last_watermark),count(last_load_id) FROM etl.table_state;
        SELECT count(*) FROM etl.row_state;
        SELECT count(*) FROM :"app".history_generation_dst;
        SELECT count(*),count(DISTINCT t) FROM :"app".event_dst t;
        SELECT count(*),count(DISTINCT t) FROM :"app".case_src t;
    """) == "9\n6|4|2\n2\n4\n6|3\n6|3"
    assert oracle("select count(*)||':'||count(distinct label) from event_dst;") == "6:3"


def _project(expected):
    # На старой версии Р9 этого помощника ещё нет.
    from r10_01_fdw import LISTS, bindings, destination, install

    single = dict(read_servers=["demo_read"], write_servers=["demo_write"], filter_schemas=["oracle_filt"])
    install(**single)
    failure = pg("""SET ROLE :"runner"; CALL etl.load('out_case');""", failure=True)
    assert "не подтверждено" in failure
    _compare(expected, "unconfirmed", upgraded=True)
    pg(r"""
        \getenv ora LAB_OWNER
        SET ROLE :"owner";
        SELECT etl.confirm_oracle_target('out_case','oracle_write.keyed_dst'::regclass,
                                         'demo_write', :'ora', 'KEYED_DST');
    """)
    binding = pg("TABLE etl.oracle_bindings;")
    assert binding.startswith("out_case|")
    expanded = {key: single[key] + names for key, names in LISTS.items()}
    with destination("r10_01_a"), destination("r10_01_b"), bindings():
        for _ in range(2):
            install(**expanded)
            assert pg("""
                SET ROLE :"owner";
                SELECT project_mode, cardinality(read_servers), cardinality(write_servers),
                       cardinality(filter_schemas) FROM etl.oracle_policy;
                SELECT count(*) FROM etl.oracle_sources;
                SELECT count(*) FROM etl.oracle_targets;
            """) == "t|3|3|3\n13\n6"
            assert pg("TABLE etl.oracle_bindings;") == binding
    install(**single)
    assert pg("TABLE etl.oracle_bindings;") == binding
    _compare(expected, "project", upgraded=True)
    pg("""SET ROLE :"runner"; CALL etl.load('out_case');""")
    log = check_log(9, "out_case", "State-incremental", "pg2oracle", (0, 0, 0, 0))
    assert log["run_id"] == state("out_case")["last_run_id"] == 10
    assert oracle("select count(*) from keyed_dst;") == "3"
    print("three server pairs, preserved binding, confirmed out_case", log["run_id"], log["status"])


def _upgrade(path, setup):
    from r10_01_fdw import INSTALL, install

    expected = json.loads(path.read_text(encoding="utf-8"))
    _compare(expected, "remounted")
    assert "distinct_fdw_servers" in install(write_servers=["r10_01_ra"], failure=True)
    assert pg("SELECT to_regclass('etl.oracle_policy') IS NULL;") == "t"
    _compare(expected, "rollback")
    pg("BEGIN;\n" + INSTALL + "COMMIT;")
    for step in range(3):
        if step:
            initialize(setup)
        assert pg("""
            SELECT project_mode,read_servers,write_servers,filter_schemas FROM etl.oracle_policy;
            SELECT count(*) FROM etl.oracle_bindings;
        """) == "f|{demo_read}|{demo_write}|{oracle_filt}\n0"
        _compare(expected, f"single init {step}", upgraded=True)
    _project(expected)


def main():
    """Создаёт одноразовый снимок или проверяет обновление. Прерывается при расхождении."""
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--seed", type=Path)
    group.add_argument("--upgrade", type=Path)
    parser.add_argument("--xe", action="store_true")
    args = parser.parse_args()
    setup = "/container-entrypoint-initdb.d" if args.xe else "/opt/oracle/scripts/setup"
    assert os.environ["COMPOSE_PROJECT_NAME"]
    verify_mounts(setup)
    assert not pg(r"""
        \connect airflow
        SELECT dag_id FROM dag WHERE NOT is_paused UNION ALL SELECT dag_id FROM dag_run;
    """)
    assert pg("SELECT to_regclass('etl.oracle_policy') IS NULL;") == "t"
    if args.seed:
        with args.seed.open("x", encoding="utf-8") as output:
            _seed()
            json.dump(_capture("R9"), output, sort_keys=True)
    else:
        _upgrade(args.upgrade, setup)


if __name__ == "__main__":
    main()
