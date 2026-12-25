"""Регистрация на одноразовой копии XE без scheduler. Запуск из docker/."""

import argparse
from collections import Counter
from contextlib import closing, contextmanager, redirect_stderr, redirect_stdout
from dataclasses import replace
from io import StringIO
import json
import os
from pathlib import Path
from statistics import median
import sys
from time import perf_counter_ns
import traceback

import psycopg2
from psycopg2.extensions import cursor

from fixtures import oracle_admin
from lab import compose, execute, oracle, pg, verify_mounts

ROOT = Path(__file__).resolve().parents[2]
DAGS = ROOT / "etl/airflow_dags"
sys.path.insert(0, str(DAGS))

from ora_pg_etl.core.scripts.apply_config import _lock
from ora_pg_etl.core.scripts.project_config import load_project, read_policy
from ora_pg_etl.core.scripts.project_db import read_session, run_groups


def _log(event, **data):
    print(json.dumps(dict(event=event, **data), ensure_ascii=False), flush=True)


def _environment():
    if ((ROOT / ".git").exists() or os.environ.get("R11_DISPOSABLE") != str(ROOT)
            or Path.cwd() != ROOT / "docker" or not os.environ.get("COMPOSE_PROJECT_NAME")
            or os.environ.get("LAB_IMAGE") != "gvenzl/oracle-xe:21-slim-faststart"
            or os.environ.get("LAB_SETUP") != "/container-entrypoint-initdb.d"
            or any(k.startswith("PG") and k != "PG_PORT" for k in os.environ)):
        raise SystemExit("Нужна одноразовая копия из инструкции XE, только PG_PORT из переменных PG*")
    assert not compose("ps", "-q", "airflow"), "Для проверки нужен стенд без scheduler"
    port = int(os.environ["PG_PORT"])
    assert compose("port", "postgres", "5432") == f"127.0.0.1:{port}"
    verify_mounts(os.environ["LAB_SETUP"], airflow=False)
    version = oracle("select version_full from product_component_version where product like 'Oracle Database%';")
    assert version.startswith("21.") and pg("SHOW server_version_num;") == "170005"
    cluster = pg("SELECT system_identifier FROM pg_catalog.pg_control_system();")
    policy = tuple(replace(rule, installation=cluster) for rule in read_policy(DAGS)
                   if rule.env == "DEV" and rule.project == "billing")
    clients, balances, payments = load_project("billing", "DEV", DAGS / "billing/etl/config", policy=policy)
    # Только тестовый пароль текущего стенда. Не включаем получение реквизитов в замеры.
    password = execute("postgres", "printenv", "SINGLE_PASS")
    routes = {"pg_dwh_dev": "dwh", "pg_analytics_dev": "analytics"}

    def connect(conn_id):
        return psycopg2.connect(host="127.0.0.1", port=port, dbname=routes[conn_id], connect_timeout=10,
                                user="airflow_fdw", password=password)

    for flow, query, expected in (
        (clients, "SELECT id FROM oracle_billing.clients ORDER BY id", [(11,), (12,)]),
        (balances, "SELECT id FROM oracle_billing.balances", []),
        (payments, "SELECT payment_id FROM oracle_billing.payments ORDER BY payment_id", [(21,), (22,)]),
    ):
        with read_session(flow, policy, connect)() as cur:
            cur.execute(query)
            assert cur.fetchall() == expected
            cur.execute("""
                SELECT release_version, schema_revision, owner_role,
                       (SELECT extversion FROM pg_extension WHERE extname='oracle_fdw'),
                       current_setting('work_mem'), current_setting('TimeZone')
                FROM etl.core_version
            """)
            release, revision, owner, extension, work_mem, zone = cur.fetchone()
            assert (release, revision, owner) == ("0.10.0", 10, "airflow_fdw") and extension
            _log("preflight", flow=flow.table.id, oracle=version, postgres="17.5", oracle_fdw=extension,
                 python=sys.version.split()[0], release=release, revision=revision, owner=owner,
                 work_mem=work_mem, time_zone=zone, rows=len(expected))
    return (clients, payments, balances), policy, connect


@contextmanager
def _observer(flow, connect):
    # В отдельном сеансе видны только зафиксированные изменения регистрации.
    with closing(connect(flow.planning.postgres_conn_id)) as conn, conn.cursor() as cur:
        conn.autocommit = True
        yield cur


def _flow(template, suffix, **fields):
    return replace(template, dag_id="billing_load_sd_" + suffix,
                   table=replace(template.table, id="billing__sd_" + suffix, **fields))


def _snapshot(cur, flows):
    cur.execute("""
        SELECT c.id, c.xmin::text, to_jsonb(c), b.xmin::text, to_jsonb(b)
        FROM etl.table_config c LEFT JOIN etl.oracle_bindings b USING (id)
        WHERE c.id = ANY(%s) ORDER BY c.id
    """, ([f.table.id for f in flows],))
    return cur.fetchall()


def _oracle_counters():
    # V$SQL — накопительные счётчики кэшированных курсоров. Не читаем и не печатаем SQL.
    values = oracle_admin("""
        SELECT nvl(sum(parse_calls),0)||'|'||nvl(sum(executions),0)
        FROM v$sql WHERE parsing_schema_name='BILLING_READER';
    """)
    return tuple(map(int, values.split("|")))


def _sample(operation, flows, policy, connect):
    counts = Counter(connections=0, execute=0, explain=0)

    class Counted(cursor):
        def execute(self, query, *args, **kwargs):
            counts["execute"] += 1
            if isinstance(query, str) and query.lstrip().upper().startswith("EXPLAIN"):
                counts["explain"] += 1
            return super().execute(query, *args, **kwargs)

    def counted(conn_id):
        conn = connect(conn_id)
        counts["connections"] += 1
        conn.cursor_factory = Counted
        return conn

    start = perf_counter_ns()
    result = run_groups(operation, flows, policy, counted, project="billing")
    elapsed = (perf_counter_ns() - start) / 1_000_000
    return result, counts, elapsed


def _measure(clients, policy, connect, cur):
    # Три State-full с общей локальной целью и PK(id). Без by_key_period вложенного EXPLAIN нет.
    good = tuple(_flow(clients, "bench_" + name) for name in ("a", "b", "c"))
    bad = (good[0], _flow(clients, "bench_b", source="oracle_billing.sd_absent"),
           _flow(clients, "bench_c", key_cols=("label",)))
    ids = [f.table.id for f in good]
    assert not _snapshot(cur, good), "Требуется новая копия без регистраций замера"
    first = run_groups("apply", good, policy, connect, project="billing")
    assert all(r.status == "committed" for r in first) and len(_snapshot(cur, good)) == 3

    for flows, case in ((good, "ok"), (bad, "errors")):
        for op in ("preview", "apply", "check"):
            expected = ("committed" if op == "apply" else "ok") if flows == good else (
                "rolled_back" if op == "apply" else "failed")
            elapsed = []
            for iteration in range(6):
                # Preview видит изменения, apply действительно записывает три строки.
                # Check сравнивает с исправной регистрацией тех же трёх ID.
                cur.execute("UPDATE etl.table_config SET enabled=%s WHERE id=ANY(%s)", (op == "check", ids))
                assert cur.rowcount == 3
                before = _snapshot(cur, good)
                if iteration == 1:
                    parse, executions = _oracle_counters()
                result, counts, ms = _sample(op, flows, policy, connect)
                assert result[0].ok and [r.status for r in result[1:]] == [expected] * 2, (case, op, result)
                if op == "check":
                    assert {key for r in result for key in r.failed_ids} == (set() if flows == good else set(ids[1:]))
                assert counts["connections"] == 3
                assert counts["explain"] == ((3 if flows == good else 1) if op == "check" else 0)
                after = _snapshot(cur, good)
                if expected == "committed":
                    assert [row[2] for row in after] == [row[2] | {"enabled": True} for row in before]
                elif op == "apply":
                    assert after[1:] == before[1:] and after[0][2]["enabled"]
                else:
                    assert after == before
                if iteration:
                    elapsed.append(ms)
                _log("sample" if iteration else "warmup", case=case, op=op, iteration=iteration,
                     status=expected, **counts, ms=ms)
            last_parse, last_exec = _oracle_counters()
            _log("summary", case=case, op=op, repeats=len(elapsed), min_ms=min(elapsed),
                 median_ms=median(elapsed), max_ms=max(elapsed),
                 xe_parse_calls=last_parse - parse, xe_executions=last_exec - executions)


def _fixtures():
    # Эти объекты остаются только в одноразовой копии. Отказы вызывают
    # планы реальных VIEW и триггер второй записи.
    pg("""
        BEGIN;
        CREATE SCHEMA sd_closed;
        CREATE TABLE sd_closed.clients (id int);
        CREATE ROLE sd_view_owner NOLOGIN;
        GRANT USAGE ON SCHEMA oracle_billing TO sd_view_owner;
        GRANT USAGE ON FOREIGN SERVER billing_read TO sd_view_owner;
        GRANT SELECT ON oracle_billing.clients TO sd_view_owner;
        CREATE VIEW filter_billing.sd_mapping AS SELECT * FROM oracle_billing.clients;
        ALTER VIEW filter_billing.sd_mapping OWNER TO sd_view_owner;
        GRANT SELECT ON filter_billing.sd_mapping TO airflow_fdw;

        SET LOCAL ROLE app_owner;
        CREATE SEQUENCE billing.sd_sequence;
        CREATE TABLE billing.sd_insert (LIKE billing.clients INCLUDING ALL);
        CREATE TABLE billing.sd_delete (LIKE billing.clients INCLUDING ALL);
        CREATE TABLE billing.sd_retention (LIKE billing.clients INCLUDING ALL);
        CREATE TABLE billing.sd_plan (LIKE billing.clients INCLUDING ALL);
        CREATE TABLE billing.sd_types (id int PRIMARY KEY, label int, updated_at timestamp);
        GRANT SELECT, UPDATE ON billing.sd_insert TO airflow_fdw;
        GRANT SELECT, INSERT, UPDATE ON billing.sd_delete, billing.sd_types TO airflow_fdw;
        GRANT SELECT, INSERT, UPDATE, DELETE ON billing.sd_retention, billing.sd_plan TO airflow_fdw;
        CREATE VIEW billing.sd_local AS SELECT * FROM billing.balances;
        GRANT SELECT ON billing.sd_local TO airflow_fdw;
        -- Планировщик вычисляет IMMUTABLE без аргументов уже при EXPLAIN.
        -- Прикладная функция может передать тот же код, что и проверка PK.
        CREATE FUNCTION billing.sd_marker_plan() RETURNS boolean
        LANGUAGE plpgsql IMMUTABLE SECURITY INVOKER SET search_path = pg_catalog, pg_temp AS $$
        BEGIN
            RAISE EXCEPTION 'sd_marker_message' USING CONSTRAINT='etl_key_unique',
                DETAIL='sd_marker_detail', HINT='sd_marker_hint';
        END;
        $$;
        REVOKE ALL ON FUNCTION billing.sd_marker_plan() FROM PUBLIC;
        GRANT EXECUTE ON FUNCTION billing.sd_marker_plan() TO airflow_fdw;

        SET LOCAL ROLE airflow_fdw;
        CREATE VIEW oracle_billing.sd_untrusted AS SELECT * FROM oracle_billing.clients;
        -- OFFSET препятствует переносу внешнего предиката по ключу.
        CREATE VIEW filter_billing.sd_plan AS SELECT * FROM oracle_billing.clients OFFSET 0;
        CREATE VIEW filter_billing.sd_plan_error AS
            SELECT * FROM oracle_billing.clients WHERE billing.sd_marker_plan();
        CREATE VIEW filter_billing.sd_plan_division AS
            SELECT * FROM oracle_billing.clients WHERE 1 / 0 > 0;
        CREATE VIEW filter_billing.sd_marker_query AS
            WITH filtered AS (SELECT * FROM oracle_billing.clients WHERE label <> 'sd_marker_literal')
            SELECT * FROM filtered;

        RESET ROLE;
        CREATE FUNCTION billing.sd_block() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF NOT EXISTS (SELECT FROM etl.table_config WHERE id='billing__sd_prior' AND enabled) THEN
                RAISE EXCEPTION 'первое изменение отсутствует' USING ERRCODE = '23514';
            END IF;
            -- Даже совпадение SQLSTATE и CONSTRAINT с валидацией ключа
            -- не означает ошибку PK на этапе записи регистрации.
            RAISE EXCEPTION 'sd_marker_message' USING DETAIL='sd_marker_detail', HINT='sd_marker_hint',
                CONSTRAINT='etl_key_unique';
        END;
        $$;
        CREATE TRIGGER sd_block AFTER INSERT ON etl.table_config
            FOR EACH ROW WHEN (NEW.id='billing__sd_write') EXECUTE FUNCTION billing.sd_block();
        COMMIT;
    """)


def _run(op, flows, policy, connect):
    # Не копируем ошибку проверки в отчёт, даже если маркер появился в traceback.
    output = StringIO()
    with redirect_stdout(output), redirect_stderr(output):
        try:
            results = run_groups(op, flows, policy, connect, project="billing")
        except Exception:
            traceback.print_exc(file=output)
            results = ()
    text = (output.getvalue() + repr(results)).lower()
    assert "sd_marker" not in text, "Маркер из данных, политики, SQL или исключения попал в вывод"
    assert results, "run_groups прервался без отчёта"
    if op in ("preview", "check"):
        assert "commit" not in text
    return results


def _expect(result, op, status, *issues):
    assert result.status == status, (result.postgres, op, result.status, status)
    ids = {f.table.id for f, *_ in issues if f}
    assert set(result.failed_ids) == ids and len(result.failed_ids) == len(ids), (op, sorted(ids))
    for flow, stage, *parts in issues:
        owner = flow.table.id if flow else "группа"
        prefix = f"{owner} — {op} / {stage} — "
        assert any(m.startswith(prefix) and all(p in m for p in parts)
                   for m in result.messages), (prefix, parts)
    _log("verified", postgres=result.postgres, operation=op, status=status,
         checks=[(f.table.id if f else "группа", *parts) for f, *parts in issues])


def _catalog(clients, balances, policy, connect, cur):
    # Одна и та же foreign table сначала проходит регистрацию. После смены
    # ограничений в политике расхождение обнаруживается только под SAVEPOINT.
    binding = _flow(clients, "binding")
    original = _flow(clients, "missing")
    healthy = _flow(balances, "export")
    flows = (binding, original, healthy)
    for first in _run("apply", flows, policy, connect):
        _expect(first, "apply", "committed")
    before = _snapshot(cur, flows)
    assert len(before) == 3 and any(row[4] for row in before)
    for op in ("preview", "apply", "check"):
        for result in _run(op, flows, policy, connect):
            _expect(result, op, "committed" if op == "apply" else "ok")
        assert _snapshot(cur, flows) == before

    wrong_read = tuple(replace(rule, reads=(replace(rule.reads[0], table="SD_MARKER_POLICY"),))
                       if rule.database == "dwh" and rule.project == clients.project else rule for rule in policy)
    missing = _flow(clients, "missing", source="oracle_billing.sd_absent")
    for pair in ((binding, missing), (missing, binding)):
        for op in ("preview", "apply", "check"):
            *failed, passed = _run(op, (*pair, healthy), wrong_read, connect)
            _expect(passed, op, "committed" if op == "apply" else "ok")
            issues = [(binding, "source", "привязка Oracle", "Сверьте"),
                      (missing, "source", "объект отсутствует", "Проверьте")]
            if op == "check":
                issues.extend((f, "pushdown", "не проверялся", "повторите") for f in pair)
                assert not any(m.startswith(healthy.table.id) and "pushdown" in m for m in passed.messages)
            for flow, result in zip(pair, failed, strict=True):
                _expect(result, op, "rolled_back" if op == "apply" else "failed", *(v for v in issues if v[0] == flow))
            assert _snapshot(cur, flows) == before

    wrong_write = tuple(replace(rule, writes=(replace(rule.writes[0], table="SD_MARKER_POLICY"),))
                        if rule.database == "dwh" else rule for rule in policy)
    result, = _run("apply", [healthy], wrong_write, connect)
    _expect(result, "apply", "rolled_back", (healthy, "target", "привязка Oracle", "Сверьте"))
    assert _snapshot(cur, flows) == before

    cur.execute("UPDATE etl.table_config SET load_cols=ARRAY['id','sd_marker_row'] WHERE id=%s",
                (original.table.id,))
    left, result, right = _run("check", flows, policy, connect)
    assert left.ok and right.ok
    _expect(result, "check", "failed", (original, "registration", "поле load_cols отличается", "Сверьте"))
    cur.execute("INSERT INTO etl.table_state(id) VALUES (%s)", (binding.table.id,))
    changed = _flow(clients, "binding", source="filter_billing.clients")
    changed_result, absent = _run("apply", [changed, missing], policy, connect)
    _expect(changed_result, "apply", "rolled_back", (changed, "state", "нельзя менять source", "новый ID"))
    _expect(absent, "apply", "rolled_back", (missing, "source", "объект отсутствует"))


def _objects(clients, balances, policy, connect, cur):
    policy = tuple(replace(rule, targets=(*rule.targets, "sd_closed")) for rule in policy)
    state = "SQLSTATE P0001"
    cases = [
        (_flow(clients, "kind", source="billing.sd_sequence"), "source", "тип объекта", "Проверьте"),
        (_flow(clients, "usage", target="sd_closed.clients"), "target", "USAGE", "схему"),
        (_flow(clients, "insert", target="billing.sd_insert"), "target", "INSERT"),
        (_flow(clients, "view", source="oracle_billing.sd_untrusted"), "source", "filter_schemas", state),
        (_flow(clients, "server", source="oracle_billing.balances"), "source", "сервер FDW", state),
        (_flow(clients, "mapping", source="filter_billing.sd_mapping"), "source", "USER MAPPING", state),
        (_flow(balances, "local", source="billing.sd_local"), "source", "локальная таблица", state),
        (_flow(clients, "types", target="billing.sd_types"), "load_cols", "при вставке", "SQLSTATE 42804"),
        (_flow(clients, "projection", load_cols=("id", "sd_marker_col")), "load_cols", "проекцию", state),
        (_flow(clients, "key", key_cols=("label",)), "key_cols", "PK или UNIQUE", state),
        (_flow(clients, "mark", profile="State-incremental", load_mode="incremental", watermark_col="label"),
         "watermark_col", "timestamp without time zone", state),
        (_flow(clients, "delete", target="billing.sd_delete", delete_check_mode="by_key_full"),
         "target", "сверки удалений", "DELETE", state),
        (_flow(clients, "retain", target="billing.sd_retention", retention_col="label",
               retention_interval="7 days"), "retention", "retention_col", "date", state),
    ]
    flows = [flow for flow, *_ in cases]
    results = _run("apply", flows, policy, connect)
    for result, case in zip(results, cases, strict=True):
        _expect(result, "apply", "rolled_back", case)
    for msg in (m for result in results for m in result.messages):
        if msg.startswith("billing__sd_mapping "):
            assert "filter_schemas" not in msg
        if msg.startswith("billing__sd_local "):
            assert " / target " not in msg and " / pushdown " not in msg
    assert not _snapshot(cur, flows)


def _plans(clients, policy, connect, cur):
    keys = _flow(clients, "plan", profile="State-incremental", load_mode="incremental",
                 watermark_col="updated_at", source="filter_billing.sd_plan", target="billing.sd_plan",
                 delete_check_mode="by_key_period", delete_check_col="updated_at", delete_check_interval="7 days")
    rejected, = _run("apply", [keys], policy, connect)
    _expect(rejected, "apply", "rolled_back", (keys, "delete_check", "ключ", "Oracle query", "SQLSTATE P0001"))
    assert not _snapshot(cur, [keys])

    # Сам EXPLAIN завершился ошибкой. Содержимое плана в этом случае неизвестно.
    for name, state in (("plan_error", "P0001"), ("plan_division", "22012")):
        broken = _flow(keys, name, source=f"filter_billing.sd_{name}")
        failed, = _run("apply", [broken], policy, connect)
        _expect(failed, "apply", "rolled_back", (broken, "delete_check", "план", "Проверьте", f"SQLSTATE {state}"))
        message, = failed.messages
        assert all(word not in message.lower() for word in ("pk", "unique", "передач", "oracle query"))
        assert not _snapshot(cur, [broken])

    view = _flow(clients, "cte", source="filter_billing.sd_marker_query")
    preview, = _run("preview", [view], policy, connect)
    _expect(preview, "preview", "ok")
    assert not _snapshot(cur, [view])
    committed, = _run("apply", [view], policy, connect)
    _expect(committed, "apply", "committed")
    registered = _snapshot(cur, [view])
    assert len(registered) == 1
    for _ in range(2):
        result, = _run("check", [view], policy, connect)
        _expect(result, "check", "failed", (view, "pushdown", "WITH", "простой SELECT"))
        assert _snapshot(cur, [view]) == registered


def _rollback(clients, payments, policy, connect, cur):
    prior = _flow(clients, "prior", enabled=False)
    second = _flow(clients, "write")
    neighbor = _flow(payments, "neighbor")
    initial, = _run("apply", [prior], policy, connect)
    _expect(initial, "apply", "committed")
    previous = _snapshot(cur, [prior, second])
    assert len(previous) == 1 and previous[0][2]["enabled"] is False
    with _observer(neighbor, connect) as other:
        assert not _snapshot(other, [neighbor])
        # Сначала COMMIT другой БД, затем ошибка второй записи в dwh.
        success, local, failure = _run("apply", [neighbor, _flow(clients, "prior"), second], policy, connect)
        assert (success.postgres, failure.postgres) == ("analytics", "dwh")
        _expect(success, "apply", "committed")
        _expect(failure, "apply", "rolled_back", (second, "registration", "Проверьте", "SQLSTATE P0001"))
        assert all("UNIQUE" not in m for m in failure.messages)
        assert local.ok and _snapshot(cur, [prior])[0][2]["enabled"]
        assert not _snapshot(cur, [second])
        assert len(_snapshot(other, [neighbor])) == 1
        checked, = _run("check", [neighbor], policy, connect)
        _expect(checked, "check", "ok")
    _log("rollback_verified", dwh="one committed, one rolled back", analytics="committed")


def _session(clients, policy, connect):
    flows = [_flow(clients, name) for name in ("one", "two")]
    opened = []

    def wrong_database(conn_id):
        opened.append(conn_id)
        return connect("pg_analytics_dev")

    def unavailable(conn_id):
        raise psycopg2.OperationalError("sd_marker_connect")

    for factory in (wrong_database, unavailable):
        for flow, result in zip(flows, _run("check", flows, policy, factory), strict=True):
            assert result.status == "failed"
            assert all(m.startswith(f"{flow.table.id} — check / session") for m in result.messages)
    assert opened == [clients.planning.postgres_conn_id] * 2
    for result in _run("apply", flows, (), wrong_database):
        _expect(result, "apply", "rejected", (None, "policy", "правил"))
    assert len(opened) == 2


def _direct_update(clients, policy, connect, cur):
    # Прямая запись уже держит строку при входе в триггер. Если она ждёт
    # регистрации, следующий UPSERT в этой регистрации попадёт во взаимоблокировку.
    flow = _flow(clients, "direct")
    committed, = _run("apply", [flow], policy, connect)
    assert committed.ok
    key = flow.table.id
    before = _snapshot(cur, [flow])
    cur.execute("SET lock_timeout = '2s'")
    try:
        with closing(connect(flow.planning.postgres_conn_id)) as conn, conn.cursor() as writer:
            _lock(writer, [flow.table])
            try:
                cur.execute("UPDATE etl.table_config SET enabled = NOT enabled WHERE id=%s", (key,))
            except psycopg2.errors.LockNotAvailable as exc:
                assert exc.diag.message_primary == f"Поток {key} занят"
            else:
                raise AssertionError("Прямое изменение занятого ID разрешено")
            writer.execute("""
                INSERT INTO etl.table_config SELECT * FROM etl.table_config WHERE id=%s
                ON CONFLICT (id) DO UPDATE SET enabled=EXCLUDED.enabled
            """, (key,))
            assert writer.rowcount == 1
            conn.commit()
    finally:
        cur.execute("RESET lock_timeout")
    assert _snapshot(cur, [flow])[0][2:] == before[0][2:]
    _log("direct_update", status="55P03", upsert="committed")


def _transactions(clients, policy, connect, cur):
    flow = _flow(clients, "uncertain")
    with _observer(flow, connect) as lock:
        lock.execute("SELECT pg_advisory_lock(hashtextextended(%s, 0))", (flow.table.id,))
        busy, = _run("apply", [flow], policy, connect)
        assert busy.status == "busy" and "Дождитесь" in busy.messages[0] and flow.table.id in busy.messages[0]
        assert not _snapshot(cur, [flow])

    class LostResponse:
        def __init__(self, connection):
            self.connection = connection

        def __getattr__(self, name):
            return getattr(self.connection, name)

        def commit(self):
            self.connection.commit()
            raise ConnectionError("sd_marker_commit")

    def lose_response(conn_id):
        conn = connect(conn_id)
        return LostResponse(conn) if conn_id == flow.planning.postgres_conn_id else conn

    uncertain, = _run("apply", [flow], policy, lose_response)
    assert uncertain.status == "unknown" and "COMMIT" in uncertain.messages[0] and flow.table.id in uncertain.messages[0]
    committed = _snapshot(cur, [flow])
    assert len(committed) == 1
    checked, = _run("check", [flow], policy, connect)
    _expect(checked, "check", "ok")
    assert _snapshot(cur, [flow]) == committed


def _cases(templates, policy, connect, cur):
    clients, payments, balances = templates
    _fixtures()
    _catalog(clients, balances, policy, connect, cur)
    _objects(clients, balances, policy, connect, cur)
    _plans(clients, policy, connect, cur)
    _rollback(clients, payments, policy, connect, cur)
    _session(clients, policy, connect)
    _direct_update(clients, policy, connect, cur)
    _transactions(clients, policy, connect, cur)
    _log("completed")


def main():
    """Проверяет стенд и выполняет выбранную серию. Любое расхождение прерывает тест."""
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--xe", action="store_true", required=True)
    parser.add_argument("--measure", action="store_true", help="измерить три операции на одной группе")
    args = parser.parse_args()
    templates, policy, connect = _environment()
    with _observer(templates[0], connect) as cur:
        if args.measure:
            _measure(templates[0], policy, connect, cur)
        else:
            _cases(templates, policy, connect, cur)


if __name__ == "__main__":
    main()
