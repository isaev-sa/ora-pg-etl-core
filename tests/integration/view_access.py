"""Прямые вызовы и регистрация на одноразовой паре PostgreSQL и XE без scheduler.

Запуск из docker/ на отдельной свежей копии. Перезаписывает
только тестовый приёмник R10_CRM.RESULTS, меняет права и определения на копии.
"""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from unittest.mock import Mock, patch

import psycopg2

from fixtures import oracle_admin
from load_progress import Guard, ProgressLab, one, wait_for
from ora_pg_etl.core import runtime
from ora_pg_etl.core.etl_load import LoadStopped, UncertainLoad, run_load
from ora_pg_etl.core.scripts import access_policy, apply_config, config_db, project_config
from ora_pg_etl.core.scripts.check_db import check_registered
from ora_pg_etl.core.scripts.config import TableConfig
from ora_pg_etl.core.scripts.diagnostics import Issue
from r11_faults import _results


VIEW = TableConfig("crm__secure", "crm.secure", "oracle_crm.results", "State-replace",
                   "full", "replace", "none", "pg2oracle")
MV = replace(VIEW, id="crm__saved", source="crm.saved")
QUERY = "SELECT id,label,updated_at FROM ONLY crm.results AS order_items WHERE id>0"
REPLACE = "CREATE OR REPLACE VIEW crm.secure AS "
REFRESH = "REFRESH MATERIALIZED VIEW crm.saved"
EXPECTED = [[31, "ash", "2026-01-07 00:00:00.000000"], [32, "elm", "2026-01-08 00:00:00.000000"]]
SOURCE_KIND = Issue("source", "source_kind", "source", "P0001")
SOURCE_ERRORS = {"source_kind": SOURCE_KIND, "view_select": Issue("source", "view_select", "source", "P0001")}


class Registration:
    """Сверяет сеанс владельца через API регистрации и проверяет ручной CALL."""

    def __init__(self, lab):
        self.lab = lab
        policy = project_config.read_policy(Path.cwd().parent / "etl/airflow_dags")
        rule, = (r for r in policy if (r.env, r.project, r.postgres) == ("DEV", "crm", "dwh"))
        self.rule = replace(rule, installation=lab.cluster)
        self.owner = lab.accounts["owner"][0]
        self.logins = []

    def connect(self, name):
        """Открывает проверенное подключение владельца ядра."""
        assert name == self.rule.conn_id
        self.logins.append(name)
        return self.lab.connect("owner")

    def grants(self, table):
        """Разрешение на штатную цель берём из политики данной копии."""
        r = self.rule
        grant = access_policy.authorize(
            (r,), project=r.project, env=r.env, postgres=r.postgres, conn_id=r.conn_id,
            flow_id=table.id,
            direction=table.direction, source=table.source, target=table.target,
        )
        return {table.id: grant}

    def register(self, table, reason=None, *, write=False):
        """Проверяет точную причину отказа, сеансы, запись и повторную сверку."""
        self.logins.clear()
        grants = self.grants(table)
        try:
            apply_config.apply([table], dry_run=not write, connect=self.connect, grants=grants)
        except config_db.DatabaseError as exc:
            issues = exc.failures.get(table.id)
            assert reason and issues and [i.reason for i in issues] == [reason], (table.id, reason, issues, exc)
            assert issues[0].field == "source", issues
            if reason in SOURCE_ERRORS:
                assert exc.failures == {table.id: [SOURCE_ERRORS[reason]]}, exc.failures
                if write:
                    assert isinstance(exc, config_db.RolledBack)
            if reason == "object_changed" and table.profile == "State-full":
                assert exc.failures == {table.id: [Issue("source", "object_changed", "source")]}, exc.failures
                assert isinstance(exc, config_db.RolledBack)
        else:
            assert not reason, reason
        assert self.logins == [self.rule.conn_id], self.logins
        if write and not reason:
            assert check_registered([table], connect=self.connect, grants=grants) == {table.id: []}

    def load(self, table, reason=None):
        """Запускает от реального исполнителя, при отказе требует метку причины."""
        with self.lab.cur("runner", auto=False) as cur:
            cur.execute("PREPARE etl_view_lock AS SELECT 42")
            try:
                cur.execute("CALL etl.load(%s)", (table.id,))
            except psycopg2.Error as exc:
                cur.connection.rollback()
                assert reason and exc.diag.constraint_name == "etl_" + reason, (reason, exc)
                if reason in SOURCE_ERRORS:
                    assert exc.pgcode == SOURCE_ERRORS[reason].sqlstate, exc.pgcode
            else:
                assert not reason, reason
                cur.connection.commit()
            assert one(cur, "EXECUTE etl_view_lock") == 42
            assert one(cur, "SELECT count(*) FROM pg_prepared_statements") == 1


def _snapshot(cur):
    cur.execute("""SELECT id,to_jsonb(s) FROM etl.table_state s WHERE id IN (%s,%s) ORDER BY id""",
                (VIEW.id, MV.id))
    return cur.fetchall(), one(cur, "SELECT max(run_id) FROM etl.run_log"), one(cur, "SELECT is_called FROM crm.attempt")


def _registration_versions(cur, flow_id):
    # xmin выявит и перезапись тех же значений в другом сеансе.
    return one(cur, """SELECT c.xmin::text, b.xmin::text
                       FROM etl.table_config c JOIN etl.oracle_bindings b USING (id)
                       WHERE id=%s""", (flow_id,))


def _table_profiles(table):
    yield replace(table, profile="State-full", write_mode="upsert", key_cols=("id",))
    delta = replace(table, load_mode="incremental", watermark_col="updated_at")
    yield replace(delta, profile="State-incremental", write_mode="upsert", key_cols=("id",))
    yield replace(delta, profile="Event-append", write_mode="append_only")


def _oracle_counts():
    # На отдельной XE считаем разборы и исполнения обоих mappings без текста SQL.
    counts = oracle_admin("""
        SET LINESIZE 4000
        SELECT parsing_schema_name||'|'||sum(parse_calls)||'|'||sum(executions)
        FROM v$sql WHERE parsing_schema_name IN ('CRM_READER','CRM_WRITER')
        GROUP BY parsing_schema_name ORDER BY parsing_schema_name;
    """)
    return {name: (int(parses), int(calls)) for name, parses, calls in
            (line.split("|") for line in counts.splitlines())}


def _swap_after_lookup(r, admin, table, kind):
    lookup = config_db._lookup
    original = one(admin, "SELECT %s::regclass::oid", (table.source,))

    def swap(cur, name, field):
        result = lookup(cur, name, field)
        if field == "source" and name == table.source:
            assert result[0] == original
            # Один запрос в независимом autocommit-сеансе фиксирует оба DDL
            # до передачи старого OID валидатору. Блокировку ждём ограниченно.
            admin.execute(f"""
                SET LOCAL lock_timeout = '2s';
                SET LOCAL ROLE app_owner;
                ALTER {kind} {name} RENAME TO previous_{name.split('.')[1]};
                CREATE {kind} {name} AS {QUERY};
                GRANT SELECT ON {name} TO {r.owner}
            """)
        return result

    with patch.object(config_db, "_lookup", swap):
        r.register(table, "object_changed", write=True)
    current = one(admin, "SELECT %s::regclass::oid", (table.source,))
    assert current != original, (original, current)
    print("apply after committed DDL", table.id, table.profile, original, current, "object_changed, no SQLSTATE")


def _profile_denials(r, admin):
    before = _snapshot(admin)
    no_only = QUERY.replace(" ONLY", "")
    admin.execute(f"""
        SET ROLE app_owner;
        CREATE VIEW crm.no_only AS {no_only};
        CREATE MATERIALIZED VIEW crm.saved_no_only AS {no_only};
        GRANT SELECT ON crm.no_only, crm.saved_no_only TO {r.owner};
        RESET ROLE;
    """)
    counts = _oracle_counts()
    # ProgressLab читал clients, а успешные CALL записали results.
    assert all(min(counts[name]) > 0 for name in ("CRM_READER", "CRM_WRITER")), counts
    for kind, name in (("VIEW", "no_only"), ("MATERIALIZED VIEW", "saved_no_only")):
        table = replace(VIEW, id="crm__" + name, source="crm." + name)
        r.register(table)
        for other in _table_profiles(table):
            # Получаем штатную привязку цели. Подменяем только источник для
            # прямого CALL и check с точным совпадением остальных полей.
            r.register(replace(other, source="crm.results"), write=True)
            admin.execute("UPDATE etl.table_config SET source=%s::regclass WHERE id=%s", (other.source, other.id))
            assert admin.rowcount == 1
            versions = _registration_versions(admin, other.id)
            # До завершения DDL в каталоге виден запрещённый тип. Для отказа
            # не нужны ни блокировка представления, ни разбор его определения.
            with r.lab.cur("admin", auto=False) as gate:
                gate.execute(f"ALTER {kind} {other.source} RENAME TO held")
                r.register(other, "source_kind")
                r.register(other, "source_kind", write=True)
                issues = check_registered([other], connect=r.connect, grants=r.grants(other))
                assert issues == {other.id: [SOURCE_KIND]}, issues
                r.load(other, "source_kind")
                gate.connection.rollback()
            assert _registration_versions(admin, other.id) == versions, (other.id, other.profile)
            assert not one(admin, "SELECT EXISTS (SELECT FROM etl.table_state WHERE id=%s)",
                           (other.id,)), (other.id, other.profile)
            print("preview, apply, check, CALL during DDL", other.id, other.profile, SOURCE_KIND)
        admin.execute("DELETE FROM etl.table_config WHERE id=%s", (table.id,))
        full = next(t for t in _table_profiles(table) if t.profile == "State-full")
        _swap_after_lookup(r, admin, full, kind)
    after = _oracle_counts()
    assert after == counts, (counts, after)
    assert _snapshot(admin) == before and _results() == EXPECTED
    print("profile denials, Oracle parse_calls and executions unchanged", counts)


def _permissions(r, admin):
    before = _snapshot(admin)
    assert before[2] is False and _results() == EXPECTED
    for table in (VIEW, MV):
        r.register(table)
        for other in _table_profiles(table):
            r.register(other, "source_kind")
        admin.execute(f"REVOKE SELECT ON {table.source} FROM {r.owner}")
        try:
            r.register(table, "view_select", write=True)
            r.load(table, "view_select")
        finally:
            admin.execute(f"GRANT SELECT ON {table.source} TO {r.owner}")
    # При security_invoker доступ к базе проверяет сам PostgreSQL во время чтения.
    admin.execute(f"REVOKE SELECT ON crm.results FROM {r.owner}")
    try:
        r.register(VIEW)
        r.register(MV)
        admin.execute("ALTER VIEW crm.secure SET (security_invoker=true)")
        with r.lab.cur("runner", auto=False) as cur:
            try:
                cur.execute("CALL etl.load(%s)", (VIEW.id,))
            except psycopg2.errors.InsufficientPrivilege as exc:
                assert "results" in str(exc), exc
            else:
                raise AssertionError("прочитана таблица без SELECT при security_invoker")
    finally:
        admin.execute(f"GRANT SELECT ON crm.results TO {r.owner}")
        admin.execute("ALTER VIEW crm.secure RESET (security_invoker)")
    assert _snapshot(admin) == before and _results() == EXPECTED
    print("denials before DELETE, state and target unchanged, invoker checked")


def _table_binding(r, admin):
    table = next(_table_profiles(replace(VIEW, id="crm__direct", source="crm.results")))
    r.register(table, write=True)
    admin.execute("UPDATE etl.oracle_bindings SET view_source=0 WHERE id=%s", (table.id,))
    issues = check_registered([table], connect=r.connect, grants=r.grants(table))
    assert issues == {table.id: [Issue("source", "view_binding", "source")]}, issues
    r.load(table, "view_binding")
    r.register(table, write=True)
    r.load(table)
    assert one(admin, """SELECT status FROM etl.run_log JOIN etl.table_state USING (id)
                         WHERE id=%s AND run_id=last_run_id""", (table.id,)) == "ok"
    print("stale VIEW binding on table detected, repaired and loaded", table.id)


def _source_binding(r, admin):
    # Даже в пределах разрешённых схем перенос требует сверки с YAML.
    before = _snapshot(admin)
    for table, kind in ((VIEW, "VIEW"), (MV, "MATERIALIZED VIEW")):
        versions = _registration_versions(admin, table.id)
        name = table.source.split(".")[1]
        admin.execute(f"ALTER {kind} {table.source} RENAME TO renamed")
        r.load(table, "view_binding")
        admin.execute(f"ALTER {kind} crm.renamed RENAME TO {name}")
        assert _registration_versions(admin, table.id) == versions
        admin.execute(f"ALTER {kind} {table.source} SET SCHEMA reporting")
        moved = replace(table, source="reporting." + name)
        for current in (moved, table):
            r.load(current, "view_binding")
            issues = check_registered([current], connect=r.connect, grants=r.grants(current))
            assert issues == {table.id: [Issue("source", "view_binding", "source")]}, issues
            preview, = apply_config.apply([current], dry_run=True, connect=r.connect, grants=r.grants(current))
            assert "подтверждение локального источника" in preview, preview
            assert _registration_versions(admin, table.id) == versions
            r.register(current, write=True)
            updated = _registration_versions(admin, table.id)
            assert updated[0] == versions[0] and updated[1] != versions[1]
            versions = updated
            if current == moved:
                admin.execute(f"ALTER {kind} {moved.source} SET SCHEMA crm")
        # Проверяем OID независимо от схемы и имени. Потеря подтверждения
        # источника не должна стирать регистрацию или привязку приёмника.
        admin.execute("UPDATE etl.oracle_bindings SET view_source=0 WHERE id=%s", (table.id,))
        r.load(table, "view_binding")
        r.register(table, write=True)
        restored = _registration_versions(admin, table.id)
        r.register(table, write=True)
        assert _registration_versions(admin, table.id) == restored
        assert _snapshot(admin) == before and before[2] is False and _results() == EXPECTED
        print("rename, move, wrong OID, re-confirm without changing state", table.id)


def _waiting(r, admin, table, ddl, reason, *, registration):
    # DDL уже держит AccessExclusiveLock. Новое определение ещё не видно
    # в каталогах до окончания ожидания. Наблюдаем конкретную блокировку.
    with ThreadPoolExecutor(1) as pool, r.lab.cur("admin", auto=False) as gate:
        oid = one(gate, "SELECT %s::regclass::oid", (table.source,))
        gate.execute(ddl)
        holder = gate.connection.get_backend_pid()
        operation = r.register if registration else r.load
        future = pool.submit(operation, table, reason, **({"write": True} if registration else {}))
        try:
            def blocked():
                if future.done():
                    future.result()
                    raise AssertionError("ожидание пропущено")
                admin.execute("""SELECT pid FROM pg_locks WHERE NOT granted AND relation=%s
                                 AND mode='AccessShareLock' AND %s=ANY(pg_blocking_pids(pid))""", (oid, holder))
                return admin.fetchone()
            pid, = wait_for(blocked, timeout=2.5)
            if not registration:
                assert one(admin, "SELECT step_name FROM etl.load_progress WHERE pid=%s", (pid,)) == "relation_lock"
            print("waiting", operation.__name__, ddl, "oid", oid, "blocker", holder, "pid", pid)
            gate.connection.commit()
            future.result(timeout=10)
        finally:
            gate.connection.rollback()
        current = one(admin, "SELECT %s::regclass::oid", (table.source,))
        assert (current != oid) == (reason == "object_changed"), (oid, current)


def _wait_before_read(r, admin):
    # Блокировка самого представления не мешает REVOKE на схему, пока
    # процедура ждёт вставки running. Деление на ноль выявит раннее чтение.
    before = _snapshot(admin)
    admin.execute(REPLACE + QUERY.replace("SELECT id,", "SELECT id/(id-id) AS id,"))
    try:
        r.register(VIEW)
        with ThreadPoolExecutor(1) as pool, r.lab.cur("admin", auto=False) as gate:
            gate.execute("LOCK TABLE etl.run_log IN SHARE MODE")
            holder = gate.connection.get_backend_pid()
            future = pool.submit(r.load, VIEW, "view_select")
            try:
                def waiting():
                    if future.done():
                        future.result()
                        raise AssertionError("нет ожидания записи running")
                    return one(admin, """SELECT EXISTS (SELECT FROM pg_locks
                               WHERE NOT granted AND relation='etl.run_log'::regclass
                               AND mode='RowExclusiveLock' AND %s=ANY(pg_blocking_pids(pid)))""", (holder,))
                wait_for(waiting)
                gate.execute(f"REVOKE USAGE ON SCHEMA crm FROM {r.owner}")
                gate.connection.commit()
                future.result(timeout=10)
            finally:
                gate.connection.rollback()
    finally:
        admin.execute(f"GRANT USAGE ON SCHEMA crm TO {r.owner}")
        admin.execute(REPLACE + QUERY)
    assert _snapshot(admin) == before and _results() == EXPECTED
    print("schema revoke while waiting for running, stopped before reading VIEW")


def _unknown(lab, admin):
    # Сервер завершил COMMIT, клиент не получил ответ. Второй вызов обязан
    # остановиться до открытия нового соединения, даже если первый виден в БД.
    guard = Guard()
    before = one(admin, "SELECT max(run_id) FROM etl.run_log")
    writer = lab.connect()
    proxy = Mock(wraps=writer)
    proxy.info = writer.info

    def lost_reply():
        writer.commit()
        raise psycopg2.OperationalError("тестовая потеря ответа на COMMIT")

    proxy.commit.side_effect = lost_reply
    connect = Mock(side_effect=lambda: lab.connect() if writer.closed else proxy)
    for error in (UncertainLoad, LoadStopped):
        try:
            run_load(connect, guard=guard, flow_id=VIEW.id, profile=VIEW.profile, base_direction=VIEW.direction,
                     verify_session=lambda cur: runtime.verify_runner(cur, lab.grant),
                     before_call=lambda cur: runtime.lock_runner(cur, VIEW.id))
        except LoadStopped as exc:
            assert type(exc) is error and guard.marker[1] == "COMMIT", exc
        else:
            raise AssertionError("повтор при неизвестном результате")
        assert connect.call_count == 2
    admin.execute("""SELECT status, inserted, deleted, steps IS NULL, run_id = s.last_run_id
                     FROM etl.run_log l JOIN etl.table_state s USING(id)
                     WHERE id=%s AND run_id>%s ORDER BY run_id""", (VIEW.id, before))
    assert admin.fetchall() == [("ok", 2, 2, False, True), ("unknown", None, None, True, False)]
    assert _results() == EXPECTED
    print("lost COMMIT reply, ok + unknown, repeat blocked")


def _analyst_views(r, admin):
    # Схемы и роли созданы только на копии. У роли ядра нет доступа
    # ни к исходным таблицам, ни к промежуточному представлению.
    r.rule = replace(r.rule, sources=(*r.rule.sources, "reporting"))
    table = replace(VIEW, id="crm__devices", source="reporting.v_devices")
    query = """WITH devices AS (SELECT * FROM analytics.v_devices)
               SELECT id, upper(label) AS label, updated_at FROM devices"""
    admin.execute(f"""
        CREATE ROLE analyst LOGIN;
        CREATE ROLE publisher LOGIN;
        CREATE SCHEMA inventory AUTHORIZATION app_owner;
        CREATE SCHEMA analytics AUTHORIZATION analyst;
        CREATE SCHEMA reporting AUTHORIZATION publisher;
        SET ROLE app_owner;
        CREATE TABLE inventory.devices(id int, label text, updated_at timestamp);
        INSERT INTO inventory.devices VALUES
            (41, 'ash', '2026-02-01'), (42, 'elm', '2026-02-02'), (43, 'oak', '2026-02-03');
        ALTER TABLE inventory.devices ENABLE ROW LEVEL SECURITY;
        CREATE POLICY visible ON inventory.devices FOR SELECT TO analyst USING (id < 43);
        GRANT USAGE ON SCHEMA inventory TO analyst;
        GRANT SELECT ON inventory.devices TO analyst;
        RESET ROLE;
        SET ROLE analyst;
        CREATE FUNCTION analytics.device_label(text) RETURNS text LANGUAGE sql
            AS 'SELECT trim($1)';
        CREATE VIEW analytics.v_devices AS
            SELECT id, analytics.device_label(label) AS label, updated_at FROM inventory.devices;
        GRANT USAGE ON SCHEMA analytics TO publisher;
        GRANT SELECT ON analytics.v_devices TO publisher;
        RESET ROLE;
        SET ROLE publisher;
        CREATE VIEW reporting.v_devices AS {query};
        CREATE MATERIALIZED VIEW reporting.saved_devices AS SELECT * FROM reporting.v_devices;
        GRANT USAGE ON SCHEMA reporting TO {r.owner};
        GRANT SELECT ON reporting.v_devices, reporting.saved_devices TO {r.owner};
        RESET ROLE;
    """)
    with r.lab.cur() as owner:
        assert one(owner, """SELECT NOT has_schema_privilege('inventory','USAGE')
                              AND NOT has_schema_privilege('analytics','USAGE')
                              AND has_table_privilege('reporting.v_devices','SELECT')""")
    initial = [[41, "ASH", "2026-02-01 00:00:00.000000"], [42, "ELM", "2026-02-02 00:00:00.000000"]]
    r.register(table, write=True)
    versions = _registration_versions(admin, table.id)
    for rows in (initial, initial[1:]):
        if rows != initial:
            admin.execute(f"SET ROLE publisher; CREATE OR REPLACE VIEW reporting.v_devices AS {query} WHERE id=42; RESET ROLE")
        r.load(table)
        assert _results() == rows
        assert _registration_versions(admin, table.id) == versions
        assert one(admin, """SELECT status,inserted FROM etl.run_log l JOIN etl.table_state s USING (id)
                             WHERE id=%s AND l.run_id=s.last_run_id""", (table.id,)) == ("ok", len(rows))
        print("nested VIEW, RLS, apply/check/CALL, Oracle", rows)
    admin.execute("ALTER POLICY visible ON inventory.devices USING (false)")
    r.load(table)
    assert _results() == []
    print("empty visible RLS snapshot committed")
    saved = replace(table, id="crm__saved_devices", source="reporting.saved_devices")
    r.register(saved, write=True)
    r.load(saved)
    assert _results() == initial
    print("materialized snapshot without access to underlying schemas", initial)
    remote = replace(table, id="crm__remote", source="reporting.remote")
    admin.execute(f"""
        CREATE VIEW reporting.remote WITH (security_invoker=true) AS
            SELECT id,label,updated_at FROM oracle_crm.clients;
        GRANT SELECT ON reporting.remote TO {r.owner}
    """)
    with r.lab.cur() as owner:
        owner.execute("""SELECT id,label,to_char(updated_at,'YYYY-MM-DD HH24:MI:SS.US')
                         FROM oracle_crm.clients ORDER BY id""")
        expected = [list(row) for row in owner.fetchall()]
    r.register(remote, write=True)
    r.load(remote)
    assert len(expected) == 2 and _results() == expected
    print("VIEW over FDW, Oracle", expected)


def main():
    """Проверяет допуск, параллельный DDL, REFRESH и чтение их результата."""
    lab = ProgressLab()
    r = Registration(lab)
    with lab.cur("admin") as admin:
        _table_binding(r, admin)
        _analyst_views(r, admin)
        admin.execute(f"""
            SET ROLE app_owner;
            CREATE VIEW crm.secure AS {QUERY};
            CREATE MATERIALIZED VIEW crm.saved AS {QUERY};
            GRANT SELECT ON crm.secure,crm.saved TO {r.owner};
            RESET ROLE;
        """)
        for table in (VIEW, MV):
            r.register(table, write=True)
            r.load(table)
            assert _results() == EXPECTED
            print("apply, check, direct CALL ok", table.id, "owner")
        admin.execute(f"""
            CREATE SEQUENCE crm.attempt;
            GRANT USAGE ON SEQUENCE crm.attempt TO {r.owner};
            CREATE FUNCTION crm.notice_delete() RETURNS trigger LANGUAGE plpgsql
                SET search_path=pg_catalog,pg_temp AS $$
                BEGIN PERFORM nextval('crm.attempt'); RETURN NULL; END;
            $$;
            CREATE TRIGGER before_delete BEFORE DELETE ON oracle_crm.results
            FOR EACH STATEMENT EXECUTE FUNCTION crm.notice_delete()
        """)
        # При прежних OID и маршруте запись или EXCEPT ALL могут стать
        # несовместимыми. Последовательность выявляет DELETE даже при откате.
        before = _snapshot(admin)
        assert not before[2]
        for column, changed, original in (("label", "integer", "text"), ("id", "text", "integer")):
            admin.execute(f"ALTER FOREIGN TABLE oracle_crm.results ALTER COLUMN {column} TYPE {changed}")
            for table in (VIEW, MV):
                r.load(table, "snapshot_types")
            admin.execute(f"ALTER FOREIGN TABLE oracle_crm.results ALTER COLUMN {column} TYPE {original}")
            assert _snapshot(admin) == before and _results() == EXPECTED
        print("incompatible INSERT / EXCEPT ALL rejected before DELETE")
        _profile_denials(r, admin)
        _permissions(r, admin)
        _source_binding(r, admin)
        _wait_before_read(r, admin)
        for registration in (True, False):
            _waiting(r, admin, VIEW, REPLACE + QUERY + " AND id = 32", None, registration=registration)
            assert _results() == (EXPECTED if registration else EXPECTED[1:])
            admin.execute(REPLACE + QUERY)
            if not registration:
                r.load(VIEW)
            admin.execute("ALTER SEQUENCE crm.attempt RESTART")
            before = _snapshot(admin)
            assert before[2] is False
            _waiting(r, admin, MV, REFRESH + " WITH NO DATA", "view_unpopulated", registration=registration)
            admin.execute(REFRESH)
            assert _snapshot(admin) == before and _results() == EXPECTED
        for registration in (True, False):
            _waiting(r, admin, MV, REFRESH, None, registration=registration)
        assert _results() == EXPECTED and _snapshot(admin)[2] is True
        print("verified DDL and REFRESH waits, DELETE positive control")
        admin.execute("DROP TRIGGER before_delete ON oracle_crm.results")
        for table in (VIEW, MV):
            with lab.cur(auto=False) as owner:
                one(owner, "SELECT etl.lock_local_view(%s::regclass)", (table.source,))
                locks = one(owner, """SELECT count(*) FROM pg_locks WHERE pid=pg_backend_pid()
                            AND mode='AccessShareLock' AND granted
                            AND relation IN (%s::regclass, 'crm.results'::regclass)""", (table.source,))
                assert locks == (2 if table == VIEW else 1), locks
        print("AccessShareLock retained, no lock on MV dependencies")
        _unknown(lab, admin)
        for table, kind in ((VIEW, "VIEW"), (MV, "MATERIALIZED VIEW")):
            saved = _snapshot(admin)
            for registration in (True, False):
                swap = f"""ALTER {kind} {table.source} RENAME TO original;
                           SET LOCAL ROLE app_owner;
                           CREATE {kind} {table.source} AS {QUERY};
                           GRANT SELECT ON {table.source} TO {r.owner}"""
                _waiting(r, admin, table, swap, "object_changed", registration=registration)
                admin.execute(f"""DROP {kind} {table.source};
                                  ALTER {kind} crm.original RENAME TO {table.source.split('.')[1]}""")
            assert _snapshot(admin) == saved and _results() == EXPECTED
        print("other OID refused during apply and CALL")
        admin.execute(f"""CREATE SCHEMA fdw05;
                          ALTER EXTENSION oracle_fdw SET SCHEMA fdw05;
                          GRANT USAGE ON SCHEMA fdw05 TO {r.owner}""")
        for table in (VIEW, MV):
            r.register(table, write=True)
            r.load(table)
            assert _results() == EXPECTED
        print("apply, check and CALL with oracle_fdw outside public")


if __name__ == "__main__":
    main()
