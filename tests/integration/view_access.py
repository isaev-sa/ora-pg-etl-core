"""Прямые вызовы и регистрация на одноразовой паре PostgreSQL и XE без scheduler.

Запуск из docker/ в split и single на отдельных свежих копиях. Перезаписывает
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
SOURCE_ERRORS = {"source_kind": SOURCE_KIND, "view_owner": Issue("source", "view_owner", "source", "P0001")}


class Registration:
    """Сверяет оба штатных сеанса через API регистрации и проверяет ручной CALL."""

    def __init__(self, lab):
        self.lab = lab
        policy = project_config.read_policy(Path.cwd().parent / "etl/airflow_dags")
        rule, = (r for r in policy if (r.env, r.project, r.postgres) == ("DEV", "crm", "dwh"))
        self.rule = replace(rule, installation=lab.cluster)
        self.owner = "etl_owner" if lab.mode == "split" else "airflow_fdw"
        self.logins = []

    def connect(self, name):
        """Возвращает исходный логин, переход в роль владельца делает валидатор."""
        self.logins.append(name)
        conn = self.lab.connect("runner" if name == self.rule.conn_id else "owner")
        with conn.cursor() as cur:
            cur.execute("RESET ROLE")
        conn.commit()
        return conn

    def grants(self, table):
        """Разрешение на штатную цель берём из политики данной копии."""
        r = self.rule
        grant = access_policy.authorize(
            (r,), project=r.project, env=r.env, postgres=r.postgres, conn_id=r.conn_id,
            admin_conn_id=r.admin_conn_id, role_mode=r.role_mode, flow_id=table.id,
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
        expected = [self.rule.conn_id]
        if self.lab.mode == "split":
            expected.append(self.rule.admin_conn_id)
        assert self.logins == expected, self.logins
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
        r.register(table, "view_expression")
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


def _trust(r, admin):
    before = _snapshot(admin)
    assert before[2] is False and _results() == EXPECTED
    for table in (VIEW, MV):
        r.register(table)
        for other in _table_profiles(table):
            r.register(other, "source_kind")
        for key in ("crm__eu__x", "crm___x"):
            r.register(replace(table, id=key), "view_project")
    checks = [
        ("view_owner", "ALTER VIEW crm.secure OWNER TO postgres",
         "ALTER VIEW crm.secure OWNER TO app_owner", VIEW),
        ("view_owner", "ALTER MATERIALIZED VIEW crm.saved OWNER TO postgres",
         "ALTER MATERIALIZED VIEW crm.saved OWNER TO app_owner", MV),
        ("view_select", f"REVOKE SELECT ON crm.secure FROM {r.owner}",
         f"GRANT SELECT ON crm.secure TO {r.owner}", VIEW),
        ("view_select", f"REVOKE SELECT ON crm.saved FROM {r.owner}",
         f"GRANT SELECT ON crm.saved TO {r.owner}", MV),
        ("view_access", "REVOKE SELECT ON crm.results FROM app_owner",
         "GRANT SELECT ON crm.results TO app_owner", VIEW, MV),
        ("source_rls", "ALTER TABLE crm.results ENABLE ROW LEVEL SECURITY",
         "ALTER TABLE crm.results DISABLE ROW LEVEL SECURITY", VIEW, MV),
        ("view_dependency", "ALTER TABLE crm.results OWNER TO postgres",
         "ALTER TABLE crm.results OWNER TO app_owner", VIEW, MV),
        ("view_dependency", REPLACE + "SELECT id,label,updated_at FROM ONLY billing.balances",
         REPLACE + QUERY, VIEW),
        ("view_dependency", REPLACE + "SELECT id,label,updated_at FROM ONLY oracle_crm.clients",
         REPLACE + QUERY, VIEW),
        ("view_dependency", REPLACE + "SELECT 0 AS id,'bad'::text AS label, NULL::timestamp AS updated_at",
         REPLACE + QUERY, VIEW),
        ("view_expression", REPLACE + QUERY + " AND random()>0", REPLACE + QUERY, VIEW),
        ("view_expression", REPLACE + QUERY.replace("order_items", '"order items"'), REPLACE + QUERY, VIEW),
        ("view_expression", REPLACE + QUERY.replace(" ONLY", ""), REPLACE + QUERY, VIEW),
        ("view_owner", "GRANT CREATE ON SCHEMA crm TO PUBLIC", "REVOKE CREATE ON SCHEMA crm FROM PUBLIC", VIEW, MV),
    ]
    if r.lab.mode == "split":
        checks.append(("view_owner", "GRANT app_owner TO r10_crm WITH INHERIT FALSE, SET TRUE",
                       "REVOKE app_owner FROM r10_crm", VIEW, MV))
    for reason, change, restore, *tables in checks:
        admin.execute(change)
        try:
            for table in tables:
                r.register(table, reason, write=True)
                r.load(table, reason)
            print("registration + CALL refused", change, reason)
        finally:
            admin.execute(restore)
    # У definer и MV право чтения таблицы принадлежит владельцу проекта.
    admin.execute(f"REVOKE SELECT ON crm.results FROM {r.owner}")
    try:
        r.register(VIEW)
        r.register(MV)
        admin.execute("ALTER VIEW crm.secure SET (security_invoker=true)")
        r.register(VIEW, "view_access")
        r.load(VIEW, "view_access")
    finally:
        admin.execute(f"GRANT SELECT ON crm.results TO {r.owner}")
    r.register(VIEW)
    admin.execute("ALTER VIEW crm.secure RESET (security_invoker)")
    assert _snapshot(admin) == before and _results() == EXPECTED
    print("denials before DELETE, state and target unchanged, invoker checked")


def _shared_role(r, admin):
    # После положительного контроля DELETE снова отслеживаем даже отменённые попытки.
    admin.execute("ALTER SEQUENCE crm.attempt RESTART")
    before = _snapshot(admin)
    assert before[2] is False and _results() == EXPECTED
    admin.execute("""
        CREATE ROLE view_group NOLOGIN;
        CREATE ROLE view_member NOLOGIN;
        GRANT app_owner TO view_group WITH INHERIT FALSE, SET FALSE;
        GRANT view_group, etl_runner TO view_member WITH INHERIT FALSE, SET FALSE
    """)
    try:
        admin.execute("""SELECT rolname, rolcanlogin FROM pg_roles WHERE NOT rolsuper
                         AND pg_has_role(oid, 'etl_runner', 'MEMBER')
                         AND pg_has_role(oid, 'app_owner', 'MEMBER')""")
        assert admin.fetchall() == [("view_member", False)]
        for table in (VIEW, MV):
            versions = _registration_versions(admin, table.id)
            r.register(table, "view_owner", write=True)
            r.load(table, "view_owner")
            assert _registration_versions(admin, table.id) == versions
            assert _snapshot(admin) == before and _results() == EXPECTED
            print("indirect NOLOGIN membership, apply and CALL refused before DELETE", table.id, "view_owner")
    finally:
        admin.execute("DROP ROLE view_member, view_group")
    for table in (VIEW, MV):
        r.register(table, write=True)
        admin.execute("ALTER SEQUENCE crm.attempt RESTART")
        assert one(admin, "SELECT is_called FROM crm.attempt") is False
        r.load(table)
        assert one(admin, """SELECT l.status, l.deleted, l.inserted FROM etl.run_log l
                             JOIN etl.table_state s USING (id)
                             WHERE id=%s AND l.run_id=s.last_run_id AND l.run_id>%s""",
                   (table.id, before[1])) == ("ok", 2, 2)
        assert one(admin, "SELECT is_called FROM crm.attempt") is True and _results() == EXPECTED
        print("apply, check and CALL restored after NOLOGIN conflict", table.id)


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
    # Блокировка самого представления не мешает GRANT на схему, пока
    # процедура ждёт вставки running. Деление на ноль выявит раннее чтение.
    before = _snapshot(admin)
    admin.execute(REPLACE + QUERY.replace("SELECT id,", "SELECT id/(id-id) AS id,"))
    try:
        r.register(VIEW)
        with ThreadPoolExecutor(1) as pool, r.lab.cur("admin", auto=False) as gate:
            gate.execute("LOCK TABLE etl.run_log IN SHARE MODE")
            holder = gate.connection.get_backend_pid()
            future = pool.submit(r.load, VIEW, "view_owner")
            try:
                def waiting():
                    if future.done():
                        future.result()
                        raise AssertionError("нет ожидания записи running")
                    return one(admin, """SELECT EXISTS (SELECT FROM pg_locks
                               WHERE NOT granted AND relation='etl.run_log'::regclass
                               AND mode='RowExclusiveLock' AND %s=ANY(pg_blocking_pids(pid)))""", (holder,))
                wait_for(waiting)
                gate.execute("GRANT CREATE ON SCHEMA crm TO PUBLIC")
                gate.connection.commit()
                future.result(timeout=10)
            finally:
                gate.connection.rollback()
    finally:
        admin.execute("REVOKE CREATE ON SCHEMA crm FROM PUBLIC")
        admin.execute(REPLACE + QUERY)
    assert _snapshot(admin) == before and _results() == EXPECTED
    print("schema grant while waiting for running, stopped before reading VIEW")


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


def main():
    """Проверяет допуск, параллельный DDL, REFRESH и чтение их результата."""
    lab = ProgressLab()
    r = Registration(lab)
    with lab.cur("admin") as admin:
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
            print("apply, check, direct CALL ok", table.id, lab.mode)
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
        _profile_denials(r, admin)
        _trust(r, admin)
        _wait_before_read(r, admin)
        before = _snapshot(admin)
        for registration in (True, False):
            _waiting(r, admin, VIEW, REPLACE + QUERY + " AND random()>0", "view_expression", registration=registration)
            admin.execute(REPLACE + QUERY)
            _waiting(r, admin, MV, REFRESH + " WITH NO DATA", "view_unpopulated", registration=registration)
            admin.execute(REFRESH)
            assert _snapshot(admin) == before and _results() == EXPECTED
        for registration in (True, False):
            _waiting(r, admin, MV, REFRESH, None, registration=registration)
        assert _results() == EXPECTED and _snapshot(admin)[2] is True
        print("verified DDL and REFRESH waits, DELETE positive control")
        if lab.mode == "split":
            _shared_role(r, admin)
        admin.execute("DROP TRIGGER before_delete ON oracle_crm.results")
        for table in (VIEW, MV):
            with lab.cur(auto=False) as owner:
                one(owner, "SELECT etl.lock_local_view(%s::regclass)", (table.source,))
                locks = one(owner, """SELECT count(*) FROM pg_locks WHERE pid=pg_backend_pid()
                            AND mode='AccessShareLock' AND granted
                            AND relation IN (%s::regclass, 'crm.results'::regclass)""", (table.source,))
                assert locks == 2
        print("source and base AccessShareLock retained in both cases")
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
