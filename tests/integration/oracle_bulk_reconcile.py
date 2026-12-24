"""Проверка потери подтверждения COMMIT для массового снимка.

Запуск внутри тестового Airflow через oracle_bulk_delete.py --reconcile.
"""

from contextlib import contextmanager, closing
import json
from uuid import uuid4

from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2 import OperationalError

from ora_pg_etl.core.etl_load import LoadStopped, UncertainLoad, run_load
from ora_pg_etl.core.etl_reconcile import Guard
from ora_pg_etl.core.reconcile import ReconcileError, reconcile_release, reconcile_status
from ora_pg_etl.core.scripts.access_policy import verify_owner


FLOW = "bulk05__bag"
ENV = "DEV"


class CommitReplyLost:
    """Фиксирует реальную загрузку и имитирует потерю ответа у вызывающей стороны."""

    def __init__(self, connection):
        self.connection = connection

    def __getattr__(self, name):
        return getattr(self.connection, name)

    def commit(self):
        self.connection.commit()
        raise OperationalError("bulk05: simulated lost COMMIT reply")


def connect():
    return PostgresHook(postgres_conn_id="pg_dwh_dev").get_conn()


def verify(cursor):
    cursor.execute("SELECT session_user")
    return verify_owner(cursor, cursor.fetchone()[0])


@contextmanager
def read_session():
    with closing(connect()) as conn:
        conn.set_session(readonly=True)
        with conn.cursor() as cursor:
            verify(cursor)
            yield cursor


def source_and_state():
    with read_session() as cursor:
        cursor.execute("""
            SELECT c.source::text, c.target::text, s.last_run_id
            FROM etl.table_config c JOIN etl.table_state s USING (id)
            WHERE c.id=%s AND c.oracle_bulk_delete
        """, (FLOW,))
        return cursor.fetchone()


def main():
    guard = Guard(ENV, FLOW, "test_reply_lost", 1)
    assert not guard.pending()
    source, target, previous = source_and_state()
    assert source.endswith(".bulk05_view") and target.endswith(".bulk05_bag")
    launched = 0

    def before_call(cursor):
        nonlocal launched
        launched += 1
        cursor.execute("SELECT oracle_bulk_delete FROM etl.table_config WHERE id=%s", (FLOW,))
        assert cursor.fetchone() == (True,)

    def first_connect():
        conn = connect()
        return conn if launched else CommitReplyLost(conn)

    def attempt(factory, marker):
        run_load(factory, guard=marker, flow_id=FLOW, profile="State-replace",
                 base_direction="pg2oracle", verify_session=verify, before_call=before_call)

    try:
        try:
            attempt(first_connect, guard)
        except UncertainLoad as exc:
            assert exc.phase == "COMMIT"
        else:
            raise AssertionError("Потеря подтверждения COMMIT не зафиксирована")
        diagnostic = reconcile_status(ENV, FLOW, read_session=read_session)
        assert diagnostic["status"] == "pending" and diagnostic["attempt_id"] == guard.attempt_id
        assert diagnostic["unknown_recorded"] and diagnostic["state"]["last_run_id"] != previous
        unknown, = [r for r in diagnostic["journal"] if r["status"] == "unknown" and r["same_start"]]
        for field in ("deleted", "inserted", "updated", "new_versions"):
            assert unknown[field] is None
        print("UNCONFIRMED", json.dumps(diagnostic, ensure_ascii=False), flush=True)
        try:
            attempt(connect, Guard(ENV, FLOW, "test_blocked", 1))
        except LoadStopped as exc:
            assert "требуется сверка предыдущей попытки" in str(exc)
        else:
            raise AssertionError("Загрузка до сверки не заблокирована")
        assert launched == 1
        try:
            reconcile_release(ENV, FLOW, attempt_id=uuid4().hex, confirmed=True)
        except ReconcileError as exc:
            assert exc.code == "attempt_mismatch"
        else:
            raise AssertionError("Чужая попытка сняла признак сверки")

        # Читаем Oracle в новом сеансе после соединения с потерянным ответом,
        # сравниваем полный снимок, состояние и связанную успешную запись.
        with read_session() as cursor:
            cursor.execute("""
                SELECT (SELECT jsonb_agg(jsonb_build_array(id,label) ORDER BY id,label)
                        FROM """ + source + """),
                       (SELECT jsonb_agg(jsonb_build_array(id,label) ORDER BY id,label)
                        FROM """ + target + """),
                       (SELECT jsonb_build_array(status,deleted,inserted,updated,new_versions)
                        FROM etl.run_log WHERE run_id=%s AND id=%s)
            """, (diagnostic["state"]["last_run_id"], FLOW))
            local, remote, committed = cursor.fetchone()
        assert local == remote == [[9, "after lost reply"]], (local, remote)
        assert committed == ["ok", 1, 1, 0, 0], committed
        assert reconcile_release(ENV, FLOW, attempt_id=guard.attempt_id, confirmed=True)["status"] == "released"
        attempt(connect, Guard(ENV, FLOW, "test_verified_retry", 1))
        _, _, final = source_and_state()
        assert launched == 2 and final != diagnostic["state"]["last_run_id"] and not guard.pending()
        with read_session() as cursor:
            cursor.execute("SELECT status,deleted,inserted,updated,new_versions FROM etl.run_log WHERE run_id=%s", (final,))
            assert cursor.fetchone() == ("ok", 1, 1, 0, 0)
        print("RECONCILED", json.dumps(dict(oracle=remote, committed=committed, retry_run=final)), flush=True)
    finally:
        if guard.pending():
            guard.release()


if __name__ == "__main__":
    main()
