"""Вызов порционной очистки без транзакции и журнала загрузки на стороне Airflow."""

from contextlib import closing


def execute_retention(*, flow_id: str, postgres_conn_id: str, check_session) -> None:
    """Выполняет один CALL. Ранее зафиксированные порции сохраняются при ошибке.

    check_session(cursor) может запретить CALL исключением в том же сеансе.
    Ошибки проверки и очистки передаются вызывающей задаче.
    """
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    hook = PostgresHook(postgres_conn_id=postgres_conn_id)
    # Контекст самого соединения psycopg2 открыл бы транзакцию даже в autocommit.
    with closing(hook.get_conn()) as conn:
        conn.set_session(isolation_level="READ COMMITTED", autocommit=True)
        with closing(conn.cursor()) as cursor:
            check_session(cursor)
            cursor.execute("CALL etl.retention(%s)", (flow_id,))
