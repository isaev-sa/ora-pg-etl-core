"""Вызов порционной очистки без транзакции и журнала загрузки на стороне Airflow."""

from contextlib import closing
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from etl.scripts.config import Integration


def execute_retention(*, flow_id: str, postgres_conn_id: str) -> None:
    """Передаёт ошибку CALL в Airflow. Ранее зафиксированные порции сохраняются."""
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    hook = PostgresHook(postgres_conn_id=postgres_conn_id)
    # Контекст самого соединения psycopg2 открыл бы транзакцию даже в autocommit.
    with closing(hook.get_conn()) as conn:
        conn.set_session(isolation_level="READ COMMITTED", autocommit=True)
        with closing(conn.cursor()) as cursor:
            cursor.execute("CALL etl.retention(%s)", (flow_id,))


def retention_task(flow: "Integration"):
    """Создаёт задачу текущего DAG. Повтор после частичной очистки решает оператор."""
    from airflow.operators.python import PythonOperator

    return PythonOperator(
        task_id="clean_" + flow.table.id,
        python_callable=execute_retention,
        op_kwargs={"flow_id": flow.table.id, "postgres_conn_id": flow.planning.postgres_conn_id},
        retries=0,
        do_xcom_push=False,
    )
