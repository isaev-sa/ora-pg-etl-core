"""Тестовые Connections для физических БД стенда DEV. Пароли остаются внутри backend Airflow."""

import json
import os

from airflow.secrets.base_secrets import BaseSecretsBackend


class LabBackend(BaseSecretsBackend):
    """Предоставляет только тестовые Connections DEV. На стенде нет БД STAGE и PROD."""

    def get_variable(self, key: str) -> None:
        """Передаёт поиск переменных следующему backend, включая metastore Airflow."""
        return None

    def get_conn_value(self, conn_id: str) -> str | None:
        """Возвращает JSON по точному ID или None для неизвестного подключения."""
        database = {"pg_dwh_dev": "dwh", "pg_analytics_dev": "analytics"}.get(conn_id)
        if database is None:
            return None
        return json.dumps({
            "conn_type": "postgres",
            "host": "postgres",
            "schema": database,
            "login": "airflow_fdw",
            "password": os.environ["SINGLE_PASS"],
        })
