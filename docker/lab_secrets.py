"""Подключение к тестовой БД ETL для всех процессов Airflow, включая compose exec."""

import json
import os

from airflow.secrets.base_secrets import BaseSecretsBackend


class LabBackend(BaseSecretsBackend):
    """Читает только Connection lab. Остальные подключения разрешает сам Airflow."""

    def get_conn_value(self, conn_id: str) -> str | None:
        """Возвращает JSON для Connection.from_json. Без реквизитов стенда даёт KeyError."""
        if conn_id != "lab":
            return None
        return json.dumps({
            "conn_type": "postgres",
            "host": "postgres",
            "schema": "lab",
            "login": os.environ["ETL_RUNNER"],
            "password": os.environ["RUNNER_PASS"],
        })
