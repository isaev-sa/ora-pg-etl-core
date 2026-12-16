"""Тестовые Connections для физических БД стенда DEV. Пароли остаются внутри backend Airflow."""

import json
import os

from airflow.secrets.base_secrets import BaseSecretsBackend


# Второй алиас dwh и специальные символы проверяют отсутствие разбора URI.
_ROUTES = {
    "crm": ("dwh", "r10_crm", "r10_crm_admin"),
    "billing": ("dwh", "r10_billing", "r10_billing_admin"),
    "analytics": ("analytics", "r10_analytics", "r10_analytics_admin"),
    "odd": ("dwh", "R10 odd@:#?", "R10 odd@:#? admin"),
}


class LabBackend(BaseSecretsBackend):
    """Предоставляет только тестовые пары DEV. На стенде нет БД STAGE и PROD."""

    def get_variable(self, key: str) -> None:
        """Передаёт поиск переменных следующему backend, включая metastore Airflow."""
        return None

    def get_conn_value(self, conn_id: str) -> str | None:
        """Возвращает JSON по точному ID или None для неизвестного подключения."""
        for alias, route in _ROUTES.items():
            runner = f"pg_{alias}_dev"
            admin = conn_id == runner + "_admin"
            if not admin and conn_id != runner:
                continue
            database, runner_role, admin_role = route
            return json.dumps({
                "conn_type": "postgres",
                "host": "postgres",
                "schema": database,
                "login": admin_role if admin else runner_role,
                "password": os.environ["ADMIN_PASS" if admin else "RUN_PASS"],
            })
        return None
