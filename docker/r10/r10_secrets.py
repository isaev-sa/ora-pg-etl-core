"""Тестовые Connections Р10. Пароли остаются внутри backend Airflow."""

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
    """Предоставляет только тестовые пары текущей среды."""

    def get_conn_value(self, conn_id: str) -> str | None:
        """Возвращает JSON по точному ID или None вне стенда. Требует тестовое окружение."""
        env = os.environ["R10_ENV"]
        if env not in ("dev", "stage", "prod"):
            raise ValueError("Неизвестная среда стенда")
        for alias, route in _ROUTES.items():
            runner = f"pg_{alias}_{env}"
            admin = conn_id == runner + "_admin"
            if not admin and conn_id != runner:
                continue
            # Отрицательная проба в отдельном процессе. Меняются только
            # выбранные БД и логин того же класса прав, ID остаётся прежним.
            if conn_id == os.environ.get("R10_SWAP"):
                route = _ROUTES["crm" if alias == "analytics" else "analytics"]
            database, runner_role, admin_role = route
            return json.dumps({
                "conn_type": "postgres",
                "host": "postgres",
                "schema": database,
                "login": admin_role if admin else runner_role,
                "password": os.environ["ADMIN_PASS" if admin else "RUN_PASS"],
            })
        return None
