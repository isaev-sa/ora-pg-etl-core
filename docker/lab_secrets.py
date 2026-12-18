"""Тестовые Connections для физических БД стенда DEV. Пароли остаются внутри backend Airflow."""

import json
import os
from pathlib import Path

from airflow.secrets.base_secrets import BaseSecretsBackend


# Второй алиас dwh и специальные символы проверяют отсутствие разбора URI.
_ROUTES = {
    "crm": ("dwh", "r10_crm", "r10_crm_admin"),
    "billing": ("dwh", "r10_billing", "r10_billing_admin"),
    "analytics": ("analytics", "r10_analytics", "r10_analytics_admin"),
    "odd": ("dwh", "R10 odd@:#?", "R10 odd@:#? admin"),
}


def _single():
    mode = os.environ.get("R12_MODE")
    # На копии обновления подключения переключает оператор при остановленной
    # записи. Поставляемая политика и YAML не управляют выдачей реквизитов.
    selector = Path("/opt/airflow/r12-mode")
    if mode == "upgrade" and selector.is_file():
        mode = selector.read_text(encoding="utf-8").strip()
        if mode not in ("single", "split"):
            raise ValueError("Проверьте режим тестовой dwh")
    return mode == "single"


def _connection(database, login, password_key):
    return json.dumps({
        "conn_type": "postgres",
        "host": "postgres",
        "schema": database,
        "login": login,
        "password": os.environ[password_key],
    })


class LabBackend(BaseSecretsBackend):
    """Предоставляет только тестовые Connections DEV. На стенде нет БД STAGE и PROD."""

    def get_variable(self, key: str) -> None:
        """Передаёт поиск переменных следующему backend, включая metastore Airflow."""
        return None

    def get_conn_value(self, conn_id: str) -> str | None:
        """Возвращает JSON по точному ID или None для неизвестного подключения."""
        single = _single()
        if single and conn_id == "pg_dwh_dev":
            return _connection("dwh", "airflow_fdw", "SINGLE_PASS")
        for alias, route in _ROUTES.items():
            runner = f"pg_{alias}_dev"
            admin = conn_id == runner + "_admin"
            if not admin and conn_id != runner:
                continue
            database, runner_role, admin_role = route
            if single and database == "dwh":
                return None
            return _connection(database, admin_role if admin else runner_role,
                               "ADMIN_PASS" if admin else "RUN_PASS")
        return None
