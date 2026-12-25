"""Смена маршрута записи и два имени одной цели на отдельном стенде XE."""

from dataclasses import replace
import psycopg2

from load_progress import ProgressLab, one
from ora_pg_etl.core.scripts.check_db import check_registered
from ora_pg_etl.core.scripts.config import TableConfig
from view_access import Registration


def main():
    """Проверяет смену каталога и отказ при двух FDW-серверах к одной физической цели."""
    lab = ProgressLab()
    registration = Registration(lab)
    flow = TableConfig("crm__alias_probe", "crm.results", "oracle_crm.results",
                       "State-replace", "full", "replace", "none", "pg2oracle")
    registration.register(flow, write=True)
    with lab.cur("admin", auto=False) as cur:
        cur.execute("""
            CREATE SERVER alias_write FOREIGN DATA WRAPPER oracle_fdw OPTIONS (dbserver '//oracle:1521/XEPDB1');
            GRANT USAGE ON FOREIGN SERVER alias_write TO airflow_fdw;
            -- Только для тестового mapping.
            CREATE USER MAPPING FOR airflow_fdw SERVER alias_write OPTIONS (user 'CRM_WRITER', password 'TestCrmWrite');
            SET LOCAL ROLE airflow_fdw;
            CREATE FOREIGN TABLE oracle_crm.alias_results (id int OPTIONS (key 'true'), label text, updated_at timestamp)
                SERVER alias_write OPTIONS (schema 'R10_CRM', table 'RESULTS');
        """)
        cur.connection.commit()
        alias = replace(flow, id="crm__second_alias", target="oracle_crm.alias_results")
        conflicts = check_registered([alias], connect=registration.connect, grants=registration.grants(alias))
        assert any(issue.reason == "target_alias" for issue in conflicts[alias.id]), conflicts
        cur.execute("SET LOCAL ROLE airflow_fdw")
        before = one(cur, "SELECT jsonb_agg(t ORDER BY id) FROM oracle_crm.results t")
        cur.execute("ALTER FOREIGN TABLE oracle_crm.results OPTIONS (SET table 'OTHER')")
        try:
            cur.execute("CALL etl.load(%s)", (flow.id,))
        except psycopg2.Error as exc:
            assert "не подтверждено" in str(exc) or exc.diag.constraint_name == "etl_fdw_route", exc
            cur.connection.rollback()
        else:
            raise AssertionError("Ожидался отказ при смене физической цели")
        cur.execute("SET LOCAL ROLE airflow_fdw")
        assert one(cur, "SELECT jsonb_agg(t ORDER BY id) FROM oracle_crm.results t") == before
        cur.connection.rollback()
        cur.execute("""
            DELETE FROM etl.oracle_bindings WHERE id=%s;
            DELETE FROM etl.table_config WHERE id=%s;
            DROP FOREIGN TABLE oracle_crm.alias_results;
            DROP USER MAPPING FOR airflow_fdw SERVER alias_write;
            DROP SERVER alias_write;
        """, (flow.id, flow.id))
        cur.connection.commit()
        print("XE: совпадение адреса двух FDW-серверов и смена удалённой цели обнаружены")


if __name__ == "__main__":
    main()
