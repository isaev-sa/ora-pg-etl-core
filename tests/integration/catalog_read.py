"""Чтение пары схем и фиксация фактической таблицы на отдельном стенде XE."""
from dataclasses import replace

import psycopg2

from load_progress import ProgressLab, one
from ora_pg_etl.core.scripts import apply_config, check_db, config_db
from ora_pg_etl.core.scripts.config import TableConfig
from view_access import Registration


def main():
    """Проверяет новый источник, фильтр, отзыв разрешения и смену назначения FDW."""
    lab = ProgressLab()
    registration = Registration(lab)
    table = TableConfig("crm__read_orders", "oracle_crm.stage_orders", "crm.stage_orders",
                        "State-replace", "full", "replace", "none", "oracle2pg")
    with lab.cur("admin") as admin:
        admin.execute("""
            CREATE SERVER stage_read FOREIGN DATA WRAPPER oracle_fdw OPTIONS (dbserver '//oracle:1521/XEPDB1');
            CREATE USER MAPPING FOR airflow_fdw SERVER stage_read OPTIONS (user 'CRM_READER', password 'TestCrmRead');
            GRANT USAGE ON FOREIGN SERVER stage_read TO airflow_fdw;
            CREATE SCHEMA new_filters AUTHORIZATION airflow_fdw;
            CREATE TABLE crm.stage_orders (id int, label text, updated_at timestamp);
            GRANT SELECT, INSERT, DELETE ON crm.stage_orders TO airflow_fdw;
            SET ROLE airflow_fdw;
            CREATE FOREIGN TABLE oracle_crm.stage_orders (id int, label text, updated_at timestamp)
                SERVER stage_read OPTIONS (schema 'R10_CRM', table 'ORDERS');
            CREATE VIEW new_filters.stage_orders AS SELECT * FROM oracle_crm.stage_orders WHERE id > 0;
            RESET ROLE;
            CREATE ROLE demo_filter_reader;
            GRANT USAGE ON SCHEMA oracle_crm TO demo_filter_reader;
            GRANT SELECT ON oracle_crm.stage_orders TO demo_filter_reader;
            GRANT USAGE ON FOREIGN SERVER stage_read TO demo_filter_reader;
            -- Тестовые реквизиты Oracle только для одноразовой БД.
            CREATE USER MAPPING FOR demo_filter_reader SERVER stage_read
                OPTIONS (user 'CRM_READER', password 'TestCrmRead');
            ALTER VIEW new_filters.stage_orders OWNER TO demo_filter_reader;
            GRANT SELECT ON new_filters.stage_orders TO airflow_fdw;
        """)
        with lab.cur(auto=False) as owner:
            owner.execute("SELECT etl.flow_route('oracle_crm.stage_orders'::regclass, 'crm.stage_orders'::regclass, 'oracle2pg')")
            assert owner.fetchone()[0]["server"] == "stage_read"
            with lab.cur("admin", auto=False) as maintenance:
                try:
                    maintenance.execute("LOCK TABLE etl.oracle_server_identity IN ACCESS EXCLUSIVE MODE NOWAIT")
                except psycopg2.errors.LockNotAvailable:
                    maintenance.connection.rollback()
                else:
                    raise AssertionError("Одобренный маршрут занят чтением")
                owner.connection.rollback()
                maintenance.execute("LOCK TABLE etl.oracle_server_identity IN ACCESS EXCLUSIVE MODE NOWAIT")
        def address(service):
            with lab.cur("admin", auto=False) as maintenance:
                maintenance.execute("LOCK TABLE etl.oracle_server_identity IN ACCESS EXCLUSIVE MODE")
                maintenance.execute("ALTER SERVER stage_read OPTIONS (SET dbserver %s)", (service,))
                maintenance.connection.commit()

        for source in (table.source, "new_filters.stage_orders"):
            flow = replace(table, source=source)
            grants = registration.grants(flow)
            apply_config.apply([flow], dry_run=False, connect=registration.connect, grants=grants)
            confirmed = {}
            assert check_db.check_registered([flow], connect=registration.connect, grants=grants,
                                             confirmed=confirmed) == {flow.id: []}
            route = confirmed[flow.id]
            assert route["relation"] == ["oracle_crm", "stage_orders"] and route["table"] == "ORDERS"
            assert route == one(admin, "SELECT registered_route FROM etl.table_config WHERE id=%s", (flow.id,))
        registration.load(flow)
        assert route["mapping_role"] == one(admin, "SELECT 'demo_filter_reader'::regrole::oid")
        address("//unreachable.invalid:1521/OTHER")
        try:
            registration.load(flow, "fdw_route")
        finally:
            address("//oracle:1521/XEPDB1")
        for change, reason in (
            ("DROP USER MAPPING FOR demo_filter_reader SERVER stage_read", "etl_fdw_mapping"),
            ("REVOKE USAGE ON FOREIGN SERVER stage_read FROM demo_filter_reader", "etl_fdw_usage"),
            ("ALTER VIEW new_filters.stage_orders OWNER TO airflow_fdw", "etl_fdw_route"),
        ):
            with lab.cur("admin", auto=False) as check:
                check.execute(change)
                check.execute("SET LOCAL ROLE airflow_fdw")
                try:
                    check.execute("CALL etl.load(%s)", (flow.id,))
                except psycopg2.Error as exc:
                    assert exc.diag.constraint_name == reason, exc
                else:
                    raise AssertionError(reason)
                finally:
                    check.connection.rollback()
        # Отзыв в действующем mapping проверяем настоящим чтением через VIEW.
        before = one(admin, "SELECT to_jsonb(s) FROM etl.table_state s WHERE id=%s", (flow.id,))
        rows = one(admin, "SELECT jsonb_agg(t ORDER BY id) FROM crm.stage_orders t")
        from lab import execute
        def oracle_grant(statement):
            execute("oracle", "bash", "-ec", 'sqlplus -s -L / as sysdba', sql=
                    "whenever sqlerror exit failure rollback\nalter session set container=XEPDB1;\n"
                    + statement + ";\nexit success\n")
        oracle_grant("REVOKE SELECT ON R10_CRM.ORDERS FROM CRM_READER")
        try:
            with lab.cur(auto=False) as owner:
                try:
                    owner.execute("CALL etl.load(%s)", (flow.id,))
                except psycopg2.Error as exc:
                    assert "ORA-00942" in str(exc) or "ORA-01031" in str(exc), exc
                else:
                    raise AssertionError("Ожидался отказ Oracle")
            assert one(admin, "SELECT to_jsonb(s) FROM etl.table_state s WHERE id=%s", (flow.id,)) == before
            assert one(admin, "SELECT jsonb_agg(t ORDER BY id) FROM crm.stage_orders t") == rows
        finally:
            oracle_grant("GRANT SELECT ON R10_CRM.ORDERS TO CRM_READER")
        count = one(admin, "SELECT count(*) FROM crm.stage_orders")
        assert count > 0
        # Реконфигурация существующей foreign table сохраняет OID, меняя источник данных.
        admin.execute("ALTER FOREIGN TABLE oracle_crm.stage_orders OPTIONS (SET table 'CLIENTS')")
        try:
            with lab.cur(auto=False) as owner:
                try:
                    owner.execute("CALL etl.load(%s)", (flow.id,))
                except psycopg2.Error as exc:
                    assert exc.diag.constraint_name == "etl_fdw_route", exc
                    owner.connection.rollback()
                else:
                    raise AssertionError("Старое подтверждение осталось действительным")
            assert one(admin, "SELECT count(*) FROM crm.stage_orders") == count
            try:
                apply_config.apply([flow], dry_run=False, connect=registration.connect, grants=grants)
            except config_db.RolledBack as exc:
                assert any(issue.reason == "state_binding" for issue in exc.failures[flow.id]), exc
            else:
                raise AssertionError("Изменился маршрут потока с состоянием")
        finally:
            admin.execute("ALTER FOREIGN TABLE oracle_crm.stage_orders OPTIONS (SET table 'ORDERS')")
        print("XE: новая таблица и фильтр, отзыв по серверу и схеме, смена remote_table, сохранность состояния OK")


if __name__ == "__main__":
    main()
