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
            DELETE FROM etl.oracle_server_identity;
            CREATE TABLE crm.stage_orders (id int, label text, updated_at timestamp);
            GRANT SELECT, INSERT, DELETE ON crm.stage_orders TO airflow_fdw;
            SET ROLE airflow_fdw;
            CREATE FOREIGN TABLE oracle_crm.stage_orders (id int, label text, updated_at timestamp)
                SERVER crm_read OPTIONS (schema 'R10_CRM', table 'ORDERS');
            CREATE VIEW filter_crm.stage_orders AS SELECT * FROM oracle_crm.stage_orders WHERE id > 0;
            RESET ROLE;
            CREATE ROLE demo_filter_reader;
            GRANT USAGE ON SCHEMA oracle_crm TO demo_filter_reader;
            GRANT SELECT ON oracle_crm.stage_orders TO demo_filter_reader;
            GRANT USAGE ON FOREIGN SERVER crm_read TO demo_filter_reader;
            -- Тестовые реквизиты Oracle только для одноразовой БД.
            CREATE USER MAPPING FOR demo_filter_reader SERVER crm_read
                OPTIONS (user 'CRM_READER', password 'TestCrmRead');
            ALTER VIEW filter_crm.stage_orders OWNER TO demo_filter_reader;
            GRANT SELECT ON filter_crm.stage_orders TO airflow_fdw;
        """)
        original = registration.rule
        # Метки старой политики сохраняются как метаданные, Oracle их не проверяет.
        registration.rule = replace(original, destinations=tuple((srv, "logical_demo", "DEMO_LABEL")
                                    for srv, _, _ in original.destinations))
        with lab.cur(auto=False) as owner:
            owner.execute("SELECT etl.flow_route('oracle_crm.stage_orders'::regclass, 'crm.stage_orders'::regclass, 'oracle2pg')")
            assert owner.fetchone()[0]["server"] == "crm_read"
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
                maintenance.execute("ALTER SERVER crm_read OPTIONS (SET dbserver %s)", (service,))
                maintenance.connection.commit()

        for source in (table.source, "filter_crm.stage_orders"):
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
        assert route["system"] == "logical_demo"
        address("//unreachable.invalid:1521/OTHER")
        try:
            registration.load(flow, "fdw_route")
        finally:
            address("//oracle:1521/XEPDB1")
        for change, reason in (
            ("DROP USER MAPPING FOR demo_filter_reader SERVER crm_read", "etl_fdw_mapping"),
            ("UPDATE etl.oracle_policy SET read_servers = ARRAY['billing_read']", "etl_fdw_server"),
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
        count = one(admin, "SELECT count(*) FROM crm.stage_orders")
        assert count > 0
        original = registration.rule
        for changes in (dict(server="billing_read"), dict(schema="R10_BILLING")):
            registration.rule = replace(original, read_schemas=(replace(original.read_schemas[0], **changes),))
            denied = check_db.check_registered([flow], connect=registration.connect, grants=registration.grants(flow))
            assert any(issue.reason == "catalog_binding" for issue in denied[flow.id]), denied
        registration.rule = original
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
