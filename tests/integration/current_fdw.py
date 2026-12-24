"""Регистрация по локальным именам на отдельной копии Oracle XE."""
from dataclasses import replace

import psycopg2

from load_progress import ProgressLab, one
from ora_pg_etl.core.scripts.check_db import check_registered
from ora_pg_etl.core.scripts.config import TableConfig
from view_access import Registration


def main():
    """Проверяет смену обоих серверов, чтение через VIEW и сохранность прежней цели."""
    lab = ProgressLab()
    registration = Registration(lab)
    registration.rule = replace(registration.rule, current_fdw=True, reads=(), read_schemas=(),
                                writes=(), destinations=())
    read = TableConfig("crm__current_read", "filter_crm.live", "crm.live",
                       "State-replace", "full", "replace", "none", "oracle2pg")
    write = replace(read, id="crm__current_write", direction="pg2oracle",
                    source="crm.live", target="oracle_crm.outgoing")
    with lab.cur("admin") as cur:
        cur.execute("""
            DELETE FROM etl.oracle_server_identity;
            CREATE TABLE crm.live (id int, label text, updated_at timestamp);
            GRANT SELECT, INSERT, DELETE ON crm.live TO airflow_fdw;
            SET ROLE airflow_fdw;
            CREATE FOREIGN TABLE oracle_crm.live (id int, label text, updated_at timestamp)
                SERVER crm_read OPTIONS (schema 'R10_CRM', table 'CLIENTS');
            CREATE VIEW filter_crm.live AS SELECT * FROM oracle_crm.live;
            CREATE FOREIGN TABLE oracle_crm.outgoing (id int OPTIONS (key 'true'), label text, updated_at timestamp)
                SERVER crm_write OPTIONS (schema 'R10_CRM', table 'RESULTS');
        """)
        for table in (read, write):
            registration.register(table, write=True)
            registration.load(table)

        previous = one(cur, "SELECT array_agg(id ORDER BY id) FROM oracle_crm.results")
        cur.execute("""
            DROP VIEW filter_crm.live;
            DROP FOREIGN TABLE oracle_crm.live;
            CREATE FOREIGN TABLE oracle_crm.live (id int, label text, updated_at timestamp)
                SERVER billing_read OPTIONS (schema 'R10_BILLING', table 'CLIENTS');
            CREATE VIEW filter_crm.live AS SELECT * FROM oracle_crm.live;
            DROP FOREIGN TABLE oracle_crm.outgoing;
            CREATE FOREIGN TABLE oracle_crm.outgoing (id int OPTIONS (key 'true'), label text, updated_at timestamp)
                SERVER billing_write OPTIONS (schema 'R10_BILLING', table 'BALANCES');
        """)
        for table in (read, write):
            registration.load(table)
            assert check_registered([table], connect=registration.connect,
                                    grants=registration.grants(table)) == {table.id: []}

        expected = one(cur, "SELECT array_agg(id ORDER BY id) FROM oracle_billing.clients")
        assert expected and expected != previous
        assert expected == one(cur, "SELECT array_agg(id ORDER BY id) FROM oracle_billing.balances")
        assert previous == one(cur, "SELECT array_agg(id ORDER BY id) FROM oracle_crm.results")
        cur.execute("ALTER FOREIGN TABLE oracle_crm.outgoing ALTER COLUMN id OPTIONS (DROP key)")
        registration.load(write, "oracle_key")
        cur.execute("ALTER FOREIGN TABLE oracle_crm.outgoing ALTER COLUMN id OPTIONS (ADD key 'true')")
        cur.execute("RESET ROLE")
        # Иная запись того же рабочего адреса проверяет именно смену dbserver.
        cur.execute("ALTER SERVER billing_write OPTIONS (SET dbserver 'oracle:1521/XEPDB1')")
        registration.load(write)
        cur.execute("ALTER SERVER billing_write OPTIONS (SET dbserver '//oracle:1521/XEPDB1')")
        for change, reason in (
            ("DROP USER MAPPING FOR airflow_fdw SERVER billing_write", "etl_fdw_mapping"),
            ("UPDATE etl.oracle_policy SET write_servers = ARRAY['crm_write']", "etl_fdw_server"),
        ):
            with lab.cur("admin", auto=False) as check:
                check.execute(change)
                check.execute("SET LOCAL ROLE airflow_fdw")
                try:
                    check.execute("CALL etl.load(%s)", (write.id,))
                except psycopg2.Error as exc:
                    assert exc.diag.constraint_name == reason, (reason, exc)
                else:
                    raise AssertionError(reason)
                finally:
                    check.connection.rollback()

        alias = replace(write, id="crm__current_alias", target="oracle_billing.balances")
        # Другое локальное имя и тот же приёмник Oracle после смены сервера.
        registration.rule = replace(registration.rule, targets=(*registration.rule.targets, "oracle_billing"))
        conflicts = check_registered([alias], connect=registration.connect, grants=registration.grants(alias))
        assert any(issue.reason == "target_alias" for issue in conflicts[alias.id]), conflicts

        # Обычная локальная цель остаётся в рамках разрешённых схем и при retention.
        with lab.cur("admin", auto=False) as check:
            check.execute("""
                UPDATE etl.table_config SET profile='State-full', write_mode='upsert',
                    key_cols=ARRAY['id'], retention_col='updated_at', retention_interval='1 month'
                WHERE id='crm__current_read';
                ALTER TABLE crm.live SET SCHEMA public;
                SET LOCAL ROLE airflow_fdw;
            """)
            try:
                check.execute("CALL etl.retention(%s)", (read.id,))
            except psycopg2.Error as exc:
                assert "Изменилось локальное имя приёмника" in str(exc), exc
            else:
                raise AssertionError("Очистка перемещённого приёмника")
            finally:
                check.connection.rollback()
    print("XE: смена FDW без повторной регистрации, данные обоих приёмников и ключ проверены")


if __name__ == "__main__":
    main()
