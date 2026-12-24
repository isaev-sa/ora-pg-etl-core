#!/usr/bin/env bash
# Р11.03. Установка в одноразовый PostgreSQL без сети и без подключения к Oracle.
set -euo pipefail
cd "$(dirname "$0")/../.."
docker run --rm -i --pull=never --network none --user postgres \
    --mount "type=bind,source=$PWD/etl/sql,target=/etl,readonly" \
    --entrypoint bash ora-pg-etl-postgres:17.5 -s <<'CONTAINER'
set -euo pipefail
export PGDATA=/tmp/r11_install PGHOST=/tmp PGOPTIONS='-c client_min_messages=warning'
initdb -A trust -E UTF8 -D "$PGDATA" >/dev/null
pg_ctl -D "$PGDATA" -o "-k /tmp -c listen_addresses=''" -l /tmp/postgres.log -w start
trap 'echo "Р11.03: отказ на строке $LINENO внутри контейнера" >&2' ERR
trap 'pg_ctl -D "$PGDATA" -m fast -w stop' EXIT

query() {
    psql -XqAt -v ON_ERROR_STOP=1 -d postgres "$@"
}

install_etl() {
    query -U airflow_fdw -1 "$@" -f /etl/01_schema.sql -f /etl/02_load_oracle2pg.sql \
        -f /etl/03_load_pg2oracle.sql -f /etl/04_retention.sql
}

expect_rejection() {
    local expected=$1 output
    shift
    if output=$("$@" 2>&1) || [[ "$output" != *"$expected"* ]]; then
        printf 'Ожидался отказ с текстом «%s», получено «%s»\n' "$expected" "$output" >&2
        exit 1
    fi
}

snapshot() {
    query -c 'SELECT xmin, * FROM etl.oracle_policy;'
    snapshot_flows
}

snapshot_flows() {
    query <<'SQL'
SELECT xmin, id, target, server_name, remote_schema, remote_table FROM etl.oracle_bindings;
SELECT xmin, * FROM etl.table_config;
TABLE etl.table_state;
TABLE etl.row_state;
-- У старого тома ещё нет steps. NULL от миграции эквивалентен отсутствию колонки.
SELECT xmin, CASE WHEN to_jsonb(l)->'steps' = 'null'::jsonb THEN to_jsonb(l) - 'steps' ELSE to_jsonb(l) END
FROM etl.run_log l ORDER BY run_id;
SELECT last_value, is_called FROM etl.run_log_run_id_seq;
SQL
}

[[ $(query -c 'SHOW server_version_num') == 170005 ]]
query <<'SQL'
CREATE ROLE airflow_fdw LOGIN;
GRANT CREATE, TEMPORARY ON DATABASE postgres TO airflow_fdw;
CREATE EXTENSION oracle_fdw;
CREATE SERVER crm_read FOREIGN DATA WRAPPER oracle_fdw OPTIONS (dbserver 'test');
CREATE SERVER crm_write FOREIGN DATA WRAPPER oracle_fdw OPTIONS (dbserver 'test');
-- Пароли тестовые. Сеансы Oracle этой проверке не нужны.
CREATE USER MAPPING FOR airflow_fdw SERVER crm_read OPTIONS (user 'reader', password 'test_reader');
CREATE USER MAPPING FOR airflow_fdw SERVER crm_write OPTIONS (user 'writer', password 'test_writer');
GRANT USAGE ON FOREIGN SERVER crm_read, crm_write TO airflow_fdw;
CREATE SCHEMA filter_crm AUTHORIZATION airflow_fdw;
SQL
read_list='read_servers=["crm_read"]'
write_list='write_servers=["crm_write"]'
filter_list='filter_schemas=["filter_crm"]'
single=(-v "$read_list" -v "$write_list" -v "$filter_list")
old='rs, ws и filt запрещены'
missing='read_servers, write_servers и filter_schemas вместе'
expect_rejection "$old" install_etl -v rs=crm_read -v ws=crm_write -v filt=filter_crm
[[ $(query -c "SELECT to_regnamespace('etl') IS NULL") == t ]]
policy='SELECT project_mode,read_servers,write_servers,filter_schemas FROM etl.oracle_policy'
shared=(-v 'read_servers=["crm_write"]' -v "$write_list" -v "$filter_list")
install_etl "${shared[@]}"
[[ $(query -c "$policy") == 't|{crm_write}|{crm_write}|{filter_crm}' ]]
install_etl "${single[@]}"
[[ $(query -c "$policy") == 't|{crm_read}|{crm_write}|{filter_crm}' ]]
query -U airflow_fdw -c "SELECT etl.confirm_oracle_server(srv, 'lab', 'PDB', 'test')
    FROM unnest(ARRAY['crm_read','crm_write']) srv"
before=$(snapshot)
for obsolete_role in etl_owner etl_runner single_user_mode allow_role_change; do
    expect_rejection "allow_role_change запрещены" install_etl "${single[@]}" -v "$obsolete_role=false"
done
for obsolete in rs ws filt; do
    expect_rejection "$old" install_etl "${single[@]}" -v "$obsolete=old_value"
done
expect_rejection "$missing" install_etl
expect_rejection "$missing" install_etl -v "$write_list" -v "$filter_list"
expect_rejection "$missing" install_etl -v "$read_list" -v "$filter_list"
expect_rejection "$missing" install_etl -v "$read_list" -v "$write_list"
expect_rejection 'JSON-массив' install_etl "${single[@]}" -v 'read_servers=[null]'
expect_rejection 'повторное' install_etl "${single[@]}" -v 'read_servers=["a","a"]'
expect_rejection 'повторное' install_etl "${shared[@]}" -v 'write_servers=["crm_write","crm_write"]'
[[ $(snapshot) == "$before" ]]

# Сохранившийся старый признак не должен разрешать ни неподтверждённую
# загрузку, ни обращение к чужой системе через dblink.
query <<'SQL'
CREATE SCHEMA crm AUTHORIZATION airflow_fdw;
SET ROLE airflow_fdw;
CREATE FOREIGN TABLE crm.src (id int) SERVER crm_read OPTIONS (schema 'CRM', table 'SRC');
CREATE FOREIGN TABLE crm.dst (id int OPTIONS (key 'true'))
    SERVER crm_write OPTIONS (schema 'CRM', table 'DST');
CREATE TABLE crm.local_rows (id int);
RESET ROLE;
GRANT EXECUTE ON FUNCTION public.oracle_close_connections() TO airflow_fdw;
SET ROLE airflow_fdw;
INSERT INTO etl.table_config (id, direction, source, target, profile, load_mode, write_mode, delete_check_mode)
VALUES ('crm__out', 'pg2oracle', 'crm.local_rows', 'crm.dst', 'State-replace', 'full', 'replace', 'none');
UPDATE etl.oracle_policy SET project_mode = false;
SQL
load="SET ROLE airflow_fdw; CALL etl.load('crm__out');"
expect_rejection 'не подтверждено' query -c "$load"
visible='SET ROLE airflow_fdw; SELECT (SELECT count(*) FROM etl.oracle_sources),
                                         (SELECT count(*) FROM etl.oracle_targets)'
[[ $(query -c "$visible") == '1|1' ]]
[[ $(query -c "BEGIN; ALTER FOREIGN TABLE crm.src OPTIONS (ADD dblink 'OTHER');
    ALTER FOREIGN TABLE crm.dst OPTIONS (ADD dblink 'OTHER'); $visible; ROLLBACK") == '0|0' ]]
query <<'SQL'
SET ROLE airflow_fdw;
SELECT etl.confirm_oracle_target('crm__out', 'crm.dst'::regclass, 'crm_write', 'CRM', 'DST');
INSERT INTO etl.table_state (id, last_run_id) VALUES ('crm__out', 1);
INSERT INTO etl.run_log (id, status) VALUES ('crm__out', 'ok');
SQL
expect_rejection 'не подтверждено' query -c "ALTER FOREIGN TABLE crm.dst OPTIONS (SET table 'OTHER'); $load"
install_etl "${single[@]}"
[[ $(query -c "$policy") == 't|{crm_read}|{crm_write}|{filter_crm}' ]]
query -c 'SET ROLE airflow_fdw; SELECT etl.validate_relations(c) FROM etl.table_config c'
before=$(snapshot)
# Останавливаем загрузку сразу после закрытия соединений, до EXPLAIN на
# foreign table. Подмена блокировки живёт только до отката тестовой транзакции.
probe_close() {
    query -c "BEGIN; $1
        CREATE OR REPLACE FUNCTION etl.lock_relation(p_relation regclass, p_target boolean)
        RETURNS void LANGUAGE plpgsql AS 'BEGIN RAISE EXCEPTION ''Дошли до блокировки''; END;';
        $load"
}
expect_rejection 'Дошли до блокировки' probe_close ''
expect_rejection 'Дошли до блокировки' probe_close 'ALTER SCHEMA public RENAME TO "FDW Test";'
expect_rejection 'permission denied for function oracle_close_connections' probe_close '
    ALTER SCHEMA public RENAME TO "FDW Test";
    REVOKE EXECUTE ON FUNCTION "FDW Test".oracle_close_connections() FROM PUBLIC, airflow_fdw;'
expect_rejection 'не найдена функция расширения oracle_fdw' probe_close '
    ALTER EXTENSION oracle_fdw DROP FUNCTION public.oracle_close_connections();'
[[ $(snapshot) == "$before" ]]
install_etl "${single[@]}"
install_etl "${single[@]}"
[[ $(snapshot) == "$before" ]]

install_etl "${shared[@]}"
both="SET ROLE airflow_fdw; SELECT EXISTS (SELECT FROM etl.oracle_sources WHERE oid='crm.dst'::regclass),
    EXISTS (SELECT FROM etl.oracle_targets WHERE oid='crm.dst'::regclass)"
[[ $(query -c "$both") == 't|t' ]]
query -c 'SET ROLE airflow_fdw; SELECT etl.validate_relations(c) FROM etl.table_config c'
expect_rejection 'не подтверждено' query -c "ALTER FOREIGN TABLE crm.dst OPTIONS (SET table 'OTHER'); $load"
[[ $(query -c "BEGIN; ALTER FOREIGN TABLE crm.dst OPTIONS (ADD readonly 'true'); $both; ROLLBACK") == 't|f' ]]
[[ $(query -c "BEGIN; DROP USER MAPPING FOR airflow_fdw SERVER crm_write; $both; ROLLBACK") == 'f|f' ]]
[[ $(query -c "BEGIN; REVOKE USAGE ON FOREIGN SERVER crm_write FROM airflow_fdw; $both; ROLLBACK") == 'f|f' ]]
before=$(snapshot)
install_etl "${shared[@]}"
[[ $(snapshot) == "$before" ]]
install_etl "${shared[@]}" -v 'read_servers=["crm_read","crm_write"]'
[[ $(query -c "$visible") == '2|1' ]]
install_etl "${single[@]}"
[[ $(query -c "$both") == 'f|t' ]]
install_etl "${shared[@]}" -v 'write_servers=[]'
[[ $(query -c "$both") == 't|f' ]]
expect_rejection 'сервер записи' query -c "$load"
query <<'SQL'
CREATE SERVER billing_read FOREIGN DATA WRAPPER oracle_fdw OPTIONS (dbserver 'test');
CREATE USER MAPPING FOR airflow_fdw SERVER billing_read OPTIONS (user 'reader', password 'test_reader');
GRANT USAGE ON FOREIGN SERVER billing_read TO airflow_fdw;
CREATE SCHEMA filter_billing AUTHORIZATION airflow_fdw;
SQL
install_etl -v 'read_servers=["crm_read","billing_read"]' -v 'write_servers=[]' \
    -v 'filter_schemas=["filter_crm","filter_billing"]'
[[ $(query -c "$policy") == 't|{crm_read,billing_read}|{}|{filter_crm,filter_billing}' ]]
[[ $(query -c "$visible") == '1|0' ]]
# Отсутствие истории даже при верном текущем владельце неоднозначно.
before=$(snapshot)
query -c 'BEGIN; DROP TABLE etl.core_version, etl.schema_migrations; COMMIT;'
expect_rejection 'Нельзя подтвердить владельца установки без версии' install_etl "${single[@]}"
[[ $(snapshot) == "$before" ]]

echo 'Р11.03 PostgreSQL 17.5: установка, отказы, привязки и повторный init проверены'
CONTAINER
