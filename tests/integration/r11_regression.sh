#!/usr/bin/env bash
# Изолированная серия Р11.12 на Oracle XE. Все реквизиты относятся к этому тестовому Compose.
set -euo pipefail
umask 077

root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$root/docker"
: "${COMPOSE_PROJECT_NAME:?Имя отдельного тестового проекта Compose}"
: "${PG_PORT:?Свободный порт PostgreSQL}" "${ORA_PORT:?Свободный порт Oracle}"
: "${AF_PORT:?Свободный порт Airflow}" "${LAB_SUBNET:?Свободная подсеть}"
[[ "$COMPOSE_PROJECT_NAME" =~ ^[a-z0-9][a-z0-9_-]+$ ]]
export TMPDIR="${R11_REPORT_DIR:-$root/test-results/$COMPOSE_PROJECT_NAME}"
[[ "$TMPDIR" = /* ]]
mode="${R12_MODE:-split}"
case "$mode/${R12_MATRIX:-0}" in
    single/1)
        if [[ "${R11_DISPOSABLE:-}" != "$root" || -e "$root/.git" ]]; then
            echo "Для single выберите одноразовую копию через R11_DISPOSABLE" >&2
            exit 2
        fi
        export COMPOSE_FILE="docker-compose.yml:r12.yml:$TMPDIR/wal.yml"
        ;;
    split/0)
        export COMPOSE_FILE="docker-compose.yml:$TMPDIR/wal.yml"
        ;;
    *)
        echo "Ожидается split без R12_MATRIX или R12_MODE=single с R12_MATRIX=1" >&2
        exit 2
        ;;
esac
set -a
. ./xe.env.example
set +a
export PGHOST=127.0.0.1 PGPORT="$PG_PORT" PGDATABASE=dwh PGUSER=postgres PGPASSWORD=TestR10Pg
export PYTHONDONTWRITEBYTECODE=1
# До создания ресурсов проверяем тот же Python, который будет сверять WAL и временные метки.
python3 - <<'PYTHON'
import sys

if not __debug__ or sys.version_info < (3, 12):
    raise SystemExit("Для регрессии требуется Python 3.12+ без оптимизации")
import psycopg2
PYTHON

suites=(servers fixtures relations integrity transactions keys concurrency
        full_oracle replace events incremental full_pg delta dispatch access
        history_fixtures history_core history_diff history_generation history_transactions
        retention_fixtures retention_batch retention_calendar retention retention_transactions error_log)

pgquery() {
    docker compose exec -T postgres psql -XqAt -U postgres -d "${2:-dwh}" -v ON_ERROR_STOP=1 -c "$1"
}

container_ids() {
    docker compose ps -q | sort
}

start_lab() {
    # Отказываемся от существующих контейнеров и томов даже при пустом каталоге отчёта.
    local containers volumes
    containers=$(docker ps -aq --filter "label=com.docker.compose.project=$COMPOSE_PROJECT_NAME")
    volumes=$(docker volume ls -q --filter "label=com.docker.compose.project=$COMPOSE_PROJECT_NAME")
    if [[ -n "$containers" || -n "$volumes" ]]; then
        echo "Укажите новое имя Compose для чистого стенда" >&2
        exit 1
    fi
    mkdir -p "$(dirname "$TMPDIR")"
    mkdir "$TMPDIR"
    printf 'services:\n  postgres:\n    command: ["postgres", "-c", "wal_level=logical"]\n' > "$TMPDIR/wal.yml"
    docker compose config -q
    docker compose up -d --no-build --wait
    container_ids > "$TMPDIR/containers"
}

check_flows() {
    [[ "$(pgquery "SELECT string_agg(id,',' ORDER BY id) FROM etl.table_config
        WHERE starts_with(id,'crm__') OR starts_with(id,'billing__')")" = \
        'billing__clients,billing__export_balances,crm__clients,crm__export_results,crm__products' ]] &&
    [[ "$(pgquery "SELECT string_agg(id,',' ORDER BY id) FROM etl.table_config" analytics)" = \
        'billing__payments' ]] &&
    [[ "$(pgquery "SELECT count(*) FROM dag WHERE is_active AND is_paused
        AND (starts_with(dag_id,'crm_load_') OR starts_with(dag_id,'billing_load_'))" airflow)" = 6 ]] &&
    [[ "$(pgquery "SELECT count(*) FROM dag_run
        WHERE dag_id NOT IN ('ora_pg_etl_sync','ora_pg_etl_retention')" airflow)" = 0 ]] &&
    [[ "$(pgquery "SELECT count(*) FROM task_instance WHERE dag_id='ora_pg_etl_retention'
        AND starts_with(task_id,'clean_') AND state IS DISTINCT FROM 'skipped'" airflow)" = 0 ]] &&
    [[ "$(pgquery "SELECT count(*) FROM dag_run WHERE dag_id = 'ora_pg_etl_sync'
        AND state = 'success'" airflow)" -ge 1 ]]
}

check_idle() {
    check_flows
    [[ "$(pgquery "SELECT count(*) FROM dag WHERE is_active AND NOT is_paused" airflow)" = 0 ]]
    [[ "$(pgquery "SELECT count(*) FROM dag_run WHERE state IN ('queued','running')" airflow)" = 0 ]]
    [[ "$(pgquery "SELECT count(*) FROM import_error" airflow)" = 0 ]]
    [[ "$(pgquery "SELECT count(*) FROM variable WHERE starts_with(key,'etl_reconcile_')" airflow)" = 0 ]]
}

check_installation() {
    # Проверяем и декларацию, и фактическое владение, и вызов от исполнителя.
    # Один и тот же проект Compose мог использоваться до смены режима.
    local db target owner runner access expected observed evidence=""
    for db in dwh analytics; do
        if [[ "$db" = dwh && "$mode" = single ]]; then
            target=single owner=airflow_fdw runner=airflow_fdw access=f
        else
            target=split owner=etl_owner runner=etl_runner access=t
        fi
        expected="$db|0.5.1|3|$target|$owner|$runner|$owner|$owner|$owner|t|$access"
        observed=$(pgquery "SELECT current_database(), release_version, schema_revision, role_mode,
            owner_role, runner_role, n.nspowner::regrole, c.relowner::regrole, p.proowner::regrole,
            has_schema_privilege(runner_role::name,n.oid,'USAGE')
                AND has_function_privilege(runner_role::name,p.oid,'EXECUTE'),
            has_function_privilege('etl_runner',p.oid,'EXECUTE')
            FROM etl.core_version
            JOIN pg_namespace n ON n.nspname='etl'
            JOIN pg_class c ON c.oid='etl.table_config'::regclass
            JOIN pg_proc p ON p.oid='etl.load(text,text,text,text)'::regprocedure;" "$db")
        echo "Установка $observed"
        if [[ "$observed" != "$expected" ]]; then
            echo "Ожидалась установка $expected" >&2
            exit 1
        fi
        evidence+="$observed"$'\n'
    done
    if [[ "$1" = resume ]]; then
        if ! printf '%s' "$evidence" | cmp - "$TMPDIR/installation"; then
            echo "Проверьте версии, режимы и роли исходной серии перед --resume" >&2
            exit 1
        fi
    else
        printf '%s' "$evidence" > "$TMPDIR/installation"
    fi
}

begin_audit() {
    local service
    python3 -u ../tests/integration/lab.py --xe | tee "$TMPDIR/lab.out"
    for ((i=0; i<60; i++)); do
        if check_flows; then break; fi
        sleep 5
    done
    check_flows
    for service in sync retention admin; do
        docker compose exec -T airflow airflow dags pause "ora_pg_etl_$service"
    done
    for ((i=0; i<60; i++)); do
        if [[ "$(pgquery "SELECT count(*) FROM dag_run WHERE state IN ('queued','running')" airflow)" = 0 ]]; then
            break
        fi
        sleep 2
    done
    check_idle
    [[ "$(pgquery 'SHOW wal_level')" = logical ]]
    [[ "$(pgquery 'SELECT count(*) FROM etl.run_log')" = 0 ]]
    pgquery "SELECT * FROM pg_create_logical_replication_slot('r11_log','test_decoding');"
    printf '%s|%s\n' "$COMPOSE_PROJECT_NAME" "$(pgquery 'SELECT current_database()')" > "$TMPDIR/identity"
}

audit() {
    local name="$1"
    pgquery "SELECT to_json(data) FROM pg_logical_slot_get_changes('r11_log',NULL,NULL,
        'skip-empty-xacts','1') WHERE data LIKE 'table etl.run_log:%';" > "$TMPDIR/$name.wal"
    pgquery "COPY (SELECT run_id,id,profile,direction,started_at,finished_at,status,
        inserted,updated,deleted,new_versions FROM etl.run_log ORDER BY run_id)
        TO STDOUT WITH CSV HEADER;" > "$TMPDIR/$name.csv"
    echo "$name" >> "$TMPDIR/order"
}

regression() {
    local name label rc
    for name in "${suites[@]}"; do
        label="$name"
        while [[ -e "$TMPDIR/$label.out" ]]; do
            [[ -e "$TMPDIR/order" ]] && grep -Fxq "$label" "$TMPDIR/order" || {
                echo "Не завершён аудит $label" >&2
                exit 1
            }
            if [[ "$(cat "$TMPDIR/$label.rc")" = 0 ]]; then continue 2; fi
            label="$label.retry"
        done
        echo "$(date -u +%FT%TZ) $label"
        rc=0
        python3 -u "../tests/integration/$name.py" --xe > "$TMPDIR/$label.out" 2> "$TMPDIR/$label.err" || rc=$?
        echo "$rc" > "$TMPDIR/$label.rc"
        audit "$label"
        if ((rc)); then
            echo "Отказ $label, проверьте журнал и восстановление фикстур перед --resume" >&2
            exit "$rc"
        fi
    done
    check_idle
    python3 ../tests/integration/r11_runs.py "$TMPDIR" "$@" > "$TMPDIR/runs.tmp"
    mv "$TMPDIR/runs.tmp" "$TMPDIR/runs.csv"
    echo "Сверено с WAL и COPY. Результаты в $TMPDIR/runs.csv"
}

case "${1:-}" in
    --resume) phase=resume; shift ;;
    "") phase=start; start_lab ;;
    *) echo "Ожидается запуск без параметров или --resume [--time-reversal STAND:DB:RUN]" >&2; exit 2 ;;
esac
container_ids | cmp - "$TMPDIR/containers"
[[ "$(wc -l < "$TMPDIR/containers")" = 3 ]]
check_installation "$phase"
if [[ ! -e "$TMPDIR/identity" ]]; then
    begin_audit
else
    [[ "$(cat "$TMPDIR/identity")" = "$COMPOSE_PROJECT_NAME|dwh" ]]
    [[ "$(pgquery "SELECT count(*) FROM pg_replication_slots
        WHERE slot_name='r11_log' AND database='dwh' AND plugin='test_decoding'")" = 1 ]]
    check_idle
fi
regression "$@"
