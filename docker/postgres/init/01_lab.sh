#!/usr/bin/env bash
(
  set -eu
  scripts=/docker-entrypoint-initdb.d/sql
  # Метка хранится в отдельном томе проекта Compose. При повторном init
  # проверяем её до первой выдачи прав или изменения объектов.
  marker=/var/lib/postgresql/etl-cluster-id
  cluster=$(psql -XqAt -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d postgres \
    -c 'SELECT system_identifier FROM pg_catalog.pg_control_system()')
  [[ "$cluster" =~ ^-?[1-9][0-9]*$ ]] || exit 1
  if [[ ! -e "$marker" ]]; then
    (set -C; umask 022; printf '%s\n' "$cluster" > "$marker")
  fi
  if [[ "$(cat "$marker")" != "$cluster" ]]; then
    echo "Подмена кластера PostgreSQL на стенде" >&2
    exit 1
  fi
  psql -Xq -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d postgres -f "$scripts/cluster.psql"
  # В отдельном профиле Р12 установку запускает клиент под обычным логином.
  args=()
  if [[ "${R12_MATRIX:-0}" == 1 ]]; then
    [[ "${R12_MODE:-}" == single ]] || { echo "R12_MATRIX требует R12_MODE=single" >&2; exit 1; }
    args=(-v matrix=1)
  elif [[ -n "${R12_MODE:-}" ]]; then
    args=(-v prepare_only=1)
  fi
  for db in dwh analytics; do
    psql -Xq -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$db" \
      -v db="$db" -v installation="$cluster" -v dbserver="//oracle:1521/$LAB_PDB" \
      "${args[@]}" -f "$scripts/database.psql"
  done
)
