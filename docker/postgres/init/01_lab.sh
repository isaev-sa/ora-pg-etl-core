#!/usr/bin/env bash
(
  set -eu
  scripts=/docker-entrypoint-initdb.d/sql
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
      -v db="$db" -v installation="r10-dev-$db" -v dbserver="//oracle:1521/$LAB_PDB" \
      "${args[@]}" -f "$scripts/database.psql"
  done
)
