#!/usr/bin/env bash
(
  set -eu
  scripts=/docker-entrypoint-initdb.d/sql
  psql -Xq -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d postgres -f "$scripts/cluster.psql"
  args=()
  if [[ "${LAB_PREPARE_ONLY:-0}" == 1 ]]; then
    args=(-v prepare_only=1)
  fi
  for db in dwh analytics; do
    psql -Xq -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$db" \
      -v dbserver="//oracle:1521/$LAB_PDB" \
      "${args[@]}" -f "$scripts/database.psql"
  done
)
