#!/usr/bin/env bash
(
  set -eu
  scripts=/docker-entrypoint-initdb.d/sql
  psql -Xq -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d postgres -f "$scripts/cluster.psql"
  for db in dwh analytics; do
    psql -Xq -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$db" \
      -v db="$db" -v installation="r10-dev-$db" -v dbserver="//oracle:1521/$LAB_PDB" \
      -f "$scripts/database.psql"
  done
)
