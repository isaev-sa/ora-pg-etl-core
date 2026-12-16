#!/usr/bin/env bash
(
  set -eu
  case "$R10_ENV" in dev|stage|prod) ;; *) exit 1 ;; esac
  case "$R10_SQL" in multi|single) ;; *) exit 1 ;; esac
  scripts=/docker-entrypoint-initdb.d
  psql -Xq -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d postgres -f "$scripts/cluster.psql"
  for db in dwh analytics; do
    psql -Xq -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$db" \
      -v db="$db" -v installation="r10-$R10_ENV-$db" -v dbserver="//oracle:1521/$LAB_PDB" \
      -v mode="$R10_SQL" -f "$scripts/database.psql"
  done
)
