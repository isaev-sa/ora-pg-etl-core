#!/usr/bin/env bash
(
  set -eu
  psql -X -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" \
    -v etl_owner="$ETL_OWNER" -v etl_runner="$ETL_RUNNER" -v runner_pass="$RUNNER_PASS" \
    -v app_owner="$APP_OWNER" -v app="$APP_SCHEMA" -v filt="$FILTER_SCHEMA" \
    -v src="$READ_SCHEMA" -v dst="$WRITE_SCHEMA" -v rs="$READ_SERVER" -v ws="$WRITE_SERVER" \
    -v dbserver="//oracle:1521/$LAB_PDB" -v ora="$LAB_OWNER" \
    -v reader="$LAB_READER" -v read_pass="$READ_PASS" -v writer="$LAB_WRITER" -v write_pass="$WRITE_PASS" \
    -v af_user="$AF_USER" -v af_pass="$AF_PASS" -f /docker-entrypoint-initdb.d/sql/lab.sql
)
