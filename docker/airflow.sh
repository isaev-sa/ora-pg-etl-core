#!/usr/bin/env bash
set -euo pipefail
airflow db migrate
if ! airflow users list --output json | python -c '
import json, os, sys
sys.exit(not any(user["username"] == os.environ["WEB_USER"] for user in json.load(sys.stdin)))'
then
  airflow users create --username "$WEB_USER" --password "$WEB_PASS" --role Admin \
    --firstname Demo --lastname Operator --email demo@example.invalid
fi
airflow scheduler &
airflow webserver &
wait -n
