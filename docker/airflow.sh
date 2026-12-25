#!/usr/bin/env bash
set -euo pipefail
# Среда в существующем metastore принадлежит оператору. Удалённую или
# ошибочную Variable нельзя восстанавливать из значений по умолчанию.
fresh=$(python - <<'PYTHON'
import os
import psycopg2

url = os.environ["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"].replace("postgresql+psycopg2:", "postgresql:", 1)
with psycopg2.connect(url) as connection, connection.cursor() as cursor:
    cursor.execute("SELECT to_regclass('public.alembic_version') IS NULL")
    print(int(cursor.fetchone()[0]))
PYTHON
)
airflow db migrate
if [[ "$fresh" = 1 ]]; then
  airflow variables set environment DEV
fi
if ! airflow users list --output json | python -c '
import json, os, sys
sys.exit(not any(user["username"] == os.environ["WEB_USER"] for user in json.load(sys.stdin)))'
then
  airflow users create --username "$WEB_USER" --password "$WEB_PASS" --role Admin \
    --firstname Demo --lastname Operator --email demo@example.invalid
fi
airflow scheduler &
# После остановки контейнера прежний PID может принадлежать уже другому процессу.
# Docker создаёт /dev/shm заново при каждом старте.
airflow webserver --pid /dev/shm/airflow-webserver.pid &
wait -n
