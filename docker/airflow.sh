#!/usr/bin/env bash
set -euo pipefail
# На стенде dwh и analytics находятся в кластере, который подготовил init.
# При изменении тестовых маршрутов публикуем всю политику одним переименованием.
PYTHONPATH="/opt/airflow/dags:${PYTHONPATH:-}" python - <<'PYTHON'
import json
from pathlib import Path
from tempfile import NamedTemporaryFile

from ora_pg_etl.core.scripts.access_policy import parse_policy

root = Path("/opt/airflow")
cluster = (root / "lab-identity/etl-cluster-id").read_text().strip()
source = (root / "lab-template/policy.json").read_bytes()
# Проверяем исходные байты до json.loads, иначе потеряются повторы ключей.
parse_policy(source)
rows = json.loads(source)
for row in rows:
    if row["env"] == "DEV":
        if row["installation"] != "7400000000000000001":
            raise SystemExit("Для стенда требуется демополитика DEV")
        row["installation"] = cluster
content = (json.dumps(rows, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
parse_policy(content)
target = root / "dags/ora_pg_etl/policy.json"
with NamedTemporaryFile(dir=target.parent, delete=False) as tmp:
    tmp.write(content)
Path(tmp.name).replace(target)
PYTHON
if [[ "${1:-}" == --policy-only ]]; then
  exit 0
fi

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
