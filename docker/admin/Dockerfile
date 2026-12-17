# Для проверки полного снимка можно взять локальный образ с пакетами той же среды.
ARG AIRFLOW_BASE=apache/airflow:2.9.3-python3.12
FROM ${AIRFLOW_BASE}
COPY requirements.txt dist/pglast-*-cp312-*.whl /tmp/etl-build/
# В общем Python разрешено только добавление pglast. Сверяем и транзитивные пакеты.
RUN python -c 'import sys; sys.exit(sys.version_info[:3] != (3, 12, 4))' \
    && python -m pip freeze --all > /tmp/before.txt \
    && python -m pip install --no-deps --no-index --find-links=/tmp/etl-build \
       --require-hashes -r /tmp/etl-build/requirements.txt \
    && python -m pip check \
    && python -m pip freeze --all > /tmp/after.txt \
    && echo "pglast==7.25" >> /tmp/before.txt \
    && sort /tmp/before.txt -o /tmp/before.txt && sort /tmp/after.txt -o /tmp/after.txt \
    && diff -u /tmp/before.txt /tmp/after.txt \
    && python -c 'from airflow.providers.postgres.hooks.postgres import PostgresHook; from pglast import parse_sql; parse_sql("SELECT 1")'
